"""Per-agent environment values, encrypted at rest with deployment MultiFernet keys."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta

import structlog
from cryptography.fernet import InvalidToken, MultiFernet
from daimon.core._models import AgentFile, SpaceAgent
from daimon.core.agent_env_crypto import decode_value, encode_value
from daimon.core.config import load_crypto_settings
from daimon.core.env_file import ENV_NAME_PATTERN, env_name_hard_denied
from daimon.core.errors import StoreError
from daimon.core.github_credentials import build_multifernet
from daimon.core.stores.domain import AgentFileRow
from sqlalchemy import ColumnElement, and_, delete, func, or_, select, text, tuple_, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession


def _cipher(session: AsyncSession) -> MultiFernet | None:
    """Use injected deployment keys; raw sessions resolve the same crypto settings."""
    keys = session.info.get(
        "crypto_keys", session.get_bind().get_execution_options().get("crypto_keys")
    )
    if keys is None:
        keys = tuple(k.get_secret_value() for k in load_crypto_settings().keys)
    return build_multifernet(keys) if keys else None


class AgentEnvEncryptionRequiredError(StoreError):
    """No crypto keys are configured and plaintext storage was not opted into."""

    def __init__(self) -> None:
        super().__init__(
            "Nothing was saved: this Daimon install has no encryption key yet, so it "
            "can't store secrets safely. Ask whoever runs this Daimon install to add "
            "an encryption key, then send the key again."
        )


def _allow_plaintext(session: AsyncSession) -> bool:
    allowed = session.info.get(
        "crypto_allow_plaintext",
        session.get_bind().get_execution_options().get("crypto_allow_plaintext"),
    )
    if allowed is None:
        allowed = load_crypto_settings().allow_plaintext
    return bool(allowed)


def _write_cipher(session: AsyncSession) -> MultiFernet | None:
    """The cipher for a write; fail closed when there is none and plaintext is not allowed."""
    cipher = _cipher(session)
    if cipher is None and not _allow_plaintext(session):
        raise AgentEnvEncryptionRequiredError()
    return cipher


def agent_env_writes_allowed(session: AsyncSession) -> bool:
    """Whether `put_agent_file` can store a value here, checked before asking for one."""
    return _cipher(session) is not None or _allow_plaintext(session)


def _row(cipher: MultiFernet | None, orm: AgentFile) -> AgentFileRow:
    if cipher is not None and orm.encoding == "plain":
        structlog.get_logger(__name__).warning(
            "agent_env.legacy_plaintext",
            tenant_id=str(orm.tenant_id),
            agent_id=str(orm.agent_id),
            key=orm.key,
        )
    return AgentFileRow.model_validate(orm).model_copy(
        update={
            "content": decode_value(
                cipher,
                orm.content,
                encoding=orm.encoding,
                tenant_id=orm.tenant_id,
                agent_id=orm.agent_id,
                key=orm.key,
            )
        }
    )


async def lock_agent_keys(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> None:
    """Hold this agent's key-set lock until the caller's transaction ends.

    Writers that read the agent's key names and then add one (the alias rule:
    `GITHUB_TOKEN` may not join a held `GH_TOKEN`) must take it before the
    read. Under read-committed, two writers adding *different* names of one
    alias group would otherwise both read "neither held" and both insert —
    the primary key only serializes writers of the *same* name. Blocking and
    transaction-scoped, hashed in Postgres, like `mcp_vault`'s lock.
    """
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
        {"key": f"agent_keys:{tenant_id}:{agent_id}"},
    )


def _require_storable(key: str, content: str) -> None:
    """Refuse a key the sandbox would export unsafely, before anything is written.

    Every write path funnels through here, so no form, upload or agent-key tool
    can store `LD_PRELOAD`, `BASH_ENV`, `TAR_OPTIONS`, a non-identifier or a
    NUL — whatever check the caller did or did not run first. This is the
    hard-deny layer only (applies to admins too); the member allowlist is
    applied by each entry point, which knows who is writing. The message never
    carries the value.
    """
    if key == "":
        raise StoreError("key must not be empty")
    if ENV_NAME_PATTERN.fullmatch(key) is None:
        raise StoreError(
            "key must match [A-Za-z_][A-Za-z0-9_]* "
            "(letters, digits, underscores; must not start with a digit)"
        )
    if env_name_hard_denied(key):
        raise StoreError(f"{key} is a reserved name: it changes how the agent's tools run")
    if "\0" in content:
        raise StoreError(f"the value for {key} contains a NUL byte")


@asynccontextmanager
async def _encoding_writer(session: AsyncSession) -> AsyncIterator[None]:
    """Mark this statement as encoding-aware, without trusting later legacy SQL.

    If the write fails, its transaction/savepoint must be rolled back as usual;
    that also rolls back SET LOCAL. Do not mask the write error with cleanup SQL
    against an aborted transaction.
    """
    await session.execute(text("SET LOCAL daimon.agent_env_writer = 'v1'"))
    yield
    await session.execute(text("SET LOCAL daimon.agent_env_writer = ''"))


async def put_agent_file(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    key: str,
    content: str,
    set_by_account_id: uuid.UUID | None,
) -> AgentFileRow:
    """Upsert text content for (tenant_id, agent_id, key). Last-write-wins.

    Returns the post-write row. Uses `.returning(...)` + `scalar_one()` so the
    cursor — not the identity map — is the source of truth, mirroring
    `agent_repo_binding.set_binding`. This is the safe shape when the caller
    (or a downstream caller in the same session) reads this row again.

    `set_by_account_id` has no default, for the reason `set_binding`'s `proof`
    has none: every write must state who made it, and `None` said explicitly
    is the legitimate way to record a write with no acting person. It lands in
    `created_by_account_id` and `last_set_by_account_id` on insert, but the
    conflict path updates only the latter — the creator of a key survives
    every later replacement of its value.
    """
    _require_storable(key, content)

    cipher = _write_cipher(session)
    content, encoding = encode_value(cipher, content)
    stmt = (
        pg_insert(AgentFile)
        .values(
            tenant_id=tenant_id,
            agent_id=agent_id,
            key=key,
            content=content,
            encoding=encoding,
            created_by_account_id=set_by_account_id,
            last_set_by_account_id=set_by_account_id,
        )
        .on_conflict_do_update(
            constraint="pk_agent_files",
            set_={
                "content": content,
                "encoding": encoding,
                "updated_at": func.now(),
                "last_set_by_account_id": set_by_account_id,
            },
        )
        .returning(AgentFile)
        .execution_options(populate_existing=True)
    )
    async with _encoding_writer(session):
        result = await session.execute(stmt)
    orm = result.scalar_one()
    await session.flush()
    return _row(cipher, orm)


async def put_agent_file_if_unchanged(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    key: str,
    content: str,
    set_by_account_id: uuid.UUID | None,
    expected_updated_at: datetime | None,
) -> AgentFileRow | None:
    """Write only if the key is still exactly as the posted card described it.

    `expected_updated_at is None` means the card promised the key did not
    exist, so the write is `INSERT ... ON CONFLICT DO NOTHING RETURNING` — a
    key that appeared in the meantime is a failed precondition. Otherwise the
    card promised a specific existing value, and the write is
    `UPDATE ... WHERE updated_at = :expected RETURNING`.

    Returns `None` for "precondition failed". The caller cannot — and must
    not — distinguish "someone else wrote" from "the key was removed": both
    mean the card's promise no longer holds and both get the same response.

    One statement either way. The row lock the statement takes is the entire
    gate, exactly like `consume_credential_request`: a concurrent writer's
    WHERE clause simply matches zero rows, so no read-then-write race exists
    and no advisory lock is needed.

    The precondition is transaction-granular, because `updated_at` is `now()`
    (transaction start time): two writes inside one transaction stamp the same
    value and the second would not be detected as a change. That is harmless —
    a real race is between transactions, and a caller that already holds the
    row in its own transaction is not racing itself.
    """
    _require_storable(key, content)

    cipher = _write_cipher(session)
    content, encoding = encode_value(cipher, content)
    if expected_updated_at is None:
        insert_stmt = (
            pg_insert(AgentFile)
            .values(
                tenant_id=tenant_id,
                agent_id=agent_id,
                key=key,
                content=content,
                encoding=encoding,
                created_by_account_id=set_by_account_id,
                last_set_by_account_id=set_by_account_id,
            )
            .on_conflict_do_nothing(constraint="pk_agent_files")
            .returning(AgentFile)
            .execution_options(populate_existing=True)
        )
        async with _encoding_writer(session):
            result = await session.execute(insert_stmt)
    else:
        update_stmt = (
            update(AgentFile)
            .where(
                AgentFile.tenant_id == tenant_id,
                AgentFile.agent_id == agent_id,
                AgentFile.key == key,
                AgentFile.updated_at == expected_updated_at,
            )
            .values(
                content=content,
                encoding=encoding,
                updated_at=func.now(),
                last_set_by_account_id=set_by_account_id,
            )
            .returning(AgentFile)
            .execution_options(populate_existing=True)
        )
        async with _encoding_writer(session):
            result = await session.execute(update_stmt)
    orm = result.scalar_one_or_none()
    await session.flush()
    if orm is None:
        return None
    return _row(cipher, orm)


async def get_agent_file(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    key: str,
) -> AgentFileRow | None:
    """Return the row at (tenant_id, agent_id, key), or None if absent."""
    orm = await session.get(AgentFile, (tenant_id, agent_id, key))
    if orm is None:
        return None
    return _row(_cipher(session), orm)


async def list_agent_files(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
) -> list[AgentFileRow]:
    """Return all files for this (tenant, agent) ordered by key, by codepoint.

    The order is part of the contract, not display: `assemble_env_bytes` writes
    the `.env` lines in row order and that file's sha256 is the session's
    `env_sha256`. `COLLATE "C"` pins it to byte order whatever collation the
    database was created with (en_US on glibc sorts `mid` before `ZED` and
    `API_KEY` before `APIKEY`; musl and "C" do not).
    """
    result = await session.execute(
        select(AgentFile)
        .where(
            AgentFile.tenant_id == tenant_id,
            AgentFile.agent_id == agent_id,
        )
        .order_by(AgentFile.key.collate("C"))
    )
    rows = result.scalars().all()
    cipher = _cipher(session) if rows else None
    return [_row(cipher, o) for o in rows]


async def list_agent_file_revisions(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> tuple[tuple[str, datetime], ...]:
    """Read owned key identities/generations without loading or decoding values.

    Ordered by codepoint, like `list_agent_files`, whatever the database collation.
    """
    result = await session.execute(
        select(AgentFile.key, AgentFile.updated_at)
        .where(AgentFile.tenant_id == tenant_id, AgentFile.agent_id == agent_id)
        .order_by(AgentFile.key.collate("C"))
    )
    return tuple((key, updated_at) for key, updated_at in result)


@dataclass(frozen=True)
class SpaceFile:
    """A stored key as a read by place weighs it: its Space and name, never its value."""

    space_id: uuid.UUID
    shared_across_spaces: bool
    agent_id: uuid.UUID
    key: str
    updated_at: datetime

    @property
    def version(self) -> str:
        """The row and when it last changed: a replace or delete by Space acts on it."""
        return space_file_version(self.space_id, self.updated_at)


def space_file_version(space_id: uuid.UUID, updated_at: datetime) -> str:
    """A key's version by Space (`SpaceFile.version`): its Space and when it last changed."""
    return f"{space_id}@{updated_at.isoformat()}"


async def list_space_files(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    space_ids: Sequence[uuid.UUID],
    shared_from: Sequence[uuid.UUID],
) -> list[SpaceFile]:
    """The keys kept in `space_ids`, and those in `shared_from` an admin shared across
    Spaces, without their values (`daimon.core.space_access.env_files`)."""
    if not space_ids and not shared_from:
        return []
    result = await session.execute(
        select(
            AgentFile.space_id,
            AgentFile.shared_across_spaces,
            AgentFile.agent_id,
            AgentFile.key,
            AgentFile.updated_at,
        ).where(
            AgentFile.tenant_id == tenant_id,
            or_(
                AgentFile.space_id.in_(space_ids),
                and_(AgentFile.space_id.in_(shared_from), AgentFile.shared_across_spaces),
            ),
        )
    )
    return [
        SpaceFile(space_id, shared, agent_id, key, at)
        for space_id, shared, agent_id, key, at in result
        if space_id is not None
    ]


async def files_of(
    session: AsyncSession, *, tenant_id: uuid.UUID, picked: Sequence[SpaceFile]
) -> list[AgentFileRow]:
    """The rows `picked` names, with their values, ordered by key as `list_agent_files`."""
    if not picked:
        return []
    result = await session.execute(
        select(AgentFile)
        .where(
            AgentFile.tenant_id == tenant_id,
            tuple_(AgentFile.agent_id, AgentFile.key).in_([(f.agent_id, f.key) for f in picked]),
        )
        .order_by(AgentFile.key.collate("C"))
    )
    rows = result.scalars().all()
    cipher = _cipher(session) if rows else None
    return [_row(cipher, o) for o in rows]


async def file_revisions_of(
    session: AsyncSession, *, tenant_id: uuid.UUID, picked: Sequence[SpaceFile]
) -> tuple[tuple[str, datetime], ...]:
    """The rows `picked` names, as `list_agent_file_revisions` reads them: names and
    generations, never a value, ordered by key in byte order."""
    if not picked:
        return ()
    result = await session.execute(
        select(AgentFile.key, AgentFile.updated_at)
        .where(
            AgentFile.tenant_id == tenant_id,
            tuple_(AgentFile.agent_id, AgentFile.key).in_([(f.agent_id, f.key) for f in picked]),
        )
        .order_by(AgentFile.key.collate("C"))
    )
    return tuple((key, updated_at) for key, updated_at in result)


# ---- Keys kept by Space ---------------------------------------------------------------------
#
# With Spaces On a person's key is saved into a Space (`daimon.core.key_saves`), at exactly
# (Space, key), as `stores.space_keys` keeps an integration's key: the agent key beside it
# is the Space's agent, or the Space's own id. Every write moves the row's change time past
# its last one, so two writes never leave one version (`SpaceFile.version`). These do not
# authorize: the caller has checked that the person may change keys in that Space.


def _agent_of_space(space_id: uuid.UUID) -> ColumnElement[uuid.UUID]:
    """The agent key beside a Space, as the Spaces triggers' `agent_of_space` fills it."""
    agent = select(SpaceAgent.agent_uuid).where(SpaceAgent.space_id == space_id).scalar_subquery()
    return func.coalesce(agent, space_id)


def _next_stamp() -> ColumnElement[datetime]:
    return func.greatest(func.clock_timestamp(), AgentFile.updated_at + timedelta(microseconds=1))


async def lock_space_keys(
    session: AsyncSession, *, tenant_id: uuid.UUID, space_id: uuid.UUID
) -> None:
    """Hold one Space's key-set lock until the transaction ends: a writer that reads the
    Space's key names and then adds one takes it first (`lock_agent_keys`' reason)."""
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
        {"key": f"space_keys:{tenant_id}:{space_id}"},
    )


async def put_space_file(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    space_id: uuid.UUID,
    key: str,
    content: str,
    set_by_account_id: uuid.UUID | None,
    expected_updated_at: datetime | None,
) -> AgentFileRow | None:
    """Save `key` in `space_id` only while it is as the caller read it, in one statement:
    absent (`expected_updated_at` None), or the copy changed at `expected_updated_at`.
    None when another write won (`put_agent_file_if_unchanged`'s rule)."""
    _require_storable(key, content)
    cipher = _write_cipher(session)
    content, encoding = encode_value(cipher, content)
    where = (
        AgentFile.tenant_id == tenant_id,
        AgentFile.space_id == space_id,
        AgentFile.key == key,
    )
    if expected_updated_at is None:
        stmt = (
            pg_insert(AgentFile)
            .values(
                tenant_id=tenant_id,
                agent_id=_agent_of_space(space_id),
                space_id=space_id,
                key=key,
                content=content,
                encoding=encoding,
                created_by_account_id=set_by_account_id,
                last_set_by_account_id=set_by_account_id,
                updated_at=func.clock_timestamp(),
            )
            .on_conflict_do_nothing()
            .returning(AgentFile)
            .execution_options(populate_existing=True)
        )
    else:
        stmt = (
            update(AgentFile)
            .where(*where, AgentFile.updated_at == expected_updated_at)
            .values(
                content=content,
                encoding=encoding,
                updated_at=_next_stamp(),
                last_set_by_account_id=set_by_account_id,
            )
            .returning(AgentFile)
            .execution_options(populate_existing=True)
        )
    async with _encoding_writer(session):
        result = await session.execute(stmt)
    orm = result.scalar_one_or_none()
    await session.flush()
    return None if orm is None else _row(cipher, orm)


async def delete_space_file(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    space_id: uuid.UUID,
    key: str,
    updated_at: datetime,
) -> bool:
    """Delete `key` from `space_id` only while it is the copy changed at `updated_at`;
    whether it did."""
    result = await session.execute(
        delete(AgentFile)
        .where(
            AgentFile.tenant_id == tenant_id,
            AgentFile.space_id == space_id,
            AgentFile.key == key,
            AgentFile.updated_at == updated_at,
        )
        .returning(AgentFile.key)
    )
    return result.first() is not None


async def delete_agent_file(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    key: str,
) -> None:
    """Delete the row at (tenant_id, agent_id, key). Idempotent — no raise if absent."""
    await session.execute(
        delete(AgentFile).where(
            AgentFile.tenant_id == tenant_id,
            AgentFile.agent_id == agent_id,
            AgentFile.key == key,
        )
    )
    await session.flush()


async def count_plaintext_agent_files(session: AsyncSession) -> dict[uuid.UUID, int]:
    """Plaintext agent environment rows per tenant, across the deployment."""
    result = await session.execute(
        select(AgentFile.tenant_id, func.count())
        .where(AgentFile.encoding == "plain")
        .group_by(AgentFile.tenant_id)
    )
    return {tenant_id: int(count) for tenant_id, count in result.all()}


async def count_undecryptable_agent_files(session: AsyncSession) -> dict[uuid.UUID, int]:
    """Encrypted agent environment rows per tenant that the current keys can't open.

    Catches a key retired from DAIMON_CRYPTO__KEYS while rows still use it.
    Without keys every encrypted row counts. Values are never returned.
    """
    cipher = _cipher(session)
    result = await session.execute(
        select(AgentFile.tenant_id, AgentFile.content).where(AgentFile.encoding == "fernet_v1")
    )
    counts: dict[uuid.UUID, int] = {}
    for tenant_id, content in result.all():
        try:
            if cipher is None:
                raise InvalidToken
            cipher.decrypt(content.encode("utf-8"))
        except (InvalidToken, UnicodeDecodeError):
            counts[tenant_id] = counts.get(tenant_id, 0) + 1
    return counts


async def encrypt_plaintext_agent_files(session: AsyncSession) -> int:
    """Encrypt every plaintext agent environment row in place; return how many.

    Values, timestamps and attribution are unchanged; only the stored form and
    its encoding tag move together. Requires crypto keys.
    """
    cipher = _cipher(session)
    if cipher is None:
        raise AgentEnvEncryptionRequiredError()
    result = await session.execute(
        select(AgentFile).where(AgentFile.encoding == "plain").with_for_update()
    )
    rows = result.scalars().all()
    async with _encoding_writer(session):
        for orm in rows:
            content, encoding = encode_value(cipher, orm.content)
            await session.execute(
                update(AgentFile)
                .where(
                    AgentFile.tenant_id == orm.tenant_id,
                    AgentFile.agent_id == orm.agent_id,
                    AgentFile.key == orm.key,
                )
                .values(content=content, encoding=encoding, updated_at=orm.updated_at)
                .execution_options(synchronize_session=False)
            )
    await session.flush()
    return len(rows)
