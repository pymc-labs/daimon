"""A built-in integration's saved key, kept by Space beside tool servers' keys.

An integration's key lives where a tool server's does, under the integration's own target
(`integration_registry.Integration.key_target`, `daimon:integration/<key>`). Each function
here takes a registered integration's key and builds that target itself
(`integration_target`), and reads or writes only a row at exactly that address
(`stores.key_targets`):

- a key saved for everyone who may use it in a Space: an `agent_mcp_credentials` row whose
  token is the key's values as one JSON object;
- a person's own sign-in, where the integration allows one: a `connector_tokens` row of
  theirs, renewed by Daimon.

A key the history copy holds (`integration_registry.COPY_KEYS`) is kept at
`copy_key_target`: the workspace's own one in an `agent_mcp_credentials` row beside no Space
(`read_copy_key`), and a person's own one in a `connector_tokens` row of theirs in the
workspace's own Space (`read_person_copy_key`), renewed by `daimon.core.recorder_sign_in`.

All are encrypted at rest with the deployment's keys (`DAIMON_CRYPTO__KEYS`, the
`MultiFernet` envelope `agent_files` and the tool servers' keys use). Which row a call
reaches is `daimon.core.space_access`'s answer; this module reads and writes one row it
names, by its version (`stores.spaces.KeyRow.version`: the row and when it last changed).

Every write moves the row's change time past its last one (`_next_stamp`), so two writes
never leave one version. No tool server's read reaches these rows (`stores.key_targets`).

The store does not authorize: whoever calls a write here has checked that the person or
admin may make it. Values never reach a log line or an exception message here: a row that
can't be opened is logged by its version alone.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Final, Literal, cast

import structlog
from cryptography.fernet import InvalidToken, MultiFernet
from daimon.core._models import AgentMcpCredential, ConnectorToken, SpaceAgent
from daimon.core.github_credentials import decrypt_token, encrypt_token
from daimon.core.stores.agent_files import _cipher  # pyright: ignore[reportPrivateUsage]
from daimon.core.stores.key_targets import INTEGRATION_TARGET
from sqlalchemy import ColumnElement, delete, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute

log = structlog.get_logger(__name__)

Whose = Literal["person", "shared"]

#: A shared sign-in's version carries this before its row (`stores.spaces.space_rows`).
_OAUTH: Final = "oauth:"
#: The values a person's own sign-in holds, read from and written to its columns.
_SIGN_IN_SECRETS: Final = ("access_token", "refresh_token", "client_secret")


def _where(version: str) -> tuple[bool, uuid.UUID, datetime] | None:
    """A version's table (True: a sign-in row), row and change time; None if malformed."""
    oauth = version.startswith(_OAUTH)
    row, at, when = version.removeprefix(_OAUTH).partition("@")
    if not at:
        return None
    try:
        return oauth, uuid.UUID(row), datetime.fromisoformat(when)
    except ValueError:
        return None


def _next_stamp(column: InstrumentedAttribute[datetime]) -> ColumnElement[datetime]:
    """A write's change time: the clock, or just after the row's last one when the clock
    reads no later, so each write leaves a new version (`KeyRow.version`)."""
    return func.greatest(func.clock_timestamp(), column + timedelta(microseconds=1))


def _sign_in(whose: Whose, oauth: bool) -> bool:
    return whose == "person" or oauth


class UnknownIntegration(ValueError):
    """A key read or written for something the integration registry does not name."""

    def __init__(self) -> None:
        super().__init__("no built-in integration has that name")


class CopyKeyUnreadable(Exception):
    """A key the history copy holds is saved but can't be opened: no encryption key is set,
    none of them opens it, or it is not one JSON object. Never read as no key, so nothing
    the copy keeps is removed for a wrong encryption key setting."""

    def __init__(self, name: str) -> None:
        super().__init__(f"the history copy's saved key {name!r} can't be opened")


def integration_target(integration: str) -> str:
    """The one address a registered integration's key is kept at, exactly
    `daimon:integration/<key>`; raises `UnknownIntegration` for any other name."""
    from daimon.core.integration_registry import BY_KEY

    row = BY_KEY.get(integration)
    if row is None or row.key_target != INTEGRATION_TARGET + row.key:
        raise UnknownIntegration()
    return row.key_target


async def read_values(
    session: AsyncSession, *, tenant_id: uuid.UUID, integration: str, whose: Whose, version: str
) -> Mapping[str, Any] | None:
    """The values of the row `version` names in `tenant_id`, opened; None when it changed
    since, is another workspace's, is not `integration`'s, or can't be opened."""
    target = integration_target(integration)
    found = _where(version)
    cipher = _cipher(session)
    if found is None or cipher is None:
        return None
    oauth, row_id, when = found
    try:
        if _sign_in(whose, oauth):
            token = await session.scalar(
                select(ConnectorToken).where(
                    ConnectorToken.id == row_id,
                    ConnectorToken.tenant_id == tenant_id,
                    ConnectorToken.server_url == target,
                    ConnectorToken.updated_at == when,
                )
            )
            return None if token is None else _sign_in_values(cipher, token)
        key = await session.scalar(
            select(AgentMcpCredential.encrypted_token).where(
                AgentMcpCredential.id == row_id,
                AgentMcpCredential.tenant_id == tenant_id,
                AgentMcpCredential.mcp_server_url == target,
                AgentMcpCredential.updated_at == when,
            )
        )
        return None if key is None else _key_values(cipher, key)
    except (InvalidToken, ValueError):
        log.warning("space_keys.unreadable", version=version)
        return None


async def read_shared_keys(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    integration: str,
    spaces: Collection[uuid.UUID],
) -> list[tuple[uuid.UUID, Mapping[str, Any] | None, str]]:
    """Each key saved for everyone in one of `spaces` for `integration`, at its exact target:
    (its Space, its values opened, its version), in Space id order. A row that can't be
    opened has no values (logged by its version alone). A person's own sign-in is never
    read here. Only `key_home.workspace_page_key` calls this (a contract test lists it)."""
    target = integration_target(integration)
    cipher = _cipher(session)
    if cipher is None or not spaces:
        return []
    rows = await session.execute(
        select(
            AgentMcpCredential.space_id,
            AgentMcpCredential.id,
            AgentMcpCredential.updated_at,
            AgentMcpCredential.encrypted_token,
        )
        .where(
            AgentMcpCredential.tenant_id == tenant_id,
            AgentMcpCredential.space_id.in_(list(spaces)),
            AgentMcpCredential.mcp_server_url == target,
        )
        .order_by(AgentMcpCredential.space_id)
    )
    found: list[tuple[uuid.UUID, Mapping[str, Any] | None, str]] = []
    for row in rows:
        if row.space_id is None:
            continue
        version = f"{row.id}@{row.updated_at.isoformat()}"
        try:
            values: Mapping[str, Any] | None = _key_values(cipher, row.encrypted_token)
        except (InvalidToken, ValueError):
            log.warning("space_keys.unreadable", version=version)
            values = None
        found.append((row.space_id, values, version))
    return found


def _key_values(cipher: MultiFernet, encrypted: bytes) -> Mapping[str, Any]:
    values = json.loads(decrypt_token(cipher, encrypted))
    if not isinstance(values, dict):
        raise ValueError("a saved key is one JSON object")
    return cast(dict[str, Any], values)


def _sign_in_values(cipher: MultiFernet, token: ConnectorToken) -> Mapping[str, Any]:
    values: dict[str, Any] = {
        "access_token": decrypt_token(cipher, token.access_token_encrypted),
        "client_id": token.client_id,
        "token_endpoint": token.token_endpoint,
    }
    if token.refresh_token_encrypted is not None:
        values["refresh_token"] = decrypt_token(cipher, token.refresh_token_encrypted)
    if token.client_secret_encrypted is not None:
        values["client_secret"] = decrypt_token(cipher, token.client_secret_encrypted)
    if token.scope is not None:
        values["scope"] = token.scope
    if token.expires_at is not None:
        values["expires_at"] = int(token.expires_at.timestamp())
    return values


async def replace_values(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    integration: str,
    whose: Whose,
    version: str,
    values: Mapping[str, Any],
) -> bool:
    """Write `values` over the row `version` names, in one statement, only while it is still
    that copy: two writers that read the same copy end with one write, and the other gets
    False. Another workspace's row, or a row not at `integration`'s target, is never
    written."""
    target = integration_target(integration)
    found = _where(version)
    cipher = _cipher(session)
    if found is None or cipher is None:
        return False
    oauth, row_id, when = found
    if _sign_in(whose, oauth):
        sets: dict[str, Any] = {"updated_at": _next_stamp(ConnectorToken.updated_at)}
        for name in _SIGN_IN_SECRETS:
            if isinstance(values.get(name), str):
                sets[f"{name}_encrypted"] = encrypt_token(cipher, values[name])
        expires = values.get("expires_at")
        if isinstance(expires, int | float) and not isinstance(expires, bool):
            sets["expires_at"] = datetime.fromtimestamp(expires, UTC)
        if "access_token_encrypted" not in sets:
            return False
        stmt = (
            update(ConnectorToken)
            .where(
                ConnectorToken.id == row_id,
                ConnectorToken.tenant_id == tenant_id,
                ConnectorToken.server_url == target,
                ConnectorToken.updated_at == when,
            )
            .values(**sets)
            .returning(ConnectorToken.id)
        )
    else:
        stmt = (
            update(AgentMcpCredential)
            .where(
                AgentMcpCredential.id == row_id,
                AgentMcpCredential.tenant_id == tenant_id,
                AgentMcpCredential.mcp_server_url == target,
                AgentMcpCredential.updated_at == when,
            )
            .values(
                encrypted_token=encrypt_token(cipher, json.dumps(dict(values))),
                updated_at=_next_stamp(AgentMcpCredential.updated_at),
            )
            .returning(AgentMcpCredential.id)
        )
    return (await session.execute(stmt)).first() is not None


async def save_shared_key(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    space_id: uuid.UUID,
    integration: str,
    values: Mapping[str, Any],
    shared_across_spaces: bool = False,
) -> None:
    """Save `integration`'s key for everyone who may use it in `space_id`, at its target,
    replacing the one saved there, its sharing across Spaces with it. Raises for a name the
    registry does not hold, or with no encryption key set. Does not authorize: its writer
    checks that an admin may save it, and share it, there."""
    target = integration_target(integration)
    cipher = _cipher(session)
    if cipher is None:
        raise ValueError("no encryption key is set, so no key can be saved")
    encrypted = encrypt_token(cipher, json.dumps(dict(values)))
    await session.execute(
        pg_insert(AgentMcpCredential)
        .values(
            tenant_id=tenant_id,
            agent_id=_agent_beside(space_id),
            space_id=space_id,
            mcp_server_url=target,
            encrypted_token=encrypted,
            shared_across_spaces=shared_across_spaces,
        )
        .on_conflict_do_update(
            index_elements=[
                AgentMcpCredential.tenant_id,
                AgentMcpCredential.space_id,
                AgentMcpCredential.mcp_server_url,
            ],
            index_where=AgentMcpCredential.space_id.is_not(None),
            set_={
                "encrypted_token": encrypted,
                "shared_across_spaces": shared_across_spaces,
                "updated_at": _next_stamp(AgentMcpCredential.updated_at),
            },
        )
    )


async def save_own_sign_in(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    space_id: uuid.UUID,
    account_id: uuid.UUID,
    integration: str,
    values: Mapping[str, Any],
) -> None:
    """Save a person's own sign-in to `integration` in `space_id`, at its target, for
    Daimon to renew, replacing theirs saved there. `values` holds `access_token`,
    `client_id` and `token_endpoint`, and may hold `refresh_token`, `client_secret`, `scope`
    and `expires_at` (seconds since the epoch). Raises for an integration with no sign-in of
    a person's own, a value missing, or no encryption key set. Does not authorize: its
    writer checks that the person signed in."""
    from daimon.core.integration_registry import BY_KEY

    target = integration_target(integration)
    if not BY_KEY[integration].person_sign_in:
        raise UnknownIntegration()
    cipher = _cipher(session)
    if cipher is None:
        raise ValueError("no encryption key is set, so no sign-in can be saved")
    missing = [n for n in ("access_token", "client_id", "token_endpoint") if not values.get(n)]
    if missing:
        raise ValueError(f"a sign-in needs {', '.join(missing)}")
    expires = values.get("expires_at")
    secrets = {
        f"{name}_encrypted": encrypt_token(cipher, values[name])
        if isinstance(values.get(name), str)
        else None
        for name in _SIGN_IN_SECRETS
    }
    columns: dict[str, Any] = {
        **secrets,
        "token_endpoint": str(values["token_endpoint"]),
        "client_id": str(values["client_id"]),
        # Read by the tool servers' renewal only, which never reaches these rows.
        "token_endpoint_auth_method": "none",
        "scope": values.get("scope"),
        "expires_at": (
            datetime.fromtimestamp(expires, UTC)
            if isinstance(expires, int | float) and not isinstance(expires, bool)
            else None
        ),
        "refresh_owner": "daimon",
        "refresh_started_at": None,
    }
    await session.execute(
        pg_insert(ConnectorToken)
        .values(
            tenant_id=tenant_id,
            account_id=account_id,
            agent_id=_agent_beside(space_id),
            space_id=space_id,
            server_url=target,
            created_at=func.clock_timestamp(),
            updated_at=func.clock_timestamp(),
            **columns,
        )
        .on_conflict_do_update(
            index_elements=[
                ConnectorToken.tenant_id,
                ConnectorToken.space_id,
                ConnectorToken.account_id,
                ConnectorToken.server_url,
            ],
            index_where=ConnectorToken.account_id.is_not(None)
            & ConnectorToken.space_id.is_not(None),
            set_={**columns, "updated_at": _next_stamp(ConnectorToken.updated_at)},
        )
    )


def copy_key_target(name: str) -> str:
    """The one address a key the history copy holds is kept at (`integration_registry.
    COPY_KEYS`), exactly `daimon:integration/<name>`; raises `UnknownIntegration` for any
    other name, an integration's included."""
    from daimon.core.integration_registry import BY_KEY, COPY_KEYS

    if name not in COPY_KEYS or name in BY_KEY:
        raise UnknownIntegration()
    return INTEGRATION_TARGET + name


def _copy_row(tenant_id: uuid.UUID, target: str) -> tuple[ColumnElement[bool], ...]:
    """The workspace's own row for a copy's key: its id where an agent's would be, beside no
    Space, so no place's read of a Space's keys reaches it."""
    return (
        AgentMcpCredential.tenant_id == tenant_id,
        AgentMcpCredential.agent_id == tenant_id,
        AgentMcpCredential.space_id.is_(None),
        AgentMcpCredential.mcp_server_url == target,
    )


async def read_copy_key(
    session: AsyncSession, *, tenant_id: uuid.UUID, name: str
) -> tuple[Mapping[str, Any], str] | None:
    """The workspace's key `name` that the history copy holds, opened, with its version;
    None when none is saved. `CopyKeyUnreadable` when one is saved and can't be opened."""
    target = copy_key_target(name)
    row = (
        await session.execute(
            select(
                AgentMcpCredential.id,
                AgentMcpCredential.updated_at,
                AgentMcpCredential.encrypted_token,
            ).where(*_copy_row(tenant_id, target))
        )
    ).first()
    if row is None:
        return None
    version = f"{row.id}@{row.updated_at.isoformat()}"
    cipher = _cipher(session)
    if cipher is None:
        log.warning("space_keys.unreadable", version=version, reason="no_encryption_key")
        raise CopyKeyUnreadable(name)
    try:
        return _key_values(cipher, row.encrypted_token), version
    except (InvalidToken, ValueError):
        log.warning("space_keys.unreadable", version=version)
        raise CopyKeyUnreadable(name) from None


async def replace_copy_key(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    name: str,
    version: str,
    values: Mapping[str, Any],
) -> bool:
    """Write `values` over the workspace's key `name` only while it is still the copy
    `version` names (compare and swap, one statement); False when another write won."""
    target = copy_key_target(name)
    found = _where(version)
    cipher = _cipher(session)
    if found is None or found[0] or cipher is None:
        return False
    _, row_id, when = found
    stmt = (
        update(AgentMcpCredential)
        .where(
            AgentMcpCredential.id == row_id,
            AgentMcpCredential.updated_at == when,
            *_copy_row(tenant_id, target),
        )
        .values(
            encrypted_token=encrypt_token(cipher, json.dumps(dict(values))),
            updated_at=_next_stamp(AgentMcpCredential.updated_at),
        )
        .returning(AgentMcpCredential.id)
    )
    return (await session.execute(stmt)).first() is not None


async def save_copy_key(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    name: str,
    values: Mapping[str, Any],
    if_absent: bool = False,
) -> bool:
    """Save the workspace's key `name` that the history copy holds, replacing the one saved,
    or with `if_absent` only where none is saved (one statement; False when one is). Raises
    for a name that is not a copy's key, or with no encryption key set. Does not authorize:
    its writer checks that an admin may save it."""
    target = copy_key_target(name)
    cipher = _cipher(session)
    if cipher is None:
        raise ValueError("no encryption key is set, so no key can be saved")
    encrypted = encrypt_token(cipher, json.dumps(dict(values)))
    insert = pg_insert(AgentMcpCredential).values(
        tenant_id=tenant_id,
        agent_id=tenant_id,
        space_id=None,
        mcp_server_url=target,
        encrypted_token=encrypted,
    )
    constraint = "uq_agent_mcp_credentials_tenant_agent_url"
    stmt = (
        insert.on_conflict_do_nothing(constraint=constraint)
        if if_absent
        else insert.on_conflict_do_update(
            constraint=constraint,
            set_={
                "encrypted_token": encrypted,
                "updated_at": _next_stamp(AgentMcpCredential.updated_at),
            },
        )
    )
    return (await session.execute(stmt.returning(AgentMcpCredential.id))).first() is not None


@dataclass(frozen=True, slots=True)
class PersonCopyKey:
    """A person's own sign-in that the history copy holds (`COPY_KEYS`), opened: one
    `connector_tokens` row of theirs in the workspace's own Space, at the copy key's target."""

    access_token: str = field(repr=False)
    refresh_token: str | None = field(repr=False)
    client_id: str
    token_endpoint: str
    expires_at: datetime | None
    claimed_at: datetime | None
    """When a renewal of it began (`refresh_started_at`); None when none is under way."""
    version: str
    """The row and when it last changed, for the compare-and-swap writes below."""


def _person_copy_row(
    tenant_id: uuid.UUID, target: str, account_id: uuid.UUID | None = None
) -> tuple[ColumnElement[bool], ...]:
    """A person's own row of a copy's key: in the workspace's own Space, at the exact target
    `copy_key_target` builds, and the person's when `account_id` is given."""
    from daimon.core.stores.spaces import workspace_space_id

    return (
        ConnectorToken.tenant_id == tenant_id,
        ConnectorToken.space_id == workspace_space_id(tenant_id),
        ConnectorToken.server_url == target,
        ConnectorToken.account_id.is_not(None)
        if account_id is None
        else ConnectorToken.account_id == account_id,
    )


async def read_person_copy_key(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_id: uuid.UUID, name: str
) -> PersonCopyKey | None:
    """The person's own sign-in `name` that the history copy holds, opened, with its version;
    None when none is saved or it can't be opened (logged by its version alone). Columns are
    read, never the mapped row, so a read in an open session sees the last commit."""
    target = copy_key_target(name)
    cipher = _cipher(session)
    if cipher is None:
        return None
    row = (
        await session.execute(
            select(
                ConnectorToken.id,
                ConnectorToken.updated_at,
                ConnectorToken.access_token_encrypted,
                ConnectorToken.refresh_token_encrypted,
                ConnectorToken.client_id,
                ConnectorToken.token_endpoint,
                ConnectorToken.expires_at,
                ConnectorToken.refresh_started_at,
            ).where(*_person_copy_row(tenant_id, target, account_id))
        )
    ).first()
    if row is None:
        return None
    version = f"{_OAUTH}{row.id}@{row.updated_at.isoformat()}"
    try:
        access = decrypt_token(cipher, row.access_token_encrypted)
        refresh = (
            None
            if row.refresh_token_encrypted is None
            else decrypt_token(cipher, row.refresh_token_encrypted)
        )
    except (InvalidToken, ValueError):
        log.warning("space_keys.unreadable", version=version)
        return None
    return PersonCopyKey(
        access,
        refresh,
        row.client_id,
        row.token_endpoint,
        row.expires_at,
        row.refresh_started_at,
        version,
    )


async def person_copy_keys(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    name: str,
    limit: int | None = None,
    skip: Collection[uuid.UUID] = (),
) -> list[uuid.UUID]:
    """The people of the workspace with their own sign-in `name` that the history copy
    holds, by account, the one ending soonest first (one with no end first), at most
    `limit`, none of `skip`. Nothing is opened."""
    target = copy_key_target(name)
    query = select(ConnectorToken.account_id).where(*_person_copy_row(tenant_id, target))
    if skip:
        query = query.where(ConnectorToken.account_id.not_in(list(skip)))
    rows = await session.scalars(
        query.order_by(
            ConnectorToken.expires_at.asc().nulls_first(), ConnectorToken.account_id
        ).limit(limit)
    )
    return [a for a in rows if a is not None]


def _person_copy_version(
    tenant_id: uuid.UUID, name: str, version: str
) -> tuple[ColumnElement[bool], ...] | None:
    """The conditions that reach exactly the copy `version` names of a person's own row of a
    copy's key; None for a version that is not such a row's."""
    target = copy_key_target(name)
    found = _where(version)
    if found is None or not found[0]:
        return None
    _, row_id, when = found
    return (
        ConnectorToken.id == row_id,
        ConnectorToken.updated_at == when,
        *_person_copy_row(tenant_id, target),
    )


async def claim_person_copy_key(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    name: str,
    version: str,
    at: datetime,
    retry: bool,
) -> bool:
    """Mark the copy `version` names as being renewed from `at`, only while it is still that
    copy (compare and swap, one statement); False when another write won. The one try after
    a renewal was cut off (`retry`) also clears the old token's expiry: that token is past
    use by then, and a claim with no expiry is how a later reader knows the try is spent."""
    where = _person_copy_version(tenant_id, name, version)
    if where is None:
        return False
    sets: dict[str, Any] = {
        "refresh_started_at": at,
        "updated_at": _next_stamp(ConnectorToken.updated_at),
    }
    if retry:
        sets["expires_at"] = None
    stmt = update(ConnectorToken).where(*where).values(**sets).returning(ConnectorToken.id)
    return (await session.execute(stmt)).first() is not None


async def renew_person_copy_key(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    name: str,
    version: str,
    access_token: str,
    refresh_token: str,
    expires_at: datetime,
) -> bool:
    """Save a renewal's tokens over the copy `version` names and end its claim, only while it
    is still that copy; False when another write won (the newer copy stands)."""
    where = _person_copy_version(tenant_id, name, version)
    cipher = _cipher(session)
    if where is None or cipher is None:
        return False
    stmt = (
        update(ConnectorToken)
        .where(*where)
        .values(
            access_token_encrypted=encrypt_token(cipher, access_token),
            refresh_token_encrypted=encrypt_token(cipher, refresh_token),
            expires_at=expires_at,
            refresh_started_at=None,
            updated_at=_next_stamp(ConnectorToken.updated_at),
        )
        .returning(ConnectorToken.id)
    )
    return (await session.execute(stmt)).first() is not None


async def release_person_copy_key(
    session: AsyncSession, *, tenant_id: uuid.UUID, name: str, version: str
) -> bool:
    """End the claim on the copy `version` names, its tokens as they were, only while it is
    still that copy."""
    where = _person_copy_version(tenant_id, name, version)
    if where is None:
        return False
    stmt = (
        update(ConnectorToken)
        .where(*where)
        .values(refresh_started_at=None, updated_at=_next_stamp(ConnectorToken.updated_at))
        .returning(ConnectorToken.id)
    )
    return (await session.execute(stmt)).first() is not None


async def delete_person_copy_key(
    session: AsyncSession, *, tenant_id: uuid.UUID, name: str, version: str
) -> bool:
    """Remove the copy `version` names, only while it is still that copy: a sign-in saved
    again since stays."""
    where = _person_copy_version(tenant_id, name, version)
    if where is None:
        return False
    stmt = delete(ConnectorToken).where(*where).returning(ConnectorToken.id)
    return (await session.execute(stmt)).first() is not None


async def save_person_copy_key(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    name: str,
    access_token: str,
    refresh_token: str,
    client_id: str,
    token_endpoint: str,
    expires_at: datetime,
    if_absent: bool = False,
) -> bool:
    """Save the person's own sign-in `name` that the history copy holds, in the workspace's
    own Space, replacing theirs saved there and any renewal of it under way, or with
    `if_absent` only where they have none saved (one statement; False when they have).
    Raises for a name that is not a copy's key, or with no encryption key set. Does not
    authorize: its writer checks the sign-in is the person's."""
    from daimon.core.stores.spaces import workspace_space_id

    target = copy_key_target(name)
    cipher = _cipher(session)
    if cipher is None:
        raise ValueError("no encryption key is set, so no sign-in can be saved")
    space_id = workspace_space_id(tenant_id)
    columns: dict[str, Any] = {
        "access_token_encrypted": encrypt_token(cipher, access_token),
        "refresh_token_encrypted": encrypt_token(cipher, refresh_token),
        "client_secret_encrypted": None,
        "token_endpoint": token_endpoint,
        "client_id": client_id,
        # Read by the tool servers' renewal only, which never reaches these rows.
        "token_endpoint_auth_method": "none",
        "scope": None,
        "expires_at": expires_at,
        "refresh_owner": "daimon",
        "refresh_started_at": None,
    }
    insert = pg_insert(ConnectorToken).values(
        tenant_id=tenant_id,
        account_id=account_id,
        agent_id=_agent_beside(space_id),
        space_id=space_id,
        server_url=target,
        created_at=func.clock_timestamp(),
        updated_at=func.clock_timestamp(),
        **columns,
    )
    index = [
        ConnectorToken.tenant_id,
        ConnectorToken.space_id,
        ConnectorToken.account_id,
        ConnectorToken.server_url,
    ]
    where = ConnectorToken.account_id.is_not(None) & ConnectorToken.space_id.is_not(None)
    stmt = (
        insert.on_conflict_do_nothing(index_elements=index, index_where=where)
        if if_absent
        else insert.on_conflict_do_update(
            index_elements=index,
            index_where=where,
            set_={**columns, "updated_at": _next_stamp(ConnectorToken.updated_at)},
        )
    )
    return (await session.execute(stmt.returning(ConnectorToken.id))).first() is not None


def _agent_beside(space_id: uuid.UUID) -> ColumnElement[uuid.UUID]:
    """The agent key beside the Space while both live, as `agent_of_space` fills it for a
    writer that names only the Space: the Space's agent, or the Space's own id."""
    agent = select(SpaceAgent.agent_uuid).where(SpaceAgent.space_id == space_id).scalar_subquery()
    return func.coalesce(agent, space_id)


__all__ = [
    "CopyKeyUnreadable",
    "PersonCopyKey",
    "UnknownIntegration",
    "claim_person_copy_key",
    "copy_key_target",
    "delete_person_copy_key",
    "integration_target",
    "person_copy_keys",
    "read_copy_key",
    "read_person_copy_key",
    "read_shared_keys",
    "read_values",
    "release_person_copy_key",
    "renew_person_copy_key",
    "replace_copy_key",
    "replace_values",
    "save_copy_key",
    "save_own_sign_in",
    "save_person_copy_key",
    "save_shared_key",
]
