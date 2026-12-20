"""MCP token registry store — CRUD for the mcp_tokens jti table.

No try/except — exceptions propagate (guideline:architecture).

- create_mcp_token_row: insert a new token row (the mint functions in
  `daimon.core.mcp_auth` call it before signing and supply the jti).
- get_mcp_token: PK lookup by jti; returns McpTokenRow | None.
- revoke_mcp_token: atomic UPDATE…RETURNING that sets revoked_at=now only when
  revoked_at IS NULL; returns McpTokenRow | None (None = already-revoked or unknown).
  An operator token's whole renewal family is revoked with it.
- list_mcp_tokens: operator listing, live tokens only unless asked.
- list_coding_keys / revoke_coding_key: one agent's live "coding tools" keys, and
  revoking one of them only when it is that agent's.
- list_account_coding_keys / revoke_account_coding_key: one person's own live coding keys
  across every agent of a workspace.
- lock_mcp_token / add_issued_usd: the per-token promo issuing ceiling.
- revoke_family_except: a renewal revokes the rest of the caller's renewal family.
- update_mcp_token_scopes: replace the scopes of a live operator token's renewal family.

A renewal family is an operator token and every token renewed from it, however many
times: the first token's jti is the family's root, and each renewed token carries it as
`renewal_root`. Renewal, revocation and scope changes of a family take one advisory lock
(`lock_operator_token_family`), so a revoke that commits after a renewal sees the new row.

Injected `now` follows guideline:architecture — no datetime.now() calls
inside core logic.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, cast
from uuid import UUID

from daimon.core._models import McpToken
from daimon.core.admin_actions import BILLING_PANEL_TOKEN_LABEL
from daimon.core.stores import check_persisted_read, read_persisted_columns
from daimon.core.stores.domain import McpTokenKind, McpTokenPurpose, McpTokenRow, McpTokenSurface
from sqlalchemy import (
    ColumnElement,
    CursorResult,
    String,
    and_,
    delete,
    func,
    or_,
    select,
    text,
    update,
)
from sqlalchemy.ext.asyncio import AsyncSession


async def create_mcp_token_row(
    session: AsyncSession,
    *,
    jti: uuid.UUID,
    account_id: uuid.UUID,
    tenant_id: uuid.UUID,
    agent_id: str | None,
    label: str | None,
    created_at: datetime,
    kind: McpTokenKind = "agent",
    scopes: Collection[str] = (),
    expires_at: datetime | None = None,
    max_issued_usd: Decimal | None = None,
    platform: str | None = None,
    channel_id: str | None = None,
    surface: McpTokenSurface | None = None,
    purpose: McpTokenPurpose | None = None,
    client: str | None = None,
    renewal_root: uuid.UUID | None = None,
    eval_item_id: uuid.UUID | None = None,
) -> None:
    """Insert a new mcp_tokens row.

    The caller (a mint function) generates jti and passes it in so the JWT
    payload and the DB row share the same value. created_at is also
    injected (injected-clock convention per guideline:architecture).
    `platform` and `channel_id` name the channel the token is bound to, both or
    neither.
    """
    orm = McpToken(
        jti=jti,
        account_id=account_id,
        tenant_id=tenant_id,
        agent_id=agent_id,
        kind=kind,
        scopes=sorted(scopes),
        label=label,
        created_at=created_at,
        expires_at=expires_at,
        max_issued_usd=max_issued_usd,
        platform=platform,
        channel_id=channel_id,
        surface=surface,
        purpose=purpose,
        client=client,
        renewal_root=renewal_root,
        eval_item_id=eval_item_id,
    )
    session.add(orm)
    await session.flush()


async def get_mcp_token(
    session: AsyncSession,
    *,
    jti: uuid.UUID,
) -> McpTokenRow | None:
    """Return the McpTokenRow for `jti`, or None if not found.

    Does NOT filter revoked_at — the caller decides whether to reject
    revoked tokens (the verifier checks row.revoked_at is not None).
    """
    orm = await session.get(McpToken, jti)
    if orm is None:
        return None
    return McpTokenRow.model_validate(orm)


async def personal_key_time(session: AsyncSession) -> datetime:
    checked_at = (
        await session.execute(select(func.date_trunc("second", func.clock_timestamp())))
    ).scalar_one()
    return cast("datetime", checked_at).astimezone(UTC)


async def _read_timed_personal_key(
    session: AsyncSession,
    *eligibility: ColumnElement[bool],
    jti: uuid.UUID,
    lock: bool,
) -> tuple[McpTokenRow, datetime] | None:
    credentials = select(*(McpToken.__table__.c[name] for name in McpTokenRow.model_fields)).where(
        McpToken.jti == jti,
        McpToken.kind == "cli",
        McpToken.revoked_at.is_(None),
        McpToken.agent_id.is_(None),
        func.cardinality(McpToken.scopes) == 0,
        McpToken.platform.is_(None),
        McpToken.channel_id.is_(None),
        McpToken.surface.is_(None),
        McpToken.client.is_(None),
        McpToken.eval_item_id.is_(None),
        McpToken.renewal_root.is_(None),
        McpToken.max_issued_usd.is_(None),
        McpToken.expires_at.is_not(None),
        *eligibility,
    )
    credentials = check_persisted_read(session, credentials, reject_new=True)
    if lock:
        credentials = credentials.with_for_update(read=True)
    registered = credentials.cte("registered").prefix_with("MATERIALIZED")
    checked = (
        select(*registered.c, func.clock_timestamp().label("checked_at"))
        .cte("checked")
        .prefix_with("MATERIALIZED")
    )
    statement = select(*checked.c).where(
        checked.c.created_at <= checked.c.checked_at,
        checked.c.checked_at < checked.c.expires_at,
    )
    reading = (
        (await read_persisted_columns(session, statement, reject_new=True)).mappings().one_or_none()
    )
    if reading is None:
        return None
    return McpTokenRow.model_validate(reading), cast("datetime", reading["checked_at"]).astimezone(
        UTC
    )


async def _read_personal_key(
    session: AsyncSession,
    *,
    jti: uuid.UUID,
    lock: bool,
) -> tuple[McpTokenRow, datetime] | None:
    return await _read_timed_personal_key(
        session,
        McpToken.purpose == "internal",
        McpToken.label == "company-data-read",
        McpToken.issued_usd == 0,
        McpToken.skill_bytes_read == 0,
        McpToken.skill_calls == 0,
        McpToken.created_at == func.date_trunc("second", McpToken.created_at),
        McpToken.expires_at == McpToken.created_at + text("interval '2592000 seconds'"),
        jti=jti,
        lock=lock,
    )


async def read_personal_key(session: AsyncSession, *, jti: uuid.UUID) -> McpTokenRow | None:
    reading = await _read_personal_key(session, jti=jti, lock=False)
    return reading[0] if reading is not None else None


async def lock_personal_key(
    session: AsyncSession,
    *,
    jti: uuid.UUID,
) -> tuple[McpTokenRow, datetime] | None:
    return await _read_personal_key(session, jti=jti, lock=True)


_ORDINARY_CLI_ELIGIBILITY = (
    McpToken.purpose.is_(None),
    McpToken.label.is_distinct_from(BILLING_PANEL_TOKEN_LABEL),
)


async def read_personal_cli_key(
    session: AsyncSession,
    *,
    jti: UUID,
) -> tuple[McpTokenRow, datetime] | None:
    return await _read_timed_personal_key(session, *_ORDINARY_CLI_ELIGIBILITY, jti=jti, lock=False)


async def lock_personal_cli_key(
    session: AsyncSession,
    *,
    jti: UUID,
) -> tuple[McpTokenRow, datetime] | None:
    return await _read_timed_personal_key(session, *_ORDINARY_CLI_ELIGIBILITY, jti=jti, lock=True)


async def read_locked_door_token(
    session: AsyncSession,
    *,
    jti: uuid.UUID,
) -> McpTokenRow | None:
    columns = McpToken.__table__.c
    statement = (
        select(*(columns[name] for name in McpTokenRow.model_fields))
        .where(columns.jti == jti)
        .with_for_update(read=True)
    )
    result = await read_persisted_columns(session, statement, reject_new=True)
    row = result.mappings().one_or_none()
    return None if row is None else McpTokenRow.model_validate(row)


async def lock_operator_token_family(session: AsyncSession, *, root: uuid.UUID) -> None:
    """Serialize renewal, revocation and scope changes of one renewal family.

    A transaction-scoped advisory lock, held to commit and reentrant in a
    transaction that already holds it. Each later statement reads a fresh snapshot,
    so a change committed by the holder before it is seen.
    """
    await session.execute(
        select(
            func.pg_advisory_xact_lock(func.hashtextextended(f"operator_token_family:{root}", 0))
        )
    )


async def _lock_family_of(session: AsyncSession, *, jti: uuid.UUID) -> uuid.UUID | None:
    """Take the renewal family lock of an operator token; its root, None for any other token.

    A token's root never changes, so reading it before the lock is safe.
    """
    found = (
        await session.execute(
            select(McpToken.kind, McpToken.renewal_root).where(McpToken.jti == jti)
        )
    ).one_or_none()
    if found is None or found.kind != "operator":
        return None
    root = found.renewal_root or jti
    await lock_operator_token_family(session, root=root)
    return root


def _in_family(root: uuid.UUID) -> ColumnElement[bool]:
    return or_(McpToken.jti == root, McpToken.renewal_root == root)


async def revoke_mcp_token(
    session: AsyncSession,
    *,
    jti: uuid.UUID,
    now: datetime,
) -> McpTokenRow | None:
    """Atomically set revoked_at=now on a live token row.

    Returns the updated McpTokenRow when the token was live and is now
    revoked. Returns None when the token is already revoked or the jti is
    unknown — both are no-ops (idempotent by design).

    The WHERE revoked_at IS NULL guard makes double-revoke safe without
    any application-level locking. An operator token is revoked together
    with every live token of its renewal family, under the family lock;
    the row returned is the one asked for.
    """
    root = await _lock_family_of(session, jti=jti)
    scope = McpToken.jti == jti if root is None else _in_family(root)
    stmt = (
        update(McpToken)
        .where(scope, McpToken.revoked_at.is_(None))
        .values(revoked_at=now)
        .returning(McpToken)
    )
    rows = (await session.execute(stmt)).scalars()
    return next((McpTokenRow.model_validate(orm) for orm in rows if orm.jti == jti), None)


async def list_live_tokens_by_label(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    label: str,
) -> list[McpTokenRow]:
    """Return every live (non-revoked) token row matching `label` in `tenant_id`.

    `tenant_id` is a required, undefaulted filter — not an optional narrowing.
    Two tenants can each publish a report under the same slug on the same
    deployment, so `label` alone is not unique across tenants; a label-only
    lookup would let one tenant's `delete_report` revoke another tenant's
    live token. This is the whole reason the function takes this shape:
    do not remove the tenant filter to "simplify" a caller.

    Returns an empty list rather than raising when nothing matches — "no
    live token with that label" is a legitimate state (a report deleted
    twice, or a report whose token already expired and was cleaned), not
    an error.

    Returns every live match, not just one: nothing constrains labels to be
    unique within a tenant, and a caller revoking "the token for this
    report" should revoke every live one rather than silently picking one.
    """
    stmt = select(McpToken).where(
        McpToken.tenant_id == tenant_id,
        McpToken.label == label,
        McpToken.revoked_at.is_(None),
    )
    result = await session.execute(stmt)
    return [McpTokenRow.model_validate(orm) for orm in result.scalars()]


async def delete_tokens_for_account(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
) -> int:
    """Hard-delete every mcp_tokens row for an account. Idempotent.

    Returns rows deleted; never raises on 0. Used by the GDPR purge
    orchestrator before delete_account — this is the crash fix.

    NOT revoke_mcp_token: that soft-revoke only sets revoked_at and leaves
    the row, so it still trips the account_id FK when the account is deleted.
    jti is the PK and account_id is non-unique, so one account may own many
    token rows — rowcount is 0..N.
    """
    result = await session.execute(delete(McpToken).where(McpToken.account_id == account_id))
    rowcount = cast(CursorResult[Any], result).rowcount
    await session.flush()
    return rowcount


async def count_tokens_for_account(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
) -> int:
    """Read-only count of mcp_tokens rows for an account.

    Used by the purge preview twin (privacy.py) to show what
    delete_tokens_for_account would remove. Never mutates.
    """
    result = await session.execute(
        select(func.count()).select_from(McpToken).where(McpToken.account_id == account_id)
    )
    return result.scalar_one()


async def list_mcp_tokens(
    session: AsyncSession,
    *,
    now: datetime,
    tenant_id: uuid.UUID | None = None,
    kind: McpTokenKind | None = None,
    include_inactive: bool = False,
) -> list[McpTokenRow]:
    """Token rows, newest first; revoked and expired ones only when `include_inactive`."""
    stmt = select(McpToken).order_by(McpToken.created_at.desc(), McpToken.jti)
    if tenant_id is not None:
        stmt = stmt.where(McpToken.tenant_id == tenant_id)
    if kind is not None:
        stmt = stmt.where(McpToken.kind == kind)
    if not include_inactive:
        stmt = stmt.where(
            McpToken.revoked_at.is_(None),
            or_(McpToken.expires_at.is_(None), McpToken.expires_at > now),
        )
    return [McpTokenRow.model_validate(orm) for orm in (await session.scalars(stmt)).all()]


async def list_coding_keys(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    now: datetime,
    account_id: uuid.UUID | None = None,
) -> list[McpTokenRow]:
    """The agent's live coding keys, newest first; only `account_id`'s when given.

    A coding key is a row made from the agent's "coding tools" button
    (`McpToken.purpose`). Revoked and expired keys are left out.
    """
    stmt = (
        select(McpToken)
        .where(
            McpToken.tenant_id == tenant_id,
            McpToken.kind == "agent",
            McpToken.purpose == "coding",
            McpToken.agent_id == str(agent_id),
            McpToken.revoked_at.is_(None),
            or_(McpToken.expires_at.is_(None), McpToken.expires_at > now),
        )
        .order_by(McpToken.created_at.desc(), McpToken.jti)
    )
    if account_id is not None:
        stmt = stmt.where(McpToken.account_id == account_id)
    return [McpTokenRow.model_validate(orm) for orm in (await session.scalars(stmt)).all()]


async def revoke_coding_key(
    session: AsyncSession,
    *,
    jti: uuid.UUID,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    now: datetime,
    account_id: uuid.UUID | None = None,
) -> McpTokenRow | None:
    """Revoke a live coding key of this agent; None when it is not one (or not `account_id`'s).

    The same atomic revoke as `revoke_mcp_token`, narrowed to one agent's coding
    keys so a list screen can never revoke a key of another agent, kind or tenant.
    """
    stmt = (
        update(McpToken)
        .where(
            McpToken.jti == jti,
            McpToken.tenant_id == tenant_id,
            McpToken.kind == "agent",
            McpToken.purpose == "coding",
            McpToken.agent_id == str(agent_id),
            McpToken.revoked_at.is_(None),
        )
        .values(revoked_at=now)
        .returning(McpToken)
    )
    if account_id is not None:
        stmt = stmt.where(McpToken.account_id == account_id)
    orm = (await session.execute(stmt)).scalar_one_or_none()
    return None if orm is None else McpTokenRow.model_validate(orm)


async def list_account_coding_keys(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_id: uuid.UUID, now: datetime
) -> list[McpTokenRow]:
    """The person's live coding keys on any agent of the workspace, newest first."""
    stmt = (
        select(McpToken)
        .where(
            McpToken.tenant_id == tenant_id,
            McpToken.account_id == account_id,
            McpToken.kind == "agent",
            McpToken.purpose == "coding",
            McpToken.revoked_at.is_(None),
            or_(McpToken.expires_at.is_(None), McpToken.expires_at > now),
        )
        .order_by(McpToken.created_at.desc(), McpToken.jti)
    )
    return [McpTokenRow.model_validate(orm) for orm in (await session.scalars(stmt)).all()]


async def revoke_account_coding_key(
    session: AsyncSession,
    *,
    jti: uuid.UUID,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    now: datetime,
) -> McpTokenRow | None:
    """Revoke one of the person's own live coding keys; None when it is not theirs or not one."""
    stmt = (
        update(McpToken)
        .where(
            McpToken.jti == jti,
            McpToken.tenant_id == tenant_id,
            McpToken.account_id == account_id,
            McpToken.kind == "agent",
            McpToken.purpose == "coding",
            McpToken.revoked_at.is_(None),
        )
        .values(revoked_at=now)
        .returning(McpToken)
    )
    orm = (await session.execute(stmt)).scalar_one_or_none()
    return None if orm is None else McpTokenRow.model_validate(orm)


async def list_account_personal_keys(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
) -> list[McpTokenRow]:
    statement = (
        select(*(McpToken.__table__.c[name] for name in McpTokenRow.model_fields))
        .where(
            McpToken.tenant_id == tenant_id,
            McpToken.account_id == account_id,
            McpToken.kind == "cli",
            McpToken.purpose == "internal",
            McpToken.revoked_at.is_(None),
            McpToken.expires_at > func.clock_timestamp(),
        )
        .order_by(McpToken.created_at.desc(), McpToken.jti)
    )
    rows = (await read_persisted_columns(session, statement, reject_new=True)).mappings().all()
    return [McpTokenRow.model_validate(row) for row in rows]


async def revoke_account_personal_key(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    jti: uuid.UUID,
) -> bool:
    check_persisted_read(session, select(McpToken.jti), reject_new=True)
    statement = (
        update(McpToken)
        .where(
            McpToken.jti == jti,
            McpToken.tenant_id == tenant_id,
            McpToken.account_id == account_id,
            McpToken.kind == "cli",
            McpToken.purpose == "internal",
            McpToken.revoked_at.is_(None),
        )
        .values(revoked_at=func.clock_timestamp())
        .returning(McpToken.jti)
        .execution_options(synchronize_session=False)
    )
    with session.no_autoflush:
        return (await session.execute(statement)).scalar_one_or_none() is not None


async def lock_mcp_token(session: AsyncSession, *, jti: uuid.UUID) -> McpTokenRow | None:
    """Row-lock a token so its issuing ceiling is checked and counted serially.

    An operator token's renewal family lock is taken first, so every writer of the
    family takes its locks in the same order.
    """
    await _lock_family_of(session, jti=jti)
    stmt = select(McpToken).where(McpToken.jti == jti).with_for_update()
    orm = (await session.execute(stmt)).scalar_one_or_none()
    return None if orm is None else McpTokenRow.model_validate(orm)


async def add_issued_usd(session: AsyncSession, *, jti: uuid.UUID, amount_usd: Decimal) -> None:
    """Count promo credit a token issued against its ceiling. Call under `lock_mcp_token`."""
    await session.execute(
        update(McpToken)
        .where(McpToken.jti == jti)
        .values(issued_usd=McpToken.issued_usd + amount_usd)
    )


async def update_mcp_token_scopes(
    session: AsyncSession, *, jti: uuid.UUID, scopes: Collection[str]
) -> McpTokenRow | None:
    """Set the scopes of a live operator token and of its live renewal family.

    Returns the row of `jti`; None when no live operator row has `jti`. The caller
    checks the change only removes scopes (`validate_scope_narrowing`) under
    `lock_mcp_token`; the verifier reads the new set on the next request.
    """
    root = await _lock_family_of(session, jti=jti)
    if root is None:
        return None
    stmt = (
        update(McpToken)
        .where(_in_family(root), McpToken.revoked_at.is_(None))
        .values(scopes=sorted(scopes))
        .returning(McpToken)
    )
    rows = (await session.execute(stmt)).scalars()
    return next((McpTokenRow.model_validate(orm) for orm in rows if orm.jti == jti), None)


async def revoke_family_except(
    session: AsyncSession, *, root: uuid.UUID, keep: uuid.UUID, now: datetime
) -> list[McpTokenRow]:
    """Revoke every live token of the renewal family of `root` but `keep`; the rows revoked.

    A renewal calls this, so a family holds at most the caller and its fresh
    successor. Call under `lock_mcp_token` on `keep`.
    """
    stmt = (
        update(McpToken)
        .where(_in_family(root), McpToken.jti != keep, McpToken.revoked_at.is_(None))
        .values(revoked_at=now)
        .returning(McpToken)
    )
    return [McpTokenRow.model_validate(orm) for orm in (await session.execute(stmt)).scalars()]


async def prune_expired_ephemeral_tokens(
    session: AsyncSession,
    *,
    expires_before: datetime,
    chat_label_prefixes: Sequence[str],
    panel_label: str,
) -> int:
    """Delete bounded system tokens after expiry plus the caller's retention grace.

    Match the exact label/jti discriminator, never an external key's free label.
    Revocation alone does not remove a still-valid token's audit history.
    """
    result = await session.execute(
        delete(McpToken).where(
            McpToken.expires_at <= expires_before,
            or_(
                and_(
                    McpToken.kind == "agent",
                    or_(
                        *(
                            McpToken.label == prefix + McpToken.jti.cast(String)
                            for prefix in chat_label_prefixes
                        )
                    ),
                ),
                and_(McpToken.kind == "cli", McpToken.label == panel_label),
            ),
        )
    )
    return cast(CursorResult[Any], result).rowcount
