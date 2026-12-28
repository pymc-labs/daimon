"""Append/read audit store with narrowly scoped privacy and expiry maintenance.

Callers own transactions. Never pass arguments, messages, tokens or error text.
Normal SQL mutations remain blocked by the migration trigger.
"""

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any, Literal, cast

from daimon.core._models import Account, SecurityAuditEvent, Tenant
from daimon.core.cursor import Cursor
from daimon.core.security_audit import GitHubTokenAuditKind
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import (
    and_,
    case,
    delete,
    false,
    func,
    literal,
    literal_column,
    select,
    text,
    tuple_,
    update,
)
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnClause


class SecurityAuditEntry(BaseModel):
    model_config = ConfigDict(frozen=True, from_attributes=True)
    tenant_id: uuid.UUID
    account_id: uuid.UUID | None
    agent_id: uuid.UUID | None
    agent_name: str | None = None
    platform: str | None
    platform_user_id: str | None
    admin_subject_kind: str | None = None
    admin_subject_id: str | None = None
    tool_name: str
    operation: str | None
    outcome: Literal["allowed", "denied", "error"]
    reason: str
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    token_kind: str | None = None
    """``agent``, ``operator`` or ``cli`` for a registered token; None otherwise."""
    token_jti: uuid.UUID | None = None
    scope: str | None = None
    """The operator-token scope the call was checked against, or the connection it used."""
    target_channel_id: str | None = None
    """Channel tidy tools only: the channel of the message edited or deleted."""
    target_message_id: str | None = None
    content_hmac: str | None = None
    """Keyed HMAC-SHA256 of the text an edit or delete replaced; never the text."""
    turn_ref: str | None = None
    """The turn a tidy action ran in: ``origin:<id>`` or ``token:<jti>``."""
    github_token_id: uuid.UUID | None = None
    github_session_id: str | None = None
    github_installation_id: int | None = None
    github_repo_ids: list[int] | None = None
    github_permissions: dict[str, str] | None = None
    github_grant_versions: dict[str, int] | None = None
    github_turn_origin_id: uuid.UUID | None = None
    github_expires_at: datetime | None = None


class SecurityAuditRow(SecurityAuditEntry):
    id: uuid.UUID


async def append_github_token_event(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    account_id: uuid.UUID | None,
    kind: GitHubTokenAuditKind,
    outcome: Literal["allowed", "denied", "error"],
    reason: str,
    token_id: uuid.UUID,
    session_id: str,
    installation_id: int,
    repo_ids: list[int],
    permissions: dict[str, str],
    expires_at: datetime,
    grant_versions: dict[str, int] | None = None,
    turn_origin_id: uuid.UUID | None = None,
) -> SecurityAuditRow | None:
    """Audit a token lifecycle step without recording the secret or repo names."""
    return await append_event(
        session,
        tenant_id=tenant_id,
        account_id=account_id,
        agent_id=agent_id,
        platform=None,
        platform_user_id=None,
        tool_name="github_app_token",
        operation=kind,
        outcome=outcome,
        reason=reason,
        github_token_id=token_id,
        github_session_id=session_id,
        github_installation_id=installation_id,
        github_repo_ids=repo_ids,
        github_permissions=permissions,
        github_grant_versions=grant_versions,
        github_turn_origin_id=turn_origin_id,
        github_expires_at=expires_at,
    )


async def append_event(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID | None,
    agent_id: uuid.UUID | None,
    agent_name: str | None = None,
    platform: str | None,
    platform_user_id: str | None,
    admin_subject_kind: str | None = None,
    admin_subject_id: str | None = None,
    tool_name: str,
    operation: str | None,
    outcome: Literal["allowed", "denied", "error"],
    reason: str,
    occurred_at: datetime | None = None,
    token_kind: str | None = None,
    token_jti: uuid.UUID | None = None,
    scope: str | None = None,
    target_channel_id: str | None = None,
    target_message_id: str | None = None,
    content_hmac: str | None = None,
    turn_ref: str | None = None,
    github_token_id: uuid.UUID | None = None,
    github_session_id: str | None = None,
    github_installation_id: int | None = None,
    github_repo_ids: list[int] | None = None,
    github_permissions: dict[str, str] | None = None,
    github_grant_versions: dict[str, int] | None = None,
    github_turn_origin_id: uuid.UUID | None = None,
    github_expires_at: datetime | None = None,
) -> SecurityAuditRow | None:
    if occurred_at is not None and occurred_at.utcoffset() is None:
        raise ValueError("occurred_at must include a timezone")
    if github_expires_at is not None and github_expires_at.utcoffset() is None:
        raise ValueError("github_expires_at must include a timezone")
    # Serialize with the sanctioned erasure paths. A queued write arriving after
    # deletion must not recreate tenant rows or the deleted account's identifiers.
    tenant = await session.scalar(
        select(Tenant.id).where(Tenant.id == tenant_id).with_for_update(read=True, key_share=True)
    )
    if tenant is None:
        return None
    if account_id is not None:
        account = await session.scalar(
            select(Account.id)
            .where(Account.id == account_id)
            .with_for_update(read=True, key_share=True)
        )
        if account is None:
            account_id = None
            platform_user_id = None
    event = SecurityAuditEvent(
        admin_subject_kind=admin_subject_kind,
        admin_subject_id=admin_subject_id,
        tenant_id=tenant_id,
        account_id=account_id,
        agent_id=agent_id,
        agent_name=agent_name,
        platform=platform,
        platform_user_id=platform_user_id,
        tool_name=tool_name,
        operation=operation,
        outcome=outcome,
        reason=reason,
        occurred_at=occurred_at or datetime.now(UTC),
        token_kind=token_kind,
        token_jti=token_jti,
        scope=scope,
        target_channel_id=target_channel_id,
        target_message_id=target_message_id,
        content_hmac=content_hmac,
        turn_ref=turn_ref,
        github_token_id=github_token_id,
        github_session_id=github_session_id,
        github_installation_id=github_installation_id,
        github_repo_ids=github_repo_ids,
        github_permissions=github_permissions,
        github_grant_versions=github_grant_versions,
        github_turn_origin_id=github_turn_origin_id,
        github_expires_at=github_expires_at,
    )
    session.add(event)
    await session.flush()
    return SecurityAuditRow.model_validate(event)


async def list_events(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    since: datetime | None = None,
    account_id: uuid.UUID | None = None,
    limit: int = 100,
    offset: int = 0,
    agent_id: uuid.UUID | None = None,
    tool_name: str | None = None,
) -> list[SecurityAuditRow]:
    """Tenant-scoped chronological export, optionally restricted to one account."""
    if not 1 <= limit <= 1000 or offset < 0:
        raise ValueError("limit must be 1..1000 and offset nonnegative")
    if since is not None and since.utcoffset() is None:
        raise ValueError("since must include a timezone")
    stmt = select(SecurityAuditEvent).where(SecurityAuditEvent.tenant_id == tenant_id)
    if agent_id is not None:
        stmt = stmt.where(SecurityAuditEvent.agent_id == agent_id)
    if tool_name is not None:
        stmt = stmt.where(SecurityAuditEvent.tool_name == tool_name)
    if since is not None:
        stmt = stmt.where(SecurityAuditEvent.occurred_at >= since)
    if account_id is not None:
        stmt = stmt.where(SecurityAuditEvent.account_id == account_id)
    stmt = (
        stmt.order_by(SecurityAuditEvent.occurred_at, SecurityAuditEvent.id)
        .limit(limit)
        .offset(offset)
    )
    return [SecurityAuditRow.model_validate(row) for row in (await session.scalars(stmt)).all()]


async def list_recent(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    limit: int = 100,
    before: Cursor | None = None,
    account_id: uuid.UUID | None = None,
    tool_name: str | None = None,
    subject: tuple[str, str] | None = None,
    operation: str | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
) -> list[SecurityAuditRow]:
    """Newest first; `before` is the `(occurred_at, id)` of the last event seen.

    `since` is inclusive and `until` exclusive; `subject` is a `scope` and, for events without
    one, the literal start of the tool name. Reads the tenant-time index.
    """
    stmt = select(SecurityAuditEvent).where(SecurityAuditEvent.tenant_id == tenant_id)
    if before is not None:
        stmt = stmt.where(
            tuple_(SecurityAuditEvent.occurred_at, SecurityAuditEvent.id)
            < tuple_(literal(before[0]), literal(before[1]))
        )
    if account_id is not None:
        stmt = stmt.where(SecurityAuditEvent.account_id == account_id)
    if tool_name is not None:
        stmt = stmt.where(SecurityAuditEvent.tool_name == tool_name)
    if subject is not None:
        scope, prefix = subject
        stmt = stmt.where(
            (SecurityAuditEvent.scope == scope)
            | (
                SecurityAuditEvent.scope.is_(None)
                & SecurityAuditEvent.tool_name.startswith(prefix, autoescape=True)
            )
        )
    if operation is not None:
        stmt = stmt.where(SecurityAuditEvent.operation == operation)
    if since is not None:
        stmt = stmt.where(SecurityAuditEvent.occurred_at >= since)
    if until is not None:
        stmt = stmt.where(SecurityAuditEvent.occurred_at < until)
    stmt = stmt.order_by(SecurityAuditEvent.occurred_at.desc(), SecurityAuditEvent.id.desc())
    rows = await session.scalars(stmt.limit(limit))
    return [SecurityAuditRow.model_validate(row) for row in rows]


async def list_tool_names(
    session: AsyncSession, *, tenant_id: uuid.UUID, scoped: str, limit: int = 200
) -> list[tuple[str, bool, str | None]]:
    """The distinct tools the workspace's events name, alphabetically, each with whether it was
    for the operation `scoped`, and then the event's scope."""
    event = SecurityAuditEvent
    of = func.coalesce(event.operation == scoped, false())
    scope = case((of, event.scope))
    rows = await session.execute(
        select(event.tool_name, of, scope)
        .where(event.tenant_id == tenant_id)
        .distinct()
        .order_by(event.tool_name, of, scope)
        .limit(limit)
    )
    return [(name, is_scoped, found) for name, is_scoped, found in rows]


async def count_tidy_events(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    outcome: Literal["allowed", "denied", "error"],
    since: datetime,
    turn_ref: str | None = None,
) -> int:
    """Channel tidy rows for one agent since a time, optionally in one turn.

    Only tidy rows carry `turn_ref`, so the partial index `ix_security_audit_tidy`
    serves this count and `since` bounds it.
    """
    if since.utcoffset() is None:
        raise ValueError("since must include a timezone")
    stmt = (
        select(func.count())
        .select_from(SecurityAuditEvent)
        .where(
            SecurityAuditEvent.tenant_id == tenant_id,
            SecurityAuditEvent.agent_id == agent_id,
            SecurityAuditEvent.occurred_at >= since,
            SecurityAuditEvent.turn_ref.is_not(None),
            SecurityAuditEvent.outcome == outcome,
        )
    )
    if turn_ref is not None:
        stmt = stmt.where(SecurityAuditEvent.turn_ref == turn_ref)
    return int(await session.scalar(stmt) or 0)


@asynccontextmanager
async def _maintenance(session: AsyncSession) -> AsyncIterator[None]:
    # A savepoint restores the GUC even if the operation fails and PostgreSQL
    # aborts its transaction. Success resets it before returning to the caller.
    async with session.begin_nested():
        await session.execute(text("SET LOCAL daimon.security_audit_maintenance = 'on'"))
        yield
        await session.execute(text("SET LOCAL daimon.security_audit_maintenance = 'off'"))


async def erase_account(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_id: uuid.UUID
) -> int:
    """Remove this account's personal identifiers within one tenant, and the
    tidy content HMACs on its rows."""
    async with _maintenance(session):
        result = await session.execute(
            update(SecurityAuditEvent)
            .where(
                SecurityAuditEvent.tenant_id == tenant_id,
                SecurityAuditEvent.account_id == account_id,
            )
            .values(account_id=None, platform_user_id=None, content_hmac=None)
        )
    return cast(CursorResult[Any], result).rowcount


async def erase_account_for_privacy(session: AsyncSession, *, account_id: uuid.UUID) -> None:
    """Account-wide privacy flow: include audit tenants with no remaining principal."""
    await session.scalar(select(Account.id).where(Account.id == account_id).with_for_update())
    tenants = await session.scalars(
        select(SecurityAuditEvent.tenant_id)
        .where(SecurityAuditEvent.account_id == account_id)
        .distinct()
        .order_by(SecurityAuditEvent.tenant_id)
    )
    for tenant_id in tenants:
        await erase_account(session, tenant_id=tenant_id, account_id=account_id)


async def erase_tenant(session: AsyncSession, *, tenant_id: uuid.UUID) -> int:
    """Called only by tenant deletion; remove all of its retained audit rows."""
    await session.scalar(select(Tenant.id).where(Tenant.id == tenant_id).with_for_update())
    async with _maintenance(session):
        result = await session.execute(
            delete(SecurityAuditEvent).where(SecurityAuditEvent.tenant_id == tenant_id)
        )
    return cast(CursorResult[Any], result).rowcount


async def prune_events(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    older_than: datetime,
    limit: int | None = None,
) -> int:
    """Operator retention purge, strictly before the timezone-aware cutoff.

    With `limit` it removes at most that many, oldest first, for a batched sweep.
    """
    if older_than.utcoffset() is None:
        raise ValueError("older_than must include a timezone")
    condition = and_(
        SecurityAuditEvent.tenant_id == tenant_id, SecurityAuditEvent.occurred_at < older_than
    )
    statement = delete(SecurityAuditEvent).where(condition)
    if limit is not None:
        ctid: ColumnClause[Any] = literal_column("ctid")
        oldest = (
            select(ctid)
            .select_from(SecurityAuditEvent)
            .where(condition)
            .order_by(SecurityAuditEvent.occurred_at)
            .limit(limit)
        )
        statement = delete(SecurityAuditEvent).where(ctid.in_(oldest))
    async with _maintenance(session):
        result = await session.execute(statement)
    return cast(CursorResult[Any], result).rowcount


async def erase_admin_subject(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    platform_user_id: str,
) -> None:
    """Erase target and actor ids even when the user never created an account."""
    async with _maintenance(session):
        await session.execute(
            update(SecurityAuditEvent)
            .where(
                SecurityAuditEvent.tenant_id == tenant_id,
                SecurityAuditEvent.platform == platform,
                SecurityAuditEvent.admin_subject_kind == "user",
                SecurityAuditEvent.admin_subject_id == platform_user_id,
            )
            .values(admin_subject_id=None)
        )
        await session.execute(
            update(SecurityAuditEvent)
            .where(
                SecurityAuditEvent.tenant_id == tenant_id,
                SecurityAuditEvent.platform == platform,
                SecurityAuditEvent.platform_user_id == platform_user_id,
            )
            .values(platform_user_id=None)
        )
