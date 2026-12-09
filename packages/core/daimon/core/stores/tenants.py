"""Tenant store — identity, lifecycle, and discovery queries.

Owns tenant identity (create/get/delete), lifecycle helpers, and discovery
queries re-keyed on tenant_id.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection
from datetime import datetime
from typing import Any, cast

from daimon.core._models import (
    Account,
    AccountGitHubLink,
    AgentFile,
    AgentGitHubGrant,
    ChannelConfig,
    JournalSession,
    PaymentEvent,
    ProviderBindingSlot,
    Routine,
    SessionSettleState,
    Tenant,
    TenantConfig,
    TenantLedger,
    TenantRetirement,
    TenantUserCap,
    ThreadSession,
    TurnOutcome,
    UsageEvent,
)
from daimon.core.errors import StoreError
from daimon.core.stores import github_links as github_links_store
from daimon.core.stores.domain import FundingMode, Platform, TenantDependentCounts, TenantRow
from daimon.core.stores.security_audit import erase_tenant
from daimon.core.stores.session_settle_state import erase_agent_chat_provenance_for_tenant
from daimon.core.stores.slack_user_tokens import delete_workspace_tokens
from sqlalchemy import CompoundSelect, delete, func, select, union, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def get_tenant(session: AsyncSession, tenant_id: uuid.UUID) -> TenantRow | None:
    """Return TenantRow for an existing id, None for unknown."""
    row = (await session.execute(select(Tenant).where(Tenant.id == tenant_id))).scalar_one_or_none()
    if row is None:
        return None
    return TenantRow.model_validate(row)


async def find_tenant(
    session: AsyncSession, platform: Platform, external_id: str
) -> TenantRow | None:
    """The workspace of one install, by its platform and the platform's own id for it (a
    Discord server's id); None when there is none."""
    stmt = select(Tenant).where(Tenant.platform == platform, Tenant.external_id == external_id)
    row = (await session.execute(stmt)).scalar_one_or_none()
    return None if row is None else TenantRow.model_validate(row)


async def list_platforms(
    session: AsyncSession, tenant_ids: Collection[uuid.UUID]
) -> dict[uuid.UUID, Platform]:
    """Each known tenant's platform, in one read."""
    if not tenant_ids:
        return {}
    rows = await session.execute(
        select(Tenant.id, Tenant.platform).where(Tenant.id.in_(tenant_ids))
    )
    return {tenant_id: cast(Platform, platform) for tenant_id, platform in rows.tuples()}


async def list_all_tenant_ids(session: AsyncSession) -> set[uuid.UUID]:
    """Return every tenant id this deployment owns. Used to scope workspace-wide
    MA sweeps to tenants that actually exist in this DB — a shared MA workspace
    can hold sessions tagged with tenant_ids from other deployments/evals."""
    rows = (await session.execute(select(Tenant.id))).scalars().all()
    return set(rows)


async def get_tenant_liveness(
    session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
) -> TenantRow | None:
    """Bot hot-path wrapper — opens its own session and returns TenantRow | None."""
    async with session_factory() as session:
        return await get_tenant(session, tenant_id)


async def get_turn_cap(
    session_factory: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID, default: int
) -> int:
    """Read the tenant override, falling back to the adapter's configured cap."""
    async with session_factory() as session:
        override = (
            await session.execute(select(Tenant.turn_cap).where(Tenant.id == tenant_id))
        ).scalar_one_or_none()
    return override if override is not None else default


_LAST_RECONCILE_ERROR_MAX_LENGTH = 2000
_LAST_RECONCILE_ERROR_TRUNCATION_MARKER = "... [truncated]"


def _truncate_reason(reason: str) -> str:
    """Cap a reconcile-failure reason so a pathological provider error body
    cannot bloat the tenants table. Appends a marker when truncated."""
    if len(reason) <= _LAST_RECONCILE_ERROR_MAX_LENGTH:
        return reason
    cutoff = _LAST_RECONCILE_ERROR_MAX_LENGTH - len(_LAST_RECONCILE_ERROR_TRUNCATION_MARKER)
    return reason[:cutoff] + _LAST_RECONCILE_ERROR_TRUNCATION_MARKER


async def set_provision_status(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    status: str | None = None,
    archive: bool = False,
    clear_archive: bool = False,
    reason: str | None = None,
    clear_reason: bool = False,
) -> None:
    """Update provision_status, archived_at, and/or last_reconcile_error for a tenant.

    Raises StoreError when archive and clear_archive are both set, or when
    reason and clear_reason are both set (each pair is mutually exclusive).
    No-ops when all keyword args are their defaults.

    A caller flipping a tenant back to `status="ready"` after a successful
    reconcile must pass `clear_reason=True` explicitly — this store does not
    infer clearing from the status value, so the semantics live in exactly one
    place (the caller), not split between here and there. Leaving a reason
    behind a successful reconcile would let a stale failure be read as current.

    `reason` is capped at `_LAST_RECONCILE_ERROR_MAX_LENGTH` characters (with a
    truncation marker appended) before being written, so an unbounded provider
    error body cannot bloat the row.
    """
    if archive and clear_archive:
        raise StoreError("archive and clear_archive are mutually exclusive")
    if reason is not None and clear_reason:
        raise StoreError("reason and clear_reason are mutually exclusive")
    values: dict[str, object] = {}
    if status is not None:
        values["provision_status"] = status
    if archive:
        values["archived_at"] = func.now()
    elif clear_archive:
        values["archived_at"] = None
    if reason is not None:
        values["last_reconcile_error"] = _truncate_reason(reason)
    elif clear_reason:
        values["last_reconcile_error"] = None
    if not values:
        return
    async with session_factory() as session, session.begin():
        await session.execute(update(Tenant).where(Tenant.id == tenant_id).values(**values))
        if clear_archive:
            await drop_retirement_queue(session, tenant_id=tenant_id)


async def drop_retirement_queue(session: AsyncSession, *, tenant_id: uuid.UUID) -> None:
    """A reinstall stops a retirement: provider cleanup not yet done is abandoned, since
    the tenant may use those resources again. Call it holding the tenant row lock;
    upstream cleanup re-checks under that lock before each delete."""
    await session.execute(delete(TenantRetirement).where(TenantRetirement.tenant_id == tenant_id))


async def list_tenants_by_platform(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    platform: Platform | None = None,
) -> list[TenantRow]:
    """Return all tenants ordered by external_id, optionally filtered by platform."""
    async with session_factory() as session:
        stmt = select(Tenant).order_by(Tenant.external_id)
        if platform is not None:
            stmt = stmt.where(Tenant.platform == platform)
        rows = (await session.execute(stmt)).scalars().all()
        return [TenantRow.model_validate(r) for r in rows]


def tenant_session_ids(tenant_id: uuid.UUID) -> CompoundSelect[tuple[str | None]]:
    """Every provider session id the tenant's rows name.

    Usage events are kept for accounting and every billed session has one, so
    the set does not depend on conversation rows the retention sweep prunes.
    """
    return union(
        select(ThreadSession.ma_session_id).where(ThreadSession.tenant_id == tenant_id),
        select(TurnOutcome.session_id).where(
            TurnOutcome.tenant_id == tenant_id, TurnOutcome.session_id.is_not(None)
        ),
        select(UsageEvent.managed_session_id).where(UsageEvent.tenant_id == tenant_id),
        select(JournalSession.session_id)
        .join(ProviderBindingSlot, ProviderBindingSlot.binding_id == JournalSession.binding_id)
        .where(ProviderBindingSlot.tenant_id == tenant_id),
    )


async def delete_settle_state(session: AsyncSession, *, tenant_id: uuid.UUID) -> None:
    """Settlement progress, keyed by provider session, of the tenant's sessions."""
    ids = tenant_session_ids(tenant_id).subquery()
    await session.execute(
        delete(SessionSettleState).where(SessionSettleState.managed_session_id.in_(select(ids)))
    )


async def delete_tenant(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
) -> None:
    """Delete a tenant and GitHub user tokens orphaned by its account cascade.

    Raises StoreError when the tenant does not exist.
    """
    github_user_ids = set(
        await session.scalars(
            select(AccountGitHubLink.github_user_id)
            .join(Account, Account.id == AccountGitHubLink.account_id)
            .where(Account.tenant_id == tenant_id)
        )
    )
    tenant = await session.get(Tenant, tenant_id)
    if tenant is not None and tenant.platform == "slack":
        # Tokens are keyed by Slack team, not tenant, so no cascade reaches them.
        await delete_workspace_tokens(session, tenant_id=tenant_id, team_id=tenant.external_id)
    await delete_settle_state(session, tenant_id=tenant_id)
    await erase_tenant(session, tenant_id=tenant_id)
    # Its accounts' ids in agent-chat session records have no FK to cascade with.
    await erase_agent_chat_provenance_for_tenant(session, tenant_id=tenant_id)
    stmt = delete(Tenant).where(Tenant.id == tenant_id)
    result = await session.execute(stmt)
    if cast(CursorResult[Any], result).rowcount == 0:
        raise StoreError(f"tenant {tenant_id} not found")
    await session.flush()
    for github_user_id in github_user_ids:
        await github_links_store.delete_unlinked_user(session, github_user_id=github_user_id)


async def list_expired_archived_tenants(
    session: AsyncSession, *, archived_before: datetime, limit: int
) -> list[uuid.UUID]:
    """Tenants archived (uninstalled) before the cutoff and not yet retired, oldest first."""
    rows = await session.scalars(
        select(Tenant.id)
        .where(Tenant.archived_at < archived_before, Tenant.retired_at.is_(None))
        .order_by(Tenant.archived_at)
        .limit(limit)
    )
    return list(rows)


async def get_tenant_dependent_counts(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
) -> TenantDependentCounts:
    """Return per-table dependent-row counts for a tenant (blast-radius preview)."""
    routines = (
        await session.execute(
            select(func.count()).select_from(Routine).where(Routine.tenant_id == tenant_id)
        )
    ).scalar_one()
    usage_events = (
        await session.execute(
            select(func.count()).select_from(UsageEvent).where(UsageEvent.tenant_id == tenant_id)
        )
    ).scalar_one()
    payment_events = (
        await session.execute(
            select(func.count())
            .select_from(PaymentEvent)
            .where(PaymentEvent.tenant_id == tenant_id)
        )
    ).scalar_one()
    tenant_ledger = (
        await session.execute(
            select(func.count())
            .select_from(TenantLedger)
            .where(TenantLedger.tenant_id == tenant_id)
        )
    ).scalar_one()
    tenant_user_caps = (
        await session.execute(
            select(func.count())
            .select_from(TenantUserCap)
            .where(TenantUserCap.tenant_id == tenant_id)
        )
    ).scalar_one()
    agent_files = (
        await session.execute(
            select(func.count()).select_from(AgentFile).where(AgentFile.tenant_id == tenant_id)
        )
    ).scalar_one()
    agent_github_grants = (
        await session.execute(
            select(func.count())
            .select_from(AgentGitHubGrant)
            .where(
                AgentGitHubGrant.tenant_id == tenant_id,
                AgentGitHubGrant.app_visible.is_(True),
            )
        )
    ).scalar_one()
    tenant_config = (
        await session.execute(
            select(func.count())
            .select_from(TenantConfig)
            .where(TenantConfig.tenant_id == tenant_id)
        )
    ).scalar_one()
    channel_config = (
        await session.execute(
            select(func.count())
            .select_from(ChannelConfig)
            .where(ChannelConfig.tenant_id == tenant_id)
        )
    ).scalar_one()
    return TenantDependentCounts(
        routines=routines,
        usage_events=usage_events,
        payment_events=payment_events,
        tenant_ledger=tenant_ledger,
        tenant_user_caps=tenant_user_caps,
        agent_files=agent_files,
        agent_github_grants=agent_github_grants,
        tenant_config=tenant_config,
        channel_config=channel_config,
    )


async def set_funding_mode(
    session: AsyncSession, *, tenant_id: uuid.UUID, funding_mode: FundingMode
) -> TenantRow:
    """Set one tenant's funding policy without changing its ledger or caps."""
    if funding_mode not in ("prepaid", "operator_funded"):
        raise StoreError("funding_mode must be prepaid or operator_funded")
    row = (
        await session.execute(
            update(Tenant)
            .where(Tenant.id == tenant_id)
            .values(funding_mode=funding_mode)
            .returning(Tenant)
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()
    if row is None:
        raise StoreError(f"tenant {tenant_id} not found")
    await session.flush()
    return TenantRow.model_validate(row)


async def set_turn_cap(
    session: AsyncSession, *, tenant_id: uuid.UUID, cap: int | None
) -> TenantRow:
    """Set or clear a tenant's concurrent-turn override."""
    if cap is not None and cap < 1:
        raise StoreError("turn cap must be positive")
    row = (
        await session.execute(
            update(Tenant)
            .where(Tenant.id == tenant_id)
            .values(turn_cap=cap)
            .returning(Tenant)
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()
    if row is None:
        raise StoreError(f"tenant {tenant_id} not found")
    await session.flush()
    return TenantRow.model_validate(row)
