"""Tenant store — identity, lifecycle, and discovery queries.

Owns tenant identity (create/get/delete), lifecycle helpers, and discovery
queries re-keyed on tenant_id.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection
from datetime import datetime
from typing import TYPE_CHECKING, Any, cast

from daimon.core._models import (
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
from daimon.core.workspace_admission import AllowedWorkspaces, WorkspaceNotAllowed
from sqlalchemy import CompoundSelect, Select, delete, func, or_, select, text, union, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.config import DoorServer
    from daimon.core.stores.tenant_erasure import (
        OperatorReview,
        Retirement,
        TenantCapture,
        TenantTarget,
    )


def live_tenant_ids(platform: str | None = None) -> Select[tuple[uuid.UUID]]:
    """Tenants that are not archived (on `platform`, when given): a claim query for a post or
    a run reads only these, so an archived workspace gets nothing new and holds up no one."""
    live = select(Tenant.id).where(Tenant.archived_at.is_(None))
    return live if platform is None else live.where(Tenant.platform == platform)


def background_tenant_ids() -> Select[tuple[uuid.UUID]]:
    """Tenants background loops serve: live ones, never the hidden eval tenant."""
    from daimon.core.evals.eval_tenant import EVAL_TENANT_ID  # it imports the stores

    return select(Tenant.id).where(Tenant.archived_at.is_(None), Tenant.id != EVAL_TENANT_ID)


async def get_tenant(session: AsyncSession, tenant_id: uuid.UUID) -> TenantRow | None:
    """Return TenantRow for an existing id, None for unknown."""
    row = (await session.execute(select(Tenant).where(Tenant.id == tenant_id))).scalar_one_or_none()
    if row is None:
        return None
    return TenantRow.model_validate(row)


async def tenant_by_workspace(
    session: AsyncSession, *, platform: str, external_id: str
) -> TenantRow | None:
    """Look up the registered workspace, retaining its lifecycle state."""
    query = select(Tenant).where(Tenant.platform == platform, Tenant.external_id == external_id)
    row = (await session.execute(query)).scalar_one_or_none()
    return TenantRow.model_validate(row) if row is not None else None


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
    allowed: AllowedWorkspaces | None = None,
    reason: str | None = None,
    clear_reason: bool = False,
) -> bool:
    """Update provision_status, archived_at, and/or last_reconcile_error for a tenant.

    `allowed`: with `clear_archive`, an archived or retired tenant whose platform list
    does not name it is refused with `WorkspaceNotAllowed` and nothing changes; a live
    tenant has nothing to clear. With `archive`, the same tenant keeps `archived_at` and
    `retired_at` as they were, so a removal never restarts its 30-day clock. Every
    platform adapter passes it.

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
        values["archived_at"] = func.greatest(
            func.now(), Tenant.archived_at + text("interval '1 microsecond'")
        )
        values["retired_at"] = None
    elif clear_archive:
        values["archived_at"] = None
        values["retired_at"] = None
    if reason is not None:
        values["last_reconcile_error"] = _truncate_reason(reason)
    elif clear_reason:
        values["last_reconcile_error"] = None
    if not values:
        return False
    update_status = update(Tenant).where(Tenant.id == tenant_id)
    async with session_factory() as session, session.begin():
        if (clear_archive or archive) and allowed is not None:
            state = (
                await session.execute(
                    select(
                        Tenant.platform, Tenant.external_id, Tenant.archived_at, Tenant.retired_at
                    )
                    .where(Tenant.id == tenant_id)
                    .with_for_update()
                )
            ).first()
            if state is not None and allowed.refuses(
                state.platform,
                state.external_id,
                archived=state.archived_at is not None,
                retired=state.retired_at is not None,
            ):
                if clear_archive:
                    raise WorkspaceNotAllowed(
                        platform=state.platform, workspace_id=state.external_id
                    )
                # Archiving what is already archived or retired, and refused: keep its clock.
                values.pop("archived_at", None)
                values.pop("retired_at", None)
                if not values:
                    return False
        if clear_archive and status is None and reason is None and not clear_reason:
            # A conditional update alone can skip an archive that has yet to commit.
            lock = select(Tenant.id).where(Tenant.id == tenant_id).with_for_update()
            if await session.scalar(lock) is None:
                return False
            update_status = update_status.where(
                or_(Tenant.archived_at.is_not(None), Tenant.retired_at.is_not(None))
            )
        updated = await session.scalar(update_status.values(**values).returning(Tenant.id))
        if clear_archive and updated is not None:
            await drop_retirement_queue(session, tenant_id=tenant_id)
        return updated is not None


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


async def read_tenant_target(session: AsyncSession, *, tenant_id: uuid.UUID) -> TenantTarget | None:
    from daimon.core.stores.tenant_erasure import TenantTarget, select_tenant_targets

    query = select_tenant_targets().where(Tenant.id == tenant_id)
    row = (await session.execute(query)).tuples().one_or_none()
    return TenantTarget(*row) if row is not None else None


async def delete_tenant(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    doors: tuple[DoorServer, ...],
) -> None:
    from daimon.core import erasure
    from daimon.core.stores import tenant_erasure

    await erasure.set_purge_lock_timeout(session, timeout=erasure.PURGE_LOCK_TIMEOUT)
    async with tenant_erasure.tenant_recording_boundary():
        capture = await tenant_erasure.discover_tenant_capture(session, tenant_id=tenant_id)
        await tenant_erasure.lock_capture_parents(session, capture=capture)
    target = await tenant_erasure.lock_lifecycle_tenant(session, tenant_id=tenant_id)
    if target is None:
        raise tenant_erasure.TenantMissingError(f"tenant {tenant_id} not found")
    await _delete_locked_tenant(session, target=target, capture=capture, doors=doors)


async def delete_retired_tenant(
    session: AsyncSession,
    *,
    retirement: Retirement,
    doors: tuple[DoorServer, ...],
    review: OperatorReview,
) -> None:
    from daimon.core import erasure
    from daimon.core.errors import SettlePending
    from daimon.core.stores import tenant_erasure, tenant_retirement

    tenant_id = retirement.target.tenant_id
    await erasure.set_purge_lock_timeout(session, timeout=erasure.PURGE_LOCK_TIMEOUT)
    async with tenant_erasure.tenant_recording_boundary():
        capture = await tenant_erasure.discover_tenant_capture(session, tenant_id=tenant_id)
        await tenant_erasure.lock_capture_parents(session, capture=capture)
    target = await tenant_erasure.lock_lifecycle_tenant(session, tenant_id=tenant_id)
    if target is None:
        raise tenant_erasure.TenantMissingError(f"tenant {tenant_id} not found")
    if (
        not tenant_erasure.matches_retirement(target, retirement)
        or not tenant_erasure.same_tenant_identity(target, review.target)
        or review.counts is None
    ):
        raise StoreError(
            "The reviewed retirement no longer matches. This command did not delete the tenant."
        )
    if not review.force and await tenant_retirement.has_pending_settle(
        session, tenant_id=tenant_id
    ):
        raise SettlePending(f"tenant {tenant_id} has usage waiting to settle")
    if not review.cascade:
        counts = await get_tenant_dependent_counts(session, tenant_id=tenant_id)
        if counts.total:
            raise tenant_erasure.TenantDependentsError(counts)
    await _delete_locked_tenant(session, target=target, capture=capture, doors=doors)


async def _delete_locked_tenant(
    session: AsyncSession,
    *,
    target: TenantTarget,
    capture: TenantCapture,
    doors: tuple[DoorServer, ...],
) -> None:
    from daimon.core.erasure import ErasureMembershipChanged
    from daimon.core.stores import tenant_erasure
    from daimon.core.stores.erasure_capture import lock_tenant_erasure_web_rows

    tenant_id = target.tenant_id
    async with tenant_erasure.tenant_recording_boundary():
        homes = await tenant_erasure.verify_tenant_capture(session, capture=capture)
        await lock_tenant_erasure_web_rows(
            session, tenant_id=target.tenant_id, account_ids=capture.home_accounts
        )
        if await tenant_erasure.discover_tenant_capture(session, tenant_id=tenant_id) != capture:
            raise ErasureMembershipChanged
        await tenant_erasure.preserve_tenant_receivers(
            session,
            capture=capture,
            target=target,
            homes=homes,
            doors=doors,
        )
    github_user_ids = await github_links_store.lock_departing_github_links(
        session,
        account_ids=capture.home_accounts,
        tenant_id=target.tenant_id,
    )
    if target.platform == "slack":
        await delete_workspace_tokens(session, tenant_id=tenant_id, team_id=target.external_id)
    await delete_settle_state(session, tenant_id=tenant_id)
    await erase_tenant(session, tenant_id=tenant_id)
    await erase_agent_chat_provenance_for_tenant(session, tenant_id=tenant_id)
    result = await session.execute(delete(Tenant).where(Tenant.id == tenant_id))
    if cast(CursorResult[Any], result).rowcount != 1:
        raise tenant_erasure.TenantMissingError(f"tenant {tenant_id} not found")
    await session.flush()
    for github_user_id in github_user_ids:
        await github_links_store.delete_unlinked_user(session, github_user_id=github_user_id)


async def list_expired_archived_tenants(
    session: AsyncSession, *, archived_before: datetime, limit: int
) -> list[TenantTarget]:
    from daimon.core.stores.tenant_erasure import TenantTarget, select_tenant_targets

    rows = await session.execute(
        select_tenant_targets()
        .where(
            Tenant.archived_at < archived_before,
            or_(Tenant.retired_at.is_(None), Tenant.retired_at < Tenant.archived_at),
        )
        .order_by(Tenant.archived_at)
        .limit(limit)
    )
    return [TenantTarget(*row) for row in rows.tuples()]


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
