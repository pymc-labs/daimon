"""Per-channel spend budgets: one row per (tenant, platform, channel), no row = no limit.

Spend itself lives in the ledger (`tenant_ledger.get_channel_spend`); this
module only stores the limit and its window. Per `guideline:architecture`,
exceptions propagate.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any, cast

from daimon.core._models import ChannelBudget
from daimon.core.stores import read_persisted_columns
from daimon.core.stores.domain import BudgetOnLimit, BudgetWindow, ChannelBudgetRow
from daimon.core.stores.tenants import live_tenant_ids
from sqlalchemy import Select, delete, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession


def _channel_budget_query(
    tenant_id: uuid.UUID, platform: str, channel_id: str
) -> Select[tuple[ChannelBudget]]:
    return select(ChannelBudget).where(
        ChannelBudget.tenant_id == tenant_id,
        ChannelBudget.platform == platform,
        ChannelBudget.channel_id == channel_id,
    )


async def get_channel_budget(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    persisted: bool = False,
) -> ChannelBudgetRow | None:
    query = _channel_budget_query(tenant_id, platform, channel_id)
    if persisted:
        row = (await read_persisted_columns(session, query, reject_new=True)).one_or_none()
        return ChannelBudgetRow.model_validate(row) if row is not None else None
    orm = await session.scalar(query)
    return ChannelBudgetRow.model_validate(orm) if orm is not None else None


async def list_channel_budgets(
    session: AsyncSession, *, tenant_id: uuid.UUID
) -> list[ChannelBudgetRow]:
    rows = await session.scalars(
        select(ChannelBudget)
        .where(ChannelBudget.tenant_id == tenant_id)
        .order_by(ChannelBudget.platform, ChannelBudget.channel_id)
    )
    return [ChannelBudgetRow.model_validate(row) for row in rows]


async def list_alert_budgets(session: AsyncSession, *, platform: str) -> list[ChannelBudgetRow]:
    """Every tenant's alert-only budgets on `platform`, for the alert poller."""
    rows = await session.scalars(
        select(ChannelBudget).where(
            ChannelBudget.platform == platform,
            ChannelBudget.on_limit == "alert",
            ChannelBudget.tenant_id.in_(live_tenant_ids()),
        )
    )
    return [ChannelBudgetRow.model_validate(row) for row in rows]


async def set_channel_budget(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    limit_usd: Decimal,
    window: BudgetWindow,
    starts_at: datetime | None,
    ends_at: datetime | None,
    set_by_account_id: uuid.UUID | None,
    on_limit: BudgetOnLimit = "stop",
    alert_channel_id: str | None = None,
) -> ChannelBudgetRow:
    """Insert or replace the channel's budget; the table's CHECKs refuse bad bounds."""
    values = {
        "limit_usd": limit_usd,
        "window": window,
        "starts_at": starts_at,
        "ends_at": ends_at,
        "set_by_account_id": set_by_account_id,
        "exhausted_notice_key": None,
        "on_limit": on_limit,
        "alert_channel_id": alert_channel_id,
        "alert_window_key": None,
        "alert_level": 0,
    }
    stmt = (
        pg_insert(ChannelBudget)
        .values(tenant_id=tenant_id, platform=platform, channel_id=channel_id, **values)
        .on_conflict_do_update(
            constraint="uq_channel_budgets_tenant_channel",
            set_={**values, "updated_at": func.now()},
        )
        .returning(ChannelBudget)
        # A budget read earlier in this session must not shadow the new values.
        .execution_options(populate_existing=True)
    )
    orm = (await session.execute(stmt)).scalar_one()
    await session.flush()
    return ChannelBudgetRow.model_validate(orm)


async def raise_channel_budget(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    amount_usd: Decimal,
) -> ChannelBudgetRow | None:
    """Add ``amount_usd`` to the channel's limit in one statement; None when it has no budget.

    A raised limit may lift the channel out of its exhausted state, so the
    exhausted notice and the alerts may go out again.
    """
    stmt = (
        update(ChannelBudget)
        .where(
            ChannelBudget.tenant_id == tenant_id,
            ChannelBudget.platform == platform,
            ChannelBudget.channel_id == channel_id,
        )
        .values(
            limit_usd=ChannelBudget.limit_usd + amount_usd,
            updated_at=func.now(),
            exhausted_notice_key=None,
            alert_window_key=None,
            alert_level=0,
        )
        .returning(ChannelBudget)
        .execution_options(populate_existing=True)
    )
    orm = (await session.execute(stmt)).scalar_one_or_none()
    await session.flush()
    return None if orm is None else ChannelBudgetRow.model_validate(orm)


async def delete_channel_budget(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, channel_id: str
) -> bool:
    """True iff a budget was removed."""
    result = await session.execute(
        delete(ChannelBudget).where(
            ChannelBudget.tenant_id == tenant_id,
            ChannelBudget.platform == platform,
            ChannelBudget.channel_id == channel_id,
        )
    )
    await session.flush()
    return cast(CursorResult[Any], result).rowcount > 0


async def claim_exhausted_notice(session: AsyncSession, *, budget_id: uuid.UUID, key: str) -> bool:
    """Record that window ``key``'s exhausted notice is going out; False if it already has.

    One UPDATE, so of several workers refused in the same window only one wins.
    """
    stmt = (
        update(ChannelBudget)
        .where(
            ChannelBudget.id == budget_id,
            ChannelBudget.exhausted_notice_key.is_distinct_from(key),
        )
        .values(exhausted_notice_key=key, updated_at=ChannelBudget.updated_at)
    )
    result = cast(CursorResult[Any], await session.execute(stmt))
    return result.rowcount > 0


async def release_exhausted_notice(
    session: AsyncSession, *, budget_id: uuid.UUID, key: str
) -> None:
    """Undo `claim_exhausted_notice` for window ``key`` when nobody was sent the notice.

    Matching on ``key`` leaves a newer window's claim, or a reset, alone.
    """
    await session.execute(
        update(ChannelBudget)
        .where(ChannelBudget.id == budget_id, ChannelBudget.exhausted_notice_key == key)
        .values(exhausted_notice_key=None, updated_at=ChannelBudget.updated_at)
    )


async def claim_budget_alert(
    session: AsyncSession, *, budget_id: uuid.UUID, key: str, level: int
) -> bool:
    """Record that window ``key``'s alert for multiple ``level`` is going out; False if sent.

    One UPDATE, so of several workers that see the same spend only one wins.
    """
    stmt = (
        update(ChannelBudget)
        .where(
            ChannelBudget.id == budget_id,
            (ChannelBudget.alert_window_key.is_distinct_from(key))
            | (ChannelBudget.alert_level < level),
        )
        .values(alert_window_key=key, alert_level=level, updated_at=ChannelBudget.updated_at)
    )
    return cast(CursorResult[Any], await session.execute(stmt)).rowcount > 0


async def release_budget_alert(
    session: AsyncSession,
    *,
    budget_id: uuid.UUID,
    key: str,
    level: int,
    prior_key: str | None,
    prior_level: int,
) -> None:
    """Undo `claim_budget_alert` when the alert was not delivered.

    Matching on ``key`` and ``level`` leaves a later claim, or a reset, alone.
    """
    await session.execute(
        update(ChannelBudget)
        .where(
            ChannelBudget.id == budget_id,
            ChannelBudget.alert_window_key == key,
            ChannelBudget.alert_level == level,
        )
        .values(
            alert_window_key=prior_key, alert_level=prior_level, updated_at=ChannelBudget.updated_at
        )
    )
