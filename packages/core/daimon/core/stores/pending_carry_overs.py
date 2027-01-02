"""A replacement session's framing, kept until its first message is sent (`turn.run`)."""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import datetime
from typing import cast

from anthropic.types.beta import BetaManagedAgentsSystemContentBlockParam
from daimon.core._models import PendingCarryOver
from daimon.core.stores.domain import PendingCarryOverRow
from daimon.core.who_answers import HoldRecord, Origin, read_hold_record
from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession


async def record_pending_carry_over(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    session_id: str,
    account_id: uuid.UUID | None,
    agent_id: str | None = None,
    space_binding: str | None = None,
    credential_hold: HoldRecord | None = None,
    user_prefix: str,
    system_blocks: Sequence[BetaManagedAgentsSystemContentBlockParam],
) -> None:
    """Keep the framing for `session_id`; the first one written wins."""
    await session.execute(
        insert(PendingCarryOver)
        .values(
            tenant_id=tenant_id,
            session_id=session_id,
            account_id=account_id,
            agent_id=agent_id,
            space_binding=space_binding,
            credential_hold=credential_hold,
            user_prefix=user_prefix,
            system_blocks=[dict(block) for block in system_blocks],
        )
        .on_conflict_do_nothing(constraint="uq_pending_carry_overs_session")
    )


async def get_pending_carry_over(
    session: AsyncSession, *, tenant_id: uuid.UUID, session_id: str
) -> PendingCarryOverRow | None:
    """The framing `session_id` was never sent, or None."""
    row = await session.scalar(
        select(PendingCarryOver).where(
            PendingCarryOver.tenant_id == tenant_id, PendingCarryOver.session_id == session_id
        )
    )
    return PendingCarryOverRow.model_validate(row) if row is not None else None


def pending_carry_over_origin(row: PendingCarryOverRow) -> Origin:
    """Where a kept framing's conversation was made."""
    return Origin(
        agent=row.agent_id,
        space=row.space_binding,
        hold=read_hold_record(row.credential_hold),
    )


async def delete_pending_carry_over(
    session: AsyncSession, *, tenant_id: uuid.UUID, session_id: str
) -> bool:
    """Drop the framing once the session's first message is sent; False if none was held."""
    deleted = await session.scalar(
        delete(PendingCarryOver)
        .where(PendingCarryOver.tenant_id == tenant_id, PendingCarryOver.session_id == session_id)
        .returning(PendingCarryOver.id)
    )
    return deleted is not None


async def delete_stale_pending_carry_overs(
    session: AsyncSession, *, cutoff: datetime, batch_size: int
) -> int:
    """Delete at most `batch_size` rows written before `cutoff`."""
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    victims = (
        select(PendingCarryOver.id)
        .where(PendingCarryOver.created_at < cutoff)
        .order_by(PendingCarryOver.created_at, PendingCarryOver.id)
        .limit(batch_size)
    )
    result = await session.execute(delete(PendingCarryOver).where(PendingCarryOver.id.in_(victims)))
    return cast(CursorResult[object], result).rowcount or 0
