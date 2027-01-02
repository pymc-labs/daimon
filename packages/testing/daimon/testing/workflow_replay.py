"""Set up interrupted deliveries and read the results in workflow replay tests."""

from __future__ import annotations

import uuid
from datetime import datetime

from daimon.core._models import (
    TeamsChannelSubscription,
    TeamsMessageAdmission,
    WorkflowRun,
    WorkflowWait,
)
from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession


async def backdate_question(
    session: AsyncSession, wait_id: uuid.UUID, *, opened_at: datetime
) -> None:
    await session.execute(
        update(WorkflowWait).where(WorkflowWait.id == wait_id).values(opened_at=opened_at)
    )


async def backdate_answer(
    session: AsyncSession, wait_id: uuid.UUID, *, closed_at: datetime
) -> None:
    await session.execute(
        update(WorkflowWait).where(WorkflowWait.id == wait_id).values(closed_at=closed_at)
    )


async def lose_teams_receipts(session: AsyncSession, *message_ids: str) -> None:
    """Simulate a crash after the answer but before the delivery was recorded."""
    await session.execute(
        delete(TeamsMessageAdmission).where(TeamsMessageAdmission.message_id.in_(message_ids))
    )


async def rewind_teams_channel(session: AsyncSession, channel_id: str, *, at: datetime) -> None:
    """Simulate losing the latest watermark. The real store only advances it."""
    await session.execute(
        update(TeamsChannelSubscription)
        .where(TeamsChannelSubscription.channel_id == channel_id)
        .values(last_message_id="1", last_message_at=at)
    )


async def mention_runs(session: AsyncSession) -> int:
    runs = select(func.count()).where(WorkflowRun.trigger_kind == "mention")
    return (await session.execute(runs)).scalar_one()


async def questions(session: AsyncSession) -> list[tuple[str, str | None]]:
    """Status and decision for each question in the test, in the order asked."""
    asked = select(WorkflowWait.status, WorkflowWait.decision).order_by(WorkflowWait.opened_at)
    return [(status, decision) for status, decision in await session.execute(asked)]
