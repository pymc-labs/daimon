"""Row reads for the live contained-run checks."""

from __future__ import annotations

import uuid

from daimon.core._models import (
    LeadIntakeExecution,
    TaskContinuation,
)
from daimon.core.stores.domain import TaskContinuationRow
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession


async def private_fire_routine_id(
    session: AsyncSession, *, tenant_id: uuid.UUID, fire_id: uuid.UUID
) -> uuid.UUID | None:
    return await session.scalar(
        select(LeadIntakeExecution.routine_id).where(
            LeadIntakeExecution.id == fire_id,
            LeadIntakeExecution.tenant_id == tenant_id,
        )
    )


async def watch_row(
    session: AsyncSession, *, tenant_id: uuid.UUID, watch_id: uuid.UUID
) -> TaskContinuationRow | None:
    row = await session.scalar(
        select(TaskContinuation).where(
            TaskContinuation.id == watch_id,
            TaskContinuation.tenant_id == tenant_id,
        )
    )
    return None if row is None else TaskContinuationRow.model_validate(row)
