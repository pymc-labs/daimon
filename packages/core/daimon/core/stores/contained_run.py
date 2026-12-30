"""Row reads for the live contained-run checks."""

from __future__ import annotations

import uuid

from daimon.core._models import (
    LeadIntakeExecution,
    SelfHostedAgentRecord,
    TaskContinuation,
)
from daimon.core.stores.domain import TaskContinuationRow
from mux.contracts.resources import AgentSpec
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession


async def record_definition(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str
) -> AgentSpec | None:
    row = await session.get(SelfHostedAgentRecord, agent_id)
    if row is None or row.tenant_id != tenant_id or row.archived_at is not None:
        return None
    try:
        definition = AgentSpec.model_validate(row.spec)
        names = [server.name for server in definition.mcp_servers or ()]
        return definition if definition.name == row.name and len(names) == len(set(names)) else None
    except ValueError:
        return None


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
