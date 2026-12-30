"""Database reads for the inventory-led operator memory purge."""

from __future__ import annotations

import uuid
from typing import Any

from daimon.core._models import (
    WORKFLOW_RUN_STATES,
    AgentChannelMemoryStore,
    AgentMemoryStore,
    AgentPersonalMemoryStore,
    SelfHostedMemory,
    SelfHostedMemoryStore,
    Tenant,
    TenantRetirement,
    ThreadSession,
    WorkflowAttempt,
    WorkflowLane,
    WorkflowRun,
    WorkflowStep,
    WorkspaceMoveMap,
)
from daimon.core.stores.erasure_work import pending_ids as pending_erasure_ids
from daimon.core.stores.session_settle_state import count_recorded_agent_chats
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def pointer_rows(
    sessions: async_sessionmaker[AsyncSession], selected: str | None
) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    tenant_id = uuid.UUID(selected) if selected is not None else None
    async with sessions() as session:
        agents = select(AgentMemoryStore)
        rooms = select(AgentChannelMemoryStore)
        people = select(AgentPersonalMemoryStore)
        if tenant_id is not None:
            agents = agents.where(AgentMemoryStore.tenant_id == tenant_id)
            rooms = rooms.where(AgentChannelMemoryStore.tenant_id == tenant_id)
            people = people.where(AgentPersonalMemoryStore.tenant_id == tenant_id)
        for row in (await session.scalars(agents)).all():
            result.append(
                {
                    "kind": "agent",
                    "tenant_id": str(row.tenant_id),
                    "agent_id": str(row.agent_id),
                    "account_id": None,
                    "platform": None,
                    "channel_id": None,
                    "store_id": row.memory_store_id,
                    "state": "pending",
                }
            )
        for row in (await session.scalars(rooms)).all():
            result.append(
                {
                    "kind": "room",
                    "tenant_id": str(row.tenant_id),
                    "agent_id": str(row.agent_id),
                    "account_id": None,
                    "platform": row.platform,
                    "channel_id": row.channel_id,
                    "store_id": row.memory_store_id,
                    "state": "pending",
                }
            )
        for row in (await session.scalars(people)).all():
            result.append(
                {
                    "kind": "personal",
                    "tenant_id": str(row.tenant_id),
                    "agent_id": str(row.agent_id),
                    "account_id": str(row.account_id),
                    "platform": None,
                    "channel_id": None,
                    "store_id": row.memory_store_id,
                    "state": "pending",
                }
            )
    return sorted(result, key=lambda row: (row["tenant_id"], row["kind"], row["store_id"]))


async def move_store_ids(sessions: async_sessionmaker[AsyncSession]) -> set[str]:
    async with sessions() as session:
        return set(
            (
                await session.scalars(
                    select(WorkspaceMoveMap.new_id).where(WorkspaceMoveMap.kind == "memory_store")
                )
            ).all()
        )


async def workspace_ids(sessions: async_sessionmaker[AsyncSession]) -> set[str]:
    """All local workspaces, including archived ones, for fresh provider verification."""
    async with sessions() as session:
        return {str(value) for value in (await session.scalars(select(Tenant.id))).all()}


async def move_store_id_exists(sessions: async_sessionmaker[AsyncSession], store_id: str) -> bool:
    async with sessions() as session:
        found = await session.scalar(
            select(WorkspaceMoveMap.new_id).where(
                WorkspaceMoveMap.kind == "memory_store", WorkspaceMoveMap.new_id == store_id
            )
        )
        return found is not None


async def pending_work(sessions: async_sessionmaker[AsyncSession]) -> tuple[int, int]:
    async with sessions() as session:
        # Acknowledged erasure rows are history. The erasure worker's own pending
        # query excludes them and work whose account is still live.
        erasures = len(await pending_erasure_ids(session))
        retirements = await session.scalar(select(func.count()).select_from(TenantRetirement))
        return erasures, retirements or 0


async def memory_table_counts(sessions: async_sessionmaker[AsyncSession]) -> tuple[int, int]:
    async with sessions() as session:
        stores = await session.scalar(select(func.count()).select_from(SelfHostedMemoryStore))
        memories = await session.scalar(select(func.count()).select_from(SelfHostedMemory))
        return stores or 0, memories or 0


async def known_in_use_counts(sessions: async_sessionmaker[AsyncSession]) -> dict[str, int]:
    """Database counts for known conversation kinds; never a deletion precondition.

    Archived workspaces are included because their provider stores remain.
    These records cannot prove that all uses of a store have been found.
    """
    live_workflow = WorkflowRun.status.in_(WORKFLOW_RUN_STATES[1:3]) | WorkflowRun.status.notin_(
        WORKFLOW_RUN_STATES
    )
    async with sessions() as session:
        threads = await session.scalar(
            select(func.count())
            .select_from(ThreadSession)
            .where(ThreadSession.active_turn_started_at.is_not(None))
        )
        lanes = await session.scalar(
            select(func.count())
            .select_from(WorkflowLane)
            .join(WorkflowRun, WorkflowRun.id == WorkflowLane.run_id)
            .where(live_workflow, WorkflowLane.session_id.is_not(None))
        )
        attempts = await session.scalar(
            select(func.count())
            .select_from(WorkflowAttempt)
            .join(WorkflowStep, WorkflowStep.id == WorkflowAttempt.step_id)
            .join(WorkflowRun, WorkflowRun.id == WorkflowStep.run_id)
            .where(live_workflow, WorkflowAttempt.session_id.is_not(None))
        )
        agent_chats = await count_recorded_agent_chats(session)
    return {
        "active_threads": threads or 0,
        "workflow_lanes": lanes or 0,
        "workflow_attempts": attempts or 0,
        "agent_chats": agent_chats,
    }
