"""Database reads for the inventory-led operator memory purge."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Any

from daimon.core._models import (
    WORKFLOW_RUN_STATES,
    AgentChannelMemoryStore,
    AgentMemoryStore,
    AgentPersonalMemoryStore,
    SelfHostedMemory,
    SelfHostedMemoryStore,
    SessionSettleState,
    TenantRetirement,
    ThreadSession,
    WorkflowAttempt,
    WorkflowLane,
    WorkflowRun,
    WorkflowStep,
    WorkspaceMoveMap,
)
from daimon.core.stores.erasure_work import pending_ids as pending_erasure_ids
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


@dataclass(frozen=True)
class BusyConversation:
    kind: str
    session_id: str
    tenant_id: uuid.UUID | None
    account_id: uuid.UUID | None
    effective_config: dict[str, Any] | None = None
    local_snapshot_required: bool = False


async def busy_conversations(
    sessions: async_sessionmaker[AsyncSession],
) -> list[BusyConversation]:
    # The canonical workflow state set supplies both live states. An unfamiliar
    # status is busy as well; only known queued and terminal runs are excluded.
    live_workflow = WorkflowRun.status.in_(WORKFLOW_RUN_STATES[1:3]) | WorkflowRun.status.notin_(
        WORKFLOW_RUN_STATES
    )
    async with sessions() as session:
        active = (
            await session.execute(
                select(
                    ThreadSession.ma_session_id,
                    ThreadSession.tenant_id,
                    ThreadSession.account_id,
                    ThreadSession.effective_config,
                ).where(ThreadSession.active_turn_started_at.is_not(None))
            )
        ).all()
        lanes = (
            await session.execute(
                select(WorkflowLane.session_id, WorkflowLane.tenant_id, WorkflowRun.status)
                .join(WorkflowRun, WorkflowRun.id == WorkflowLane.run_id)
                .where(live_workflow, WorkflowLane.session_id.is_not(None))
            )
        ).all()
        attempts = (
            await session.execute(
                select(WorkflowAttempt.session_id, WorkflowAttempt.tenant_id, WorkflowRun.status)
                .join(WorkflowStep, WorkflowStep.id == WorkflowAttempt.step_id)
                .join(WorkflowRun, WorkflowRun.id == WorkflowStep.run_id)
                .where(live_workflow, WorkflowAttempt.session_id.is_not(None))
            )
        ).all()
        agent_chats = (
            await session.scalars(
                select(SessionSettleState.managed_session_id).where(
                    SessionSettleState.agent_chat_grant.is_not(None)
                    | SessionSettleState.agent_chat_sends.is_not(None)
                    | SessionSettleState.unattended_turn_event_id.is_not(None)
                )
            )
        ).all()
    return (
        [
            BusyConversation("active", sid, tenant_id, account_id, config, True)
            for sid, tenant_id, account_id, config in active
        ]
        + [
            BusyConversation(
                "waiting" if status == WORKFLOW_RUN_STATES[2] else "active", sid, tenant_id, None
            )
            for sid, tenant_id, status in (*lanes, *attempts)
        ]
        + [BusyConversation("agent_chat", sid, None, None) for sid in agent_chats]
    )
