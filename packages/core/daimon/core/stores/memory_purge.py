"""Database reads for the inventory-led operator memory purge."""

from __future__ import annotations

import uuid
from collections import defaultdict
from collections.abc import Awaitable, Callable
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
from daimon.core.stores.erasure_work import pending_ids_query
from daimon.core.stores.session_settle_state import count_recorded_agent_chats
from sqlalchemy import delete, func, literal, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql.selectable import ScalarSelect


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


async def deletion_source_matches(
    session: AsyncSession,
    *,
    store_id: str,
    workspace_id: str | None,
    row: dict[str, Any] | None,
) -> tuple[bool, int, int]:
    """Read all ownership facts in one database statement immediately before send.

    Archived pointer rows count because their provider stores remain.
    """
    models = (AgentMemoryStore, AgentChannelMemoryStore, AgentPersonalMemoryStore)
    counts = [
        select(func.count())
        .select_from(model)
        .where(model.memory_store_id == store_id)
        .scalar_subquery()
        for model in models
    ]
    named_count = counts[0] + counts[1] + counts[2]
    workspace_exists = (
        select(Tenant.id).where(Tenant.id == uuid.UUID(workspace_id)).exists()
        if workspace_id is not None
        else None
    )
    if row is None:
        source_exists = (
            select(WorkspaceMoveMap.new_id)
            .where(WorkspaceMoveMap.kind == "memory_store", WorkspaceMoveMap.new_id == store_id)
            .exists()
        )
        wanted_count = 0
    else:
        tenant = uuid.UUID(row["tenant_id"])
        agent = uuid.UUID(row["agent_id"])
        if row["kind"] == "agent":
            source_exists = (
                select(AgentMemoryStore.memory_store_id)
                .where(
                    AgentMemoryStore.tenant_id == tenant,
                    AgentMemoryStore.agent_id == agent,
                    AgentMemoryStore.memory_store_id == store_id,
                )
                .exists()
            )
        elif row["kind"] == "room":
            source_exists = (
                select(AgentChannelMemoryStore.memory_store_id)
                .where(
                    AgentChannelMemoryStore.tenant_id == tenant,
                    AgentChannelMemoryStore.agent_id == agent,
                    AgentChannelMemoryStore.platform == row["platform"],
                    AgentChannelMemoryStore.channel_id == row["channel_id"],
                    AgentChannelMemoryStore.memory_store_id == store_id,
                )
                .exists()
            )
        elif row["kind"] == "personal":
            source_exists = (
                select(AgentPersonalMemoryStore.memory_store_id)
                .where(
                    AgentPersonalMemoryStore.tenant_id == tenant,
                    AgentPersonalMemoryStore.agent_id == agent,
                    AgentPersonalMemoryStore.account_id == uuid.UUID(row["account_id"]),
                    AgentPersonalMemoryStore.memory_store_id == store_id,
                )
                .exists()
            )
        else:
            return False, 0, 0
        wanted_count = 1
    current_count, source_ok, workspace_ok, erasures, retirements = (
        await session.execute(
            select(
                named_count,
                source_exists,
                workspace_exists if workspace_exists is not None else literal(True),
                *_pending_work_counts(),
            )
        )
    ).one()
    return current_count == wanted_count and source_ok and workspace_ok, erasures, retirements


def _pending_work_counts() -> tuple[ScalarSelect[int], ScalarSelect[int]]:
    return (
        select(func.count()).select_from(pending_ids_query().subquery()).scalar_subquery(),
        select(func.count()).select_from(TenantRetirement).scalar_subquery(),
    )


async def pending_work(sessions: async_sessionmaker[AsyncSession]) -> tuple[int, int]:
    async with sessions() as session:
        return await pending_work_in_session(session)


async def pending_work_in_session(session: AsyncSession) -> tuple[int, int]:
    return (await session.execute(select(*_pending_work_counts()))).tuples().one()


async def selfhosted_entries(
    sessions: async_sessionmaker[AsyncSession], selected: str | None
) -> list[dict[str, Any]]:
    """Store and file IDs for selected workspaces, including archived stores."""
    query = select(SelfHostedMemoryStore.id, SelfHostedMemoryStore.tenant_id).order_by(
        SelfHostedMemoryStore.tenant_id, SelfHostedMemoryStore.id
    )
    files_query = select(
        SelfHostedMemory.store_id,
        SelfHostedMemory.id,
        (SelfHostedMemory.tenant_id != SelfHostedMemoryStore.tenant_id).label("foreign"),
    ).join(SelfHostedMemoryStore, SelfHostedMemoryStore.id == SelfHostedMemory.store_id)
    if selected is not None:
        workspace = uuid.UUID(selected)
        store_in_scope = or_(
            SelfHostedMemoryStore.tenant_id == workspace,
            SelfHostedMemoryStore.id.in_(
                select(SelfHostedMemory.store_id).where(SelfHostedMemory.tenant_id == workspace)
            ),
        )
        query = query.where(store_in_scope)
        files_query = files_query.where(store_in_scope)
    async with sessions() as session:
        file_ids: dict[uuid.UUID, list[str]] = defaultdict(list)
        foreign_stores: set[uuid.UUID] = set()
        for store, file_id, foreign in (await session.execute(files_query)).tuples():
            file_ids[store].append(str(file_id))
            if foreign:
                foreign_stores.add(store)
        return [
            {
                "tenant_id": str(tenant),
                "store_id": str(store),
                "file_ids": sorted(file_ids[store]),
                "foreign_files": store in foreign_stores,
            }
            for store, tenant in (await session.execute(query)).tuples()
        ]


async def delete_selfhosted_entry(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: str,
    store_id: str,
    file_ids: list[str],
    before_delete: Callable[[AsyncSession], Awaitable[None]],
) -> str:
    """Check after the lock and identity reads, then before each SQL delete.

    A request already sent is not rechecked.
    """
    store_uuid = uuid.UUID(store_id)
    tenant_uuid = uuid.UUID(tenant_id)
    inventoried_files = {uuid.UUID(value) for value in file_ids}
    async with sessions.begin() as session:
        owner = await session.scalar(
            select(SelfHostedMemoryStore.tenant_id)
            .where(SelfHostedMemoryStore.id == store_uuid)
            .with_for_update()
        )
        if owner is None:
            return "changed"
        if owner != tenant_uuid:
            return "changed"
        files = (
            (
                await session.execute(
                    select(SelfHostedMemory.id, SelfHostedMemory.tenant_id)
                    .where(SelfHostedMemory.store_id == store_uuid)
                    .with_for_update()
                )
            )
            .tuples()
            .all()
        )
        if any(tenant != tenant_uuid for _, tenant in files):
            return "foreign_files"
        if {file_id for file_id, _ in files} != inventoried_files:
            return "changed"
        if inventoried_files:
            await _delete_own_files_now(
                session, store_uuid, tenant_uuid, inventoried_files, before_delete
            )
        deleted = await _delete_own_store_now(session, store_uuid, tenant_uuid, before_delete)
        return "done" if deleted is not None else "changed"


async def _delete_own_files_now(
    session: AsyncSession,
    store_id: uuid.UUID,
    tenant_id: uuid.UUID,
    file_ids: set[uuid.UUID],
    before_delete: Callable[[AsyncSession], Awaitable[None]],
) -> None:
    await before_delete(session)
    await session.execute(
        delete(SelfHostedMemory).where(
            SelfHostedMemory.store_id == store_id,
            SelfHostedMemory.tenant_id == tenant_id,
            SelfHostedMemory.id.in_(file_ids),
        )
    )


async def _delete_own_store_now(
    session: AsyncSession,
    store_id: uuid.UUID,
    tenant_id: uuid.UUID,
    before_delete: Callable[[AsyncSession], Awaitable[None]],
) -> uuid.UUID | None:
    await before_delete(session)
    return await session.scalar(
        delete(SelfHostedMemoryStore)
        .where(
            SelfHostedMemoryStore.id == store_id,
            SelfHostedMemoryStore.tenant_id == tenant_id,
        )
        .returning(SelfHostedMemoryStore.id)
    )


async def memory_table_counts(
    sessions: async_sessionmaker[AsyncSession], selected: str | None = None
) -> tuple[int, int]:
    async with sessions() as session:
        store_query = select(func.count()).select_from(SelfHostedMemoryStore)
        memory_query = (
            select(func.count())
            .select_from(SelfHostedMemory)
            .join(SelfHostedMemoryStore, SelfHostedMemoryStore.id == SelfHostedMemory.store_id)
        )
        if selected is not None:
            tenant_uuid = uuid.UUID(selected)
            store_query = store_query.where(SelfHostedMemoryStore.tenant_id == tenant_uuid)
            memory_query = memory_query.where(
                or_(
                    SelfHostedMemoryStore.tenant_id == tenant_uuid,
                    SelfHostedMemory.tenant_id == tenant_uuid,
                )
            )
        stores = await session.scalar(store_query)
        memories = await session.scalar(memory_query)
        return stores or 0, memories or 0


async def misplaced_file_count(
    sessions: async_sessionmaker[AsyncSession], selected: str | None
) -> int:
    query = (
        select(func.count())
        .select_from(SelfHostedMemory)
        .join(SelfHostedMemoryStore, SelfHostedMemoryStore.id == SelfHostedMemory.store_id)
        .where(SelfHostedMemory.tenant_id != SelfHostedMemoryStore.tenant_id)
    )
    if selected is not None:
        tenant_uuid = uuid.UUID(selected)
        query = query.where(
            or_(
                SelfHostedMemoryStore.tenant_id == tenant_uuid,
                SelfHostedMemory.tenant_id == tenant_uuid,
            )
        )
    async with sessions() as session:
        return await session.scalar(query) or 0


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
