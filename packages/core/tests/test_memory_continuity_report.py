"""The operator count includes persisted and direct conversations without reading content."""

from __future__ import annotations

from datetime import UTC, datetime

from anthropic.types.beta.sessions import BetaManagedAgentsSessionStatusIdleEvent
from daimon.core._models import WorkflowLane, WorkflowRun
from daimon.core.memory_continuity_report import count_memory_conversations
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from daimon.testing.workflows import make_world
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    build_fake_anthropic,
    combine_handlers,
    make_fake_ma_handler,
)
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def test_memory_counts_include_unreadable_chat_and_paused_direct_chat(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await create_thread_session(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="old-thread",
        account_id=account.id,
        ma_session_id="session_unreadable",
    )
    await db_session.commit()
    state = FakeSessionsState(ma=FakeMAState())
    agent = ma_agent(id="agent_memory", tenant_id=tenant.id, name="helper")
    state.ma.agents[agent.id] = agent.model_dump(mode="json")
    client = build_fake_anthropic(
        combine_handlers(make_fake_sessions_handler(state), make_fake_ma_handler(state.ma))
    )
    direct = await client.beta.sessions.create(
        agent=agent.id,
        environment_id="env_memory",
        metadata={"daimon_tenant": str(tenant.id), "daimon_agent_chat": "true"},
        resources=[
            {"type": "memory_store", "memory_store_id": "memstore_old", "access": "read_only"}
        ],
    )
    await client.beta.sessions.create(
        agent=agent.id,
        environment_id="env_memory",
        metadata={"daimon_tenant": str(tenant.id), "daimon_agent_chat": "true"},
        resources=[
            {"type": "memory_store", "memory_store_id": "memstore_idle", "access": "read_only"}
        ],
    )
    state.events[direct.id].append(
        BetaManagedAgentsSessionStatusIdleEvent(
            id="pause",
            type="session.status_idle",
            processed_at=datetime.now(UTC),
            stop_reason={"type": "requires_action", "event_ids": []},
        ).model_dump(mode="json")
    )
    try:
        counts = await count_memory_conversations(client, db_session_factory, tenant_id=tenant.id)
        assert (
            counts.idle,
            counts.turn_running,
            counts.turn_paused,
            counts.waiting_workflow_run,
        ) == (
            1,
            1,
            1,
            0,
        )
    finally:
        await client.close()


async def test_memory_counts_include_a_waiting_workflow_with_an_unreadable_session(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    run = await world.run()
    await db_session.execute(
        update(WorkflowRun).where(WorkflowRun.id == run.id).values(status="waiting")
    )
    db_session.add(
        WorkflowLane(
            tenant_id=world.tenant_id,
            run_id=run.id,
            lane_key="main",
            agent_id="agent_missing",
            session_id="session_unreadable",
        )
    )
    await db_session.commit()
    state = FakeSessionsState(ma=FakeMAState())
    client = build_fake_anthropic(
        combine_handlers(make_fake_sessions_handler(state), make_fake_ma_handler(state.ma))
    )
    try:
        counts = await count_memory_conversations(
            client, db_session_factory, tenant_id=world.tenant_id
        )
        assert counts.waiting_workflow_run == 1
        assert counts.idle == counts.turn_running == counts.turn_paused == 0
    finally:
        await client.close()
