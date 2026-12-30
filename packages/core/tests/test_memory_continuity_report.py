"""The operator count includes persisted and direct conversations without reading content."""

from __future__ import annotations

from daimon.core._models import ThreadSession, WorkflowLane, WorkflowRun
from daimon.core.memory_continuity_report import count_memory_conversations
from daimon.core.session_compat import MemoryMountSnapshot
from daimon.core.stores.session_memory_records import record_created, set_turn_state
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.workflows import make_world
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
    for session_id, state in (("direct_paused", "paused"), ("direct_running", "rescheduling")):
        await record_created(
            db_session,
            session_id=session_id,
            tenant_id=tenant.id,
            agent_id="agent_memory",
            account_id=account.id,
            snapshot=MemoryMountSnapshot(shared_store_id="memstore_old"),
        )
        await db_session.flush()
        await set_turn_state(db_session, session_id=session_id, state=state)
    await create_thread_session(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="retired-thread",
        account_id=account.id,
        ma_session_id="retired_session",
    )
    await record_created(
        db_session,
        session_id="retired_session",
        tenant_id=tenant.id,
        agent_id="agent_memory",
        account_id=account.id,
        snapshot=MemoryMountSnapshot(shared_store_id="memstore_old"),
    )
    await db_session.execute(
        update(ThreadSession)
        .where(ThreadSession.ma_session_id == "retired_session")
        .values(status="dead")
    )
    await db_session.commit()
    counts = await count_memory_conversations(db_session_factory, tenant_id=tenant.id)
    assert (
        counts.idle,
        counts.turn_running,
        counts.turn_paused,
        counts.waiting_workflow_run,
    ) == (0, 2, 1, 0)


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
    counts = await count_memory_conversations(db_session_factory, tenant_id=world.tenant_id)
    assert counts.waiting_workflow_run == 1
    assert counts.idle == counts.turn_running == counts.turn_paused == 0
