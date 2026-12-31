"""Content-free outcomes are once-only and never put database I/O on a turn."""

import asyncio
import uuid
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import ModuleType
from unittest.mock import AsyncMock, Mock

import pytest
from anthropic.types.beta.sessions import BetaManagedAgentsSpanModelRequestEndEvent
from daimon.core._models import ThreadLease, ThreadSession, TurnOutcome
from daimon.core.scope import ResolvedConfig
from daimon.core.shared_threads import shared_owner
from daimon.core.stores import mux_state
from daimon.core.stores.domain import SessionPlace
from daimon.core.stores.thread_session_lineage import mark_superseded
from daimon.core.stores.thread_sessions import (
    create_thread_session,
    mark_dead,
    mark_turn_active,
    read_execution_mapping,
    retire_ceiling_mapping,
)
from daimon.core.stores.turn_outcomes import OutcomeRecord, list_for_tenant, record
from daimon.core.turn import run as run_module
from daimon.core.turn.admission import Admission
from daimon.core.turn.outcomes import (
    SideCost,
    TurnObservation,
    drain_outcomes,
    observe_turn,
    record_refusal,
)
from daimon.core.turn.persistence import current_persistence
from daimon.core.turn.prepare import PreparedTurn
from daimon.core.turn.termination import TerminationReason
from daimon.core.usage_compat import event_observation
from daimon.testing.builders import plain_turn_deps
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.turn_fakes import RecordingLifecycle, run_prepared
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.usage import UsageObservation
from mux.state.lease import Lease, Slot
from mux.testing.drivers.anthropic.ma_models import ma_agent, ma_environment, ma_model_usage
from sqlalchemy import event, insert, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from ..conftest import wait_for_origin_lock


@pytest.mark.parametrize("platform", ["discord", "slack", "teams", "scheduler", "headless"])
async def test_refusal_written_once_and_no_content_columns(
    db_session: AsyncSession, db_engine: AsyncEngine, platform: str
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    sm = async_sessionmaker(db_engine, expire_on_commit=False)
    with observe_turn(
        sm, tenant_id=tenant.id, platform=platform, channel_id="channel", thread_id="thread"
    ):
        record_refusal(
            sm,
            tenant_id=tenant.id,
            platform=platform,
            channel_id="channel",
            reason=TerminationReason.ADMISSION_CAP_EXCEEDED,
        )
    await drain_outcomes()
    async with sm() as session:
        rows = await list_for_tenant(session, tenant.id)
    assert len(rows) == 1 and rows[0].reason == TerminationReason.ADMISSION_CAP_EXCEEDED
    assert rows[0].model_calls == 0 and rows[0].input_tokens == 0
    assert rows[0].cost_usd == 0 and rows[0].billing_posture == "none"
    async with sm() as session, session.begin():
        await record(session, rows[0])
    async with sm() as session:
        assert len(await list_for_tenant(session, tenant.id)) == 1
    assert set(asdict(rows[0])) == set(TurnOutcome.__table__.columns.keys())
    assert not {"content", "message", "prompt", "response", "error_message", "tool_input"} & set(
        TurnOutcome.__table__.columns.keys()
    )


async def test_database_failure_is_logged_without_error_message_and_turn_does_not_wait(
    db_session: AsyncSession, db_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    import daimon.core.turn.outcomes as outcomes

    tenant = await make_tenant(db_session)
    await db_session.commit()
    started, release = asyncio.Event(), asyncio.Event()

    async def failing_record(*args, **kwargs):
        started.set()
        await release.wait()
        raise RuntimeError("PRIVATE VALUE MUST NOT BE LOGGED")

    monkeypatch.setattr(outcomes, "record", failing_record)
    observation = TurnObservation(async_sessionmaker(db_engine), tenant.id, "discord")
    with capture_logs() as logs:
        observation.finish(reason=TerminationReason.COMPLETED)
        # finish returned while the DB operation has not even started.
        assert not started.is_set()
        await asyncio.wait_for(started.wait(), timeout=2)
        release.set()
        await drain_outcomes()
    assert any(log["event"] == "turn.outcome_write_failed" for log in logs)
    assert "PRIVATE VALUE" not in str(logs)


@pytest.mark.parametrize("blocked_write", ["outcome_insert", "last_turn_at"])
async def test_ceiling_outcome_replays_once_after_a_lock_timeout(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    monkeypatch: pytest.MonkeyPatch,
    blocked_write: str,
) -> None:
    import daimon.core.turn.outcomes as outcomes

    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session)
        mapping = ThreadSession(
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread",
            ma_session_id="session",
            last_turn_at=datetime.now(UTC),  # On the clock that ends the turn.
        )
        session.add(mapping)
    observation = TurnObservation(sm, tenant.id, "discord", session_id="session")
    attempts: list[OutcomeRecord] = []
    lock_failures: list[str | None] = []
    normal_write_lock_timeout = outcomes._WRITE_LOCK_TIMEOUT_MS
    monkeypatch.setattr(outcomes, "_WRITE_LOCK_TIMEOUT_MS", 1)

    async with sm() as blocker, asyncio.timeout(30):
        if blocked_write == "outcome_insert":
            # An uncommitted outcome with the same ID makes the unique-index check wait.
            await blocker.execute(
                insert(TurnOutcome).values(
                    id=observation.id,
                    tenant_id=tenant.id,
                    platform="discord",
                    origin="chat",
                    reason=TerminationReason.CEILING,
                    started_at=observation.started_at,
                    ended_at=observation.started_at,
                    duration_ms=0,
                    recovered=False,
                    release="test",
                    usage_refs=[],
                )
            )
        else:
            await blocker.execute(
                select(ThreadSession.id).where(ThreadSession.id == mapping.id).with_for_update()
            )

        async def record_then_release(session: AsyncSession, outcome: OutcomeRecord) -> None:
            attempts.append(outcome)
            # PostgreSQL cancels the blocked statement. Release only after the actual
            # lock error, so the first attempt can never win the race with this test.
            try:
                await record(session, outcome)
            except DBAPIError as exc:
                lock_failures.append(getattr(exc.orig, "sqlstate", None))
                await blocker.rollback()
                monkeypatch.setattr(outcomes, "_WRITE_LOCK_TIMEOUT_MS", normal_write_lock_timeout)
                raise

        monkeypatch.setattr(outcomes, "record", record_then_release)
        observation.finish(reason=TerminationReason.CEILING)
        await drain_outcomes()

    assert lock_failures == ["55P03"]
    assert len(attempts) == 2 and attempts[0] is attempts[1]
    outcome = attempts[0]
    assert outcome.reason == TerminationReason.CEILING
    async with sm.begin() as session:
        assert await list_for_tenant(session, tenant.id) == [outcome]
        # A committed ID is already recorded, even if a duplicate arrives with a
        # different end time. The retention clock must still describe the saved turn.
        await record(session, replace(outcome, ended_at=outcome.ended_at + timedelta(days=1)))
        assert await list_for_tenant(session, tenant.id) == [outcome]
        assert (
            await session.scalar(
                select(ThreadSession.last_turn_at).where(ThreadSession.id == mapping.id)
            )
            == outcome.ended_at
        )


async def test_delayed_retirement_keeps_a_superseded_mapping(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        original = await create_thread_session(
            session,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread",
            account_id=account.id,
            ma_session_id="original",
        )

    async with sm() as blocker, sm() as writer, asyncio.timeout(30):
        await blocker.execute(
            select(ThreadSession.id).where(ThreadSession.id == original.id).with_for_update()
        )
        blocker_pid = (await blocker.execute(text("SELECT pg_backend_pid()"))).scalar_one()
        writer_pid = (await writer.execute(text("SELECT pg_backend_pid()"))).scalar_one()
        retirement = asyncio.create_task(mark_dead(writer, id=original.id))
        try:
            await wait_for_origin_lock(sm, blocker=blocker_pid, waiter=writer_pid)
            successor = await create_thread_session(
                blocker,
                tenant_id=tenant.id,
                platform="discord",
                thread_id="thread",
                account_id=account.id,
                ma_session_id="successor",
                predecessor_id=original.id,
            )
            await mark_superseded(blocker, id=original.id, replaced_by_id=successor.id)
            await blocker.commit()
            await retirement
            await writer.commit()
        finally:
            if not retirement.done():
                retirement.cancel()
                await asyncio.gather(retirement, return_exceptions=True)

    async with sm() as session:
        prior = await session.get(ThreadSession, original.id)
        current = await session.get(ThreadSession, successor.id)
        assert prior is not None and prior.status == "superseded"
        assert prior.replaced_by_id == successor.id
        assert current is not None and current.status == "live"


@pytest.mark.parametrize(
    "retirement", ["lock_timeout", "overall_timeout", "new_lease", "owned", "inner_timeout"]
)
async def test_prepared_ceiling_retires_only_under_its_own_lease(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    monkeypatch: pytest.MonkeyPatch,
    retirement: str,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        mapping = await create_thread_session(
            session,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread",
            account_id=account.id,
            ma_session_id="session",
        )

    observation = TurnObservation(sm, tenant.id, "discord")
    admission = Admission(
        account.id, ma_agent(), ma_environment(), ResolvedConfig(), observation=observation
    )
    deps = plain_turn_deps(Mock(), sm)
    prepared = PreparedTurn(
        admission, mapping.ma_session_id, mapping.id, None, False, account.id, AsyncMock()
    )
    lifecycle = RecordingLifecycle()
    loop = asyncio.get_running_loop()
    held: asyncio.Future[Lease] = loop.create_future()
    writer_pid: asyncio.Future[int] = loop.create_future()
    finish_work = asyncio.Event()
    status_at_release: list[str] = []
    turn_limit = 120.0
    timeout = asyncio.timeout
    ceiling = timeout(None)
    retirement_deadline = timeout(None)

    async def hold_provider(*args: object, **kwargs: object) -> None:
        persistence = current_persistence.get()
        assert persistence is not None

        async def hold_pump() -> None:
            async with sm() as db:
                active = await mux_state.current_lease(db, persistence.slot, lock=False)
            assert isinstance(active, tuple)
            held.set_result(active[0])
            await finish_work.wait()
            raise TimeoutError("provider work timed out")

        await persistence.run(hold_pump)

    def observe_retirement(conn, cursor, statement, parameters, *args):
        if statement == "SET LOCAL lock_timeout = '250ms'":
            # Only shorten the server deadline for the lock-timeout case. The
            # takeover test uses a PostgreSQL lock barrier to order both writers.
            if retirement == "lock_timeout":
                return "SET LOCAL lock_timeout = '1ms'", parameters
            elif retirement in ("new_lease", "overall_timeout"):
                writer_pid.set_result(conn.exec_driver_sql("SELECT pg_backend_pid()").scalar_one())
                return "SET LOCAL lock_timeout = 0", parameters
        return statement, parameters

    def controlled_timeout(delay: float | None) -> asyncio.Timeout:
        if delay == turn_limit:
            return ceiling
        if delay == 5 and retirement == "overall_timeout":
            return retirement_deadline
        return timeout(delay)

    monkeypatch.setattr(run_module, "run_turn", hold_provider)
    settle = AsyncMock()
    monkeypatch.setattr(run_module, "_settle", settle)
    monkeypatch.setattr(asyncio, "timeout", controlled_timeout)
    if retirement == "inner_timeout":
        release_lease = mux_state.PostgresStateStore.release_lease

        async def read_then_release(store: mux_state.PostgresStateStore, lease: Lease) -> None:
            async with sm() as session:
                status = (
                    await session.execute(
                        select(ThreadSession.status).where(ThreadSession.id == mapping.id)
                    )
                ).scalar_one()
                status_at_release.append(status)
            await release_lease(store, lease)

        monkeypatch.setattr(mux_state.PostgresStateStore, "release_lease", read_then_release)
    event.listen(
        db_committing_engine.sync_engine, "before_cursor_execute", observe_retirement, retval=True
    )
    now = datetime.now(UTC)
    try:
        with capture_logs() as logs:
            async with sm() as blocker, timeout(30), asyncio.TaskGroup() as group:
                turn = group.create_task(
                    run_prepared(
                        deps,
                        prepared,
                        tenant_id=tenant.id,
                        thread_id="thread",
                        origin="routine",
                        lifecycle=lifecycle,
                        deadline=now + timedelta(seconds=turn_limit),
                        now=lambda: now,
                    )
                )
                original_lease = await held
                if retirement in ("lock_timeout", "overall_timeout"):
                    await blocker.execute(
                        select(ThreadSession.id)
                        .where(ThreadSession.id == mapping.id)
                        .with_for_update()
                    )
                if retirement == "new_lease":
                    acquired_at = original_lease.expires_at + timedelta(seconds=1)
                    newer_lease = await mux_state.acquire_lease(
                        blocker,
                        original_lease.slot,
                        holder="newer",
                        turn_id="new-turn",
                        clock=mux_state.fixed_clock(acquired_at),
                        ttl=timedelta(minutes=1),
                    )
                    assert newer_lease.fence > original_lease.fence
                if retirement == "inner_timeout":
                    finish_work.set()
                else:
                    ceiling.reschedule(loop.time())
                if retirement in ("new_lease", "overall_timeout"):
                    blocker_pid = (
                        await blocker.execute(text("SELECT pg_backend_pid()"))
                    ).scalar_one()
                    await wait_for_origin_lock(sm, blocker=blocker_pid, waiter=await writer_pid)
                if retirement == "overall_timeout":
                    retirement_deadline.reschedule(loop.time())
                if retirement == "new_lease":
                    await mark_turn_active(
                        blocker,
                        id=mapping.id,
                        active_turn_message_id="new-turn",
                        now=acquired_at,
                    )
                    await blocker.commit()
                assert (await turn).termination is TerminationReason.CEILING
                assert len(lifecycle.terminal_failures) == 1
                assert lifecycle.terminal_failures[0][0].termination is TerminationReason.CEILING
                await blocker.rollback()
            await drain_outcomes()
    finally:
        event.remove(db_committing_engine.sync_engine, "before_cursor_execute", observe_retirement)

    assert sum(entry["event"] == "turn.ceiling_retirement_failed" for entry in logs) == (
        retirement in ("lock_timeout", "overall_timeout")
    )
    settle.assert_awaited_once()
    if retirement == "inner_timeout":
        assert not ceiling.expired()
        assert status_at_release == ["dead"]
    async with sm() as session:
        rows = await list_for_tenant(session, tenant.id)
        assert [(row.id, row.reason) for row in rows] == [
            (observation.id, TerminationReason.CEILING)
        ]
        row = await session.get(ThreadSession, mapping.id)
        expected_status = "dead" if retirement in ("owned", "inner_timeout") else "live"
        assert row is not None and row.status == expected_status
        if retirement == "new_lease":
            assert row.active_turn_message_id == "new-turn"
            active = await mux_state.current_lease(session, original_lease.slot, lock=False)
            assert isinstance(active, tuple) and active[0] == newer_lease


@pytest.mark.parametrize("first_writer", ["takeover", "authorization"])
async def test_ceiling_retirement_waits_for_the_lease_before_the_mapping(
    db_committing_engine: AsyncEngine, db_clean: None, first_writer: str
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        mapping = await create_thread_session(
            session,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread",
            account_id=account.id,
            ma_session_id="session",
        )
        slot = Slot(
            thread=ThreadRef(
                channel=ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id=""),
                thread_id=mapping.thread_id,
            ),
            account_id=str(account.id),
        )
        now = await mux_state.database_clock(session)
        if first_writer == "takeover":
            await mux_state.acquire_lease(
                session,
                slot,
                holder="expired",
                turn_id="expired",
                clock=mux_state.fixed_clock(now - timedelta(days=1)),
                ttl=timedelta(minutes=1),
            )
        elif first_writer == "authorization":
            lease = await mux_state.acquire_lease(
                session,
                slot,
                holder="authorized",
                turn_id="authorized-turn",
                clock=mux_state.fixed_clock(now),
                ttl=timedelta(minutes=1),
            )

    writer_pid: asyncio.Future[int] = asyncio.get_running_loop().create_future()

    def observe_retirement(conn, cursor, statement, parameters, *args):
        if statement == "SET LOCAL lock_timeout = '250ms'":
            # The PostgreSQL lock barrier orders the transactions.
            writer_pid.set_result(conn.exec_driver_sql("SELECT pg_backend_pid()").scalar_one())
            return "SET LOCAL lock_timeout = 0", parameters
        return statement, parameters

    engine = db_committing_engine.sync_engine
    event.listen(engine, "before_cursor_execute", observe_retirement, retval=True)
    try:
        async with sm() as blocker, asyncio.timeout(5), asyncio.TaskGroup() as group:
            if first_writer == "authorization":
                # The authorization locks the active lease before reading the mapping.
                active = await mux_state.current_lease(blocker, slot, lock=True, expected=lease)
                assert isinstance(active, tuple) and active[0] == lease
            else:
                # The new active lease is invisible to an unlocked snapshot.
                lease = await mux_state.acquire_lease(
                    blocker,
                    slot,
                    holder="newer",
                    turn_id="new-turn",
                    clock=mux_state.fixed_clock(now),
                    ttl=timedelta(minutes=1),
                )
                await blocker.execute(
                    select(ThreadSession.id).where(ThreadSession.id == mapping.id).with_for_update()
                )
            retirement = group.create_task(
                retire_ceiling_mapping(
                    sm, id=mapping.id, ma_session_id=mapping.ma_session_id, lease=None
                )
            )
            waiting = text("SELECT pg_backend_pid() = ANY(pg_blocking_pids(:waiter))")
            waiter = await writer_pid
            while not await blocker.scalar(waiting, {"waiter": waiter}):
                assert not retirement.done(), "retirement skipped the lease lock"
            if first_writer == "authorization":
                authorized = await read_execution_mapping(
                    blocker,
                    tenant_id=tenant.id,
                    account_id=account.id,
                    thread_id=mapping.thread_id,
                    lock=True,
                )
                assert not isinstance(authorized, str) and authorized.id == mapping.id
            await blocker.commit()
    finally:
        event.remove(engine, "before_cursor_execute", observe_retirement)

    async with sm() as session:
        assert (
            await session.scalar(select(ThreadSession.status).where(ThreadSession.id == mapping.id))
            == "live"
        )
        active = await mux_state.current_lease(session, slot, lock=False)
        assert isinstance(active, tuple) and active[0] == lease


@pytest.mark.parametrize(
    ("platform", "channel_id", "thread_id"),
    [
        ("discord", "dm-channel", "dm:scope"),
        ("web", "web:person", "web:thread"),
    ],
)
async def test_ceiling_retirement_does_not_create_private_lease_rows(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    platform: str,
    channel_id: str,
    thread_id: str,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        mapping = await create_thread_session(
            session,
            tenant_id=tenant.id,
            platform=platform,
            thread_id=thread_id,
            channel_id=channel_id if platform == "web" else None,
            place=SessionPlace(platform, channel_id),
            account_id=account.id,
            ma_session_id="session",
        )

    await retire_ceiling_mapping(sm, id=mapping.id, ma_session_id=mapping.ma_session_id, lease=None)

    async with sm() as session:
        assert (
            await session.scalar(select(ThreadLease.id).where(ThreadLease.tenant_id == tenant.id))
            is None
        )
        row = await session.get(ThreadSession, mapping.id)
        assert row is not None and row.status == "dead"


@pytest.mark.parametrize(
    "holder", ["account", "shared", "legacy_shared", "expired", "before_acquire"]
)
async def test_ceiling_before_lease_preserves_a_mapping_with_a_live_holder(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    monkeypatch: pytest.MonkeyPatch,
    holder: str,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    now = datetime.now(UTC)
    async with sm.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        shared = holder in ("shared", "legacy_shared")
        slot = Slot(
            thread=ThreadRef(
                channel=ChannelRef(
                    tenant_id=str(tenant.id),
                    platform="discord",
                    channel_id="shared-channel" if shared else "",
                ),
                thread_id="thread",
            ),
            account_id=None if shared else str(account.id),
        )
        mapping = await create_thread_session(
            session,
            tenant_id=tenant.id,
            platform="discord",
            thread_id=slot.thread.thread_id,
            account_id=shared_owner(slot) if shared else account.id,
            ma_session_id="session",
            channel_id="budget-channel" if shared else None,
            place=SessionPlace("discord", "shared-channel") if holder == "shared" else None,
        )
        acquired_at = now - timedelta(days=1) if holder == "expired" else now
        lease = await mux_state.acquire_lease(
            session,
            slot,
            holder="first-turn",
            turn_id="first-turn",
            clock=mux_state.fixed_clock(acquired_at),
            ttl=timedelta(minutes=1),
        )

    observation = TurnObservation(sm, tenant.id, "discord")
    admission = Admission(
        account.id, ma_agent(), ma_environment(), ResolvedConfig(), observation=observation
    )
    prepared = PreparedTurn(
        admission, mapping.ma_session_id, mapping.id, None, False, account.id, AsyncMock()
    )
    lifecycle = RecordingLifecycle()
    probe = asyncio.Event()
    timeout = asyncio.timeout
    ceiling = timeout(None)
    turn_limit = 120.0

    async def hold_preparation(*args: object, **kwargs: object) -> None:
        persistence = current_persistence.get()
        if holder == "before_acquire":
            assert persistence is not None and not persistence.lease_acquired
        else:
            assert persistence is None
        probe.set()
        await asyncio.Event().wait()

    stage = "run_turn" if holder == "before_acquire" else "confirmed_tools_for_tenant"
    monkeypatch.setattr(run_module, stage, hold_preparation)
    settle = AsyncMock()
    monkeypatch.setattr(run_module, "_settle", settle)
    monkeypatch.setattr(
        asyncio, "timeout", lambda delay: ceiling if delay == turn_limit else timeout(delay)
    )
    async with timeout(30), asyncio.TaskGroup() as group:
        turn = group.create_task(
            run_prepared(
                plain_turn_deps(Mock(), sm),
                prepared,
                tenant_id=tenant.id,
                thread_id=mapping.thread_id,
                origin="routine",
                lifecycle=lifecycle,
                deadline=now + timedelta(seconds=turn_limit),
                now=lambda: now,
            )
        )
        await probe.wait()
        ceiling.reschedule(asyncio.get_running_loop().time())
        assert (await turn).termination is TerminationReason.CEILING
    assert len(lifecycle.terminal_failures) == 1
    settle.assert_not_awaited()
    await drain_outcomes()

    async with sm() as session:
        saved = await list_for_tenant(session, tenant.id)
        assert [(row.id, row.reason) for row in saved] == [
            (observation.id, TerminationReason.CEILING)
        ]
        row = await session.get(ThreadSession, mapping.id)
        active = await mux_state.current_lease(session, slot, lock=False)
        if holder == "expired":
            assert row is not None and row.status == "dead"
            assert active == "expired"
        else:
            assert row is not None and row.status == "live"
            assert isinstance(active, tuple) and active[0] == lease


async def test_error_between_pipeline_stages_is_recorded(
    db_session: AsyncSession, db_engine: AsyncEngine
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    sm = async_sessionmaker(db_engine)
    with (
        pytest.raises(ValueError),
        observe_turn(sm, tenant_id=tenant.id, platform="slack", origin="handoff"),
    ):
        raise ValueError("unpersisted message")
    await drain_outcomes()
    async with sm() as session:
        rows = await list_for_tenant(session, tenant.id)
    assert len(rows) == 1
    assert rows[0].reason == TerminationReason.UNKNOWN
    assert rows[0].error_class == "ValueError" and rows[0].origin == "handoff"
    assert "unpersisted" not in str(rows[0])


async def test_writer_timeout_and_queue_pressure_do_not_hold_turns(
    db_session: AsyncSession, db_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    import daimon.core.turn.outcomes as outcomes

    tenant = await make_tenant(db_session)
    await db_session.commit()
    started = asyncio.Event()

    async def hung_record(*args, **kwargs):
        started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(outcomes, "record", hung_record)
    monkeypatch.setattr(outcomes, "_WRITE_TIMEOUT_S", 0.05)
    monkeypatch.setattr(outcomes, "_MAX_PENDING", 1)
    sm = async_sessionmaker(db_engine)
    with capture_logs() as logs:
        TurnObservation(sm, tenant.id, "discord").finish()
        TurnObservation(sm, tenant.id, "slack").finish()
        await asyncio.wait_for(drain_outcomes(), timeout=2)
    assert started.is_set()
    assert any(log["event"] == "turn.outcome_queue_full" for log in logs)
    assert any(log.get("error_class") == "TimeoutError" for log in logs)


def test_model_and_migration_reason_constraints_match_the_enum() -> None:
    import ast
    import re
    from pathlib import Path

    from sqlalchemy import CheckConstraint

    expected = {reason.value for reason in TerminationReason}
    model = next(
        c
        for c in TurnOutcome.__table__.constraints
        if isinstance(c, CheckConstraint) and c.name == "ck_turn_outcomes_reason"
    )
    assert set(re.findall(r"'([^']+)'", str(model.sqltext))) == expected
    migration = Path(__file__).parents[2] / "alembic/versions/0029_sys081_turn_outcomes.py"
    tree = ast.parse(migration.read_text())
    checks = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "CheckConstraint"
        and any(
            kw.arg == "name" and ast.literal_eval(kw.value) == "ck_turn_outcomes_reason"
            for kw in node.keywords
        )
    ]
    assert len(checks) == 1
    created = set(re.findall(r"'([^']+)'", ast.literal_eval(checks[0].args[0])))
    latest = _migration("0121_refused_turn_outcome.py").OUTCOME_REASONS
    assert created < expected, "0029 created the constraint with a subset of today's reasons"
    assert set(latest) == expected, "the latest migration that widens the constraint matches"


def _migration(name: str) -> ModuleType:
    import importlib.util
    from pathlib import Path

    path = Path(__file__).parents[2] / "alembic/versions" / name
    spec = importlib.util.spec_from_file_location(f"migration_{path.stem}", path)
    assert spec and spec.loader, f"cannot load {path}"
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _call(tenant_id: uuid.UUID, event_id: str) -> UsageObservation:
    return event_observation(
        BetaManagedAgentsSpanModelRequestEndEvent(
            id=event_id,
            type="span.model_request_end",
            is_error=False,
            model_request_start_id="start",
            processed_at=datetime(2026, 9, 29, tzinfo=UTC),
            model_usage=ma_model_usage(input_tokens=1000, output_tokens=500),
        ),
        session_id="session",
        model_id="claude-sonnet-4-6",
        tenant_id=str(tenant_id),
    )


def test_billed_cost_is_the_marked_up_sum_of_the_turns_calls() -> None:
    tenant_id = uuid.uuid4()
    turn = TurnObservation(async_sessionmaker(), tenant_id, "web", session_id="session")
    assert turn.billed_cost(Decimal(2)) is None, "no call metered, no cost to show"
    turn.note_usage(_call(tenant_id, "a"), metered=True)
    turn.note_usage(_call(tenant_id, "b"), metered=True)
    assert turn.billed_cost(Decimal(2)) == Decimal("0.042000"), (
        "two calls at $0.0105 each, times the markup of 2"
    )
    turn.note_usage(_call(tenant_id, "c").model_copy(update={"output_tokens": None}))
    assert turn.billed_cost(Decimal(2)) is None, "one unpriced call makes the total unknown"


def test_what_helpers_cost_is_counted_apart_from_the_turns_own_calls() -> None:
    tenant_id = uuid.uuid4()
    turn = TurnObservation(async_sessionmaker(), tenant_id, "web", session_id="session")
    turn.note_usage(_call(tenant_id, "a"), metered=True)
    assert turn.side_cost(Decimal(2)) == (0, True), "no helper, nothing more to show"
    turn.side_costs["helper"] = SideCost(Decimal("0.5"))
    turn.side_costs["copy"] = SideCost(Decimal("0.25"))
    assert turn.side_cost(Decimal(2)) == (Decimal("1.500000"), True)
    assert turn.billed_cost(Decimal(2)) == Decimal("0.021000"), "the turn's own row leaves it out"
    turn.side_costs["late"] = SideCost(None)
    assert turn.side_cost(Decimal(2)) == (Decimal("1.500000"), False), "one is not known yet"


@pytest.mark.parametrize(
    ("kwargs", "logged", "failed"),
    [
        ({"reason": TerminationReason.COMPLETED}, True, False),
        ({"reason": TerminationReason.CEILING}, True, True),
        ({"reason": TerminationReason.COMPLETED, "fallback": True}, False, False),
    ],
)
async def test_turn_finished_logs_every_answered_turn_but_not_fallback_finishes(
    kwargs: dict[str, object], logged: bool, failed: bool
) -> None:
    """`turn.finished` is the denominator of the failure rate, so it follows the
    `turn.user_failure` gate (not a fallback finish) without its failure condition."""
    # No database: the background outcome write fails and logs, which this test ignores.
    observation = TurnObservation(
        async_sessionmaker(), uuid.uuid4(), "discord", agent_id="agent", is_dm=True
    )
    with capture_logs() as logs:
        observation.finish(**kwargs)  # pyright: ignore[reportArgumentType]
    await drain_outcomes()
    finished = [e for e in logs if e["event"] == "turn.finished"]
    assert bool(finished) == logged, "turn.finished follows the user-failure gate"
    if logged:
        assert finished[0]["failed"] is failed, "failed mirrors the user-visible failures"
        assert finished[0]["is_dm"] is True and finished[0]["agent_id"] == "agent", (
            "is_dm and agent_id ride on the line"
        )
    assert bool([e for e in logs if e["event"] == "turn.user_failure"]) == failed, (
        "only a failed answer logs turn.user_failure"
    )
