"""Persistent dispatch must keep ticking while routines run, without duplicate fires."""

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from functools import partial
from types import SimpleNamespace

import pytest
from daimon.core import scheduler
from daimon.core._models import Routine
from daimon.core.fire import run as fire_run
from daimon.core.fire.store import FireResult
from daimon.core.scheduler import (
    RoutineDispatcher,
    _record_fire_error,
    drain_owner_notices,
    run_one_tick,
)
from daimon.core.stores import routines as routine_store
from daimon.core.stores.domain import CatchUpPolicy, RoutineRow, TenantRow
from daimon.core.stores.routines import get_routine, update_routine
from daimon.core.tool_safety import OPEN_TOOL_SAFETY
from daimon.core.turn.outcomes import current_outcome
from daimon.core.turn.termination import TerminationReason
from daimon.testing.builders import new_routine
from daimon.testing.coordination import wait_parked
from daimon.testing.db import sibling_nullpool_engine
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.stopped_clock import stopped_clock
from mux.testing.drivers.anthropic.ma import MARouter
from mux.testing.drivers.anthropic.ma_models import ma_session
from sqlalchemy import event, select, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from .turn_io_support import TurnIOSpy

_run_one_tick = partial(run_one_tick, max_age=timedelta(minutes=15), dispatch_timeout_s=60)


@pytest.fixture
def db_session_factory(
    db_engine: AsyncEngine,
    db_session: AsyncSession,
) -> async_sessionmaker[AsyncSession]:
    """Concurrent fire finalizers need independent connections, as in production.

    db_session triggers schema cleanup; these tests commit setup before dispatch.
    """
    return async_sessionmaker(bind=db_engine, expire_on_commit=False)


NOW = datetime(2026, 9, 28, 12, tzinfo=UTC)


async def seed(
    session: AsyncSession,
    *,
    due: datetime,
    policy: CatchUpPolicy = "skip",
    tenant: TenantRow | None = None,
) -> RoutineRow:
    tenant = tenant or await make_tenant(session)
    row = await new_routine(
        session, tenant, agent_id="agent", next_fire_at=due, catch_up_policy=policy
    )
    await session.commit()
    return row


async def test_slow_routine_does_not_block_next_tick_or_overlap_itself(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    slow = await seed(db_session, due=NOW - timedelta(minutes=1), policy="run-once")
    finished_clock = NOW
    dispatcher = RoutineDispatcher(2, clock=lambda: finished_clock)
    release, started, fast_done = asyncio.Event(), asyncio.Event(), asyncio.Event()
    fired = []

    async def fire(row: RoutineRow) -> None:
        fired.append(row.id)
        if row.id == slow.id:
            started.set()
            await release.wait()
            await scheduler.RoutineFireStore(db_session_factory, row).finish(
                FireResult(tail="old result")
            )
        else:
            fast_done.set()

    async def tick(now: datetime) -> None:
        await _run_one_tick(
            now=now, sm=db_session_factory, fire=fire, max_concurrent_fires=2, dispatcher=dispatcher
        )

    try:
        await asyncio.wait_for(tick(NOW), timeout=10)
        await asyncio.wait_for(started.wait(), timeout=10)
        later = NOW + timedelta(days=1)
        fast = await seed(db_session, due=later - timedelta(minutes=1))
        await asyncio.wait_for(tick(later), timeout=10)
        await asyncio.wait_for(fast_done.wait(), timeout=10)
        assert fired.count(slow.id) == 1
        assert fired.count(fast.id) == 1
        assert slow.id in dispatcher.in_flight_ids
        async with db_session_factory() as session:
            row = await get_routine(session, slow.id, tenant_id=slow.tenant_id)
        assert row is not None
        assert row.last_skip_reason == "in_flight"
        assert row.last_skipped_from == NOW + timedelta(minutes=1)
        assert row.last_skipped_until == later

        # Completing an old run must preserve a schedule edited while it ran.
        edited_next = later + timedelta(minutes=1)
        finished_clock = later + timedelta(minutes=2)
        async with db_session_factory() as session, session.begin():
            await update_routine(
                session,
                slow.id,
                edited_by=slow.created_by_user_id,
                tenant_id=slow.tenant_id,
                cron_expr="0 */5 * * *",
                next_fire_at=edited_next,
            )
        # A tick during the old run must also preserve the new, now-due schedule.
        await tick(finished_clock)
        async with db_session_factory() as session:
            during = await get_routine(session, slow.id, tenant_id=slow.tenant_id)
        assert during is not None and during.next_fire_at == edited_next
        release.set()
        await dispatcher.drain()
        async with db_session_factory() as session:
            edited = await get_routine(session, slow.id, tenant_id=slow.tenant_id)
        assert edited is not None and edited.next_fire_at == edited_next
        assert edited.last_result_tail is None
    finally:
        release.set()
        await dispatcher.close()


@pytest.mark.parametrize("policy,expected_fires", [("skip", 0), ("run-once", 1)])
async def test_missed_slots_skip_or_coalesce_once(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    policy: CatchUpPolicy,
    expected_fires: int,
) -> None:
    due = NOW - timedelta(days=2)
    routine = await seed(db_session, due=due, policy=policy)
    fired = []

    async def fire(row: RoutineRow) -> None:
        fired.append(row.id)

    for _ in range(2):
        await _run_one_tick(
            now=NOW,
            sm=db_session_factory,
            fire=fire,
            max_concurrent_fires=2,
            wait_for_completion=True,
        )
    assert fired == [routine.id] * expected_fires
    async with db_session_factory() as session:
        row = await get_routine(session, routine.id, tenant_id=routine.tenant_id)
    assert row is not None and row.next_fire_at is not None and row.next_fire_at > NOW
    if policy == "skip":
        assert row.last_skip_reason == "stale"
        assert row.last_skipped_from == due
        assert row.last_skipped_until == NOW
    else:
        assert row.last_fired_at == NOW


async def test_capacity_remains_bounded_across_ticks_and_shutdown_joins_fires(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    first = await seed(db_session, due=NOW - timedelta(minutes=2))
    pending = await seed(db_session, due=NOW - timedelta(minutes=1))
    finish = datetime(2026, 9, 28, 12, 1, 59, 500_000, tzinfo=UTC)
    dispatcher = RoutineDispatcher(1, clock=lambda: finish)
    started, release = asyncio.Event(), asyncio.Event()
    cleanup_started, cleanup_finished = asyncio.Event(), asyncio.Event()
    fired = []

    async def fire(row: RoutineRow) -> None:
        fired.append(row.id)
        observation = current_outcome.get()
        assert observation is not None
        observation.session_id = "ses_running"  # its agent may have its input now
        started.set()
        try:
            await asyncio.Future()
        finally:
            cleanup_started.set()
            await release.wait()
            cleanup_finished.set()

    async def tick() -> None:
        await _run_one_tick(
            now=NOW, sm=db_session_factory, fire=fire, max_concurrent_fires=1, dispatcher=dispatcher
        )

    try:
        await tick()
        await asyncio.wait_for(started.wait(), timeout=10)
        await tick()
        assert len(fired) == 1
        # UPDATE RETURNING does not promise claim order. Check whichever fire
        # acquired the semaphore, without relying on physical row ordering.
        running, waiting = (first, pending) if fired[0] == first.id else (pending, first)
        assert fired == [running.id]
        async with db_session_factory() as session:
            row = await get_routine(session, waiting.id, tenant_id=waiting.tenant_id)
        assert row is not None and row.last_fired_at == NOW
        async with asyncio.TaskGroup() as joins:
            joins.create_task(dispatcher.close())
            await cleanup_started.wait()
            closing_again = asyncio.Event()

            async def close_again() -> None:
                closing_again.set()
                await dispatcher.close()

            joins.create_task(close_again())
            await closing_again.wait()
            release.set()
        assert cleanup_finished.is_set(), "joining twice must not interrupt provider cleanup"
        assert not dispatcher.in_flight_ids
        async with db_session_factory() as session:
            stopped = await get_routine(session, running.id, tenant_id=running.tenant_id)
        assert stopped is not None and stopped.last_error == "scheduler_shutdown", (
            "a started fire is a failure and never runs again"
        )
        assert stopped.next_fire_at == datetime(2026, 9, 28, 12, 2, tzinfo=UTC)
        async with db_session_factory() as session:
            cancelled = await get_routine(session, waiting.id, tenant_id=waiting.tenant_id)
        assert cancelled is not None and cancelled.last_error is None, "no error for a waiter"
        assert cancelled.next_fire_at == waiting.next_fire_at, "its slot is given back"
        assert fired == [running.id]
    finally:
        release.set()
        await dispatcher.close()


@pytest.mark.parametrize("fault", ["rolled_back", "answer_lost", "database_gone"])
async def test_a_give_back_with_no_answer_is_a_cut_run_only_if_it_did_not_happen(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    fault: str,
) -> None:
    """Never both, and never neither while the database answers: a give-back rolled back is
    a failure its owner hears of once; one that committed though its answer was lost runs
    again and is no failure; with no database at all, two log lines are left."""
    routine = await seed(db_session, due=NOW - timedelta(minutes=1))
    dispatcher = RoutineDispatcher(1, clock=lambda: NOW)
    waiting, written = asyncio.Event(), asyncio.Event()
    timers = []
    deadlines = []
    finish = NOW + timedelta(seconds=7)

    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            assert tz is UTC
            return finish

    @asynccontextmanager
    async def deadline(delay):
        deadlines.append(delay)
        async with asyncio.timeout(None) as timer:
            timers.append(timer)
            yield timer

    monkeypatch.setattr(routine_store, "datetime", FixedDateTime)
    notice_tasks = []

    def create_task(coro, **kwargs):
        task = asyncio.create_task(coro, **kwargs)
        if kwargs.get("name") == "routine.owner_notice":
            notice_tasks.append(task)
        return task

    monkeypatch.setattr(
        scheduler,
        "asyncio",
        SimpleNamespace(**(vars(asyncio) | {"timeout": deadline, "create_task": create_task})),
    )
    told: list[str] = []
    give_back = scheduler.release_claimed_slot
    lost = OperationalError("UPDATE routines", {}, Exception("connection lost"))

    async def fire(_row: RoutineRow) -> None:
        waiting.set()  # no session bound: its agent has nothing
        await asyncio.Event().wait()

    async def notify(_row: RoutineRow, reason: str, _channel_told: bool) -> None:
        told.append(reason)

    async def release(session: AsyncSession, row: RoutineRow) -> bool:
        if fault == "answer_lost":
            async with db_session_factory() as other, other.begin():
                await give_back(other, row)
            raise lost
        if fault == "database_gone":
            raise lost
        await give_back(session, row)
        written.set()
        timers[-1].reschedule(asyncio.get_running_loop().time() - 1)
        await asyncio.Event().wait()
        raise AssertionError("controlled expiry did not interrupt the release")

    async def no_database(_session: AsyncSession, _row: RoutineRow) -> bool:
        raise lost

    monkeypatch.setattr(scheduler, "release_claimed_slot", release)
    monkeypatch.setattr(scheduler, "release_unstarted_slot", release, raising=False)
    if fault == "database_gone":
        monkeypatch.setattr(scheduler, "record_cut_unless_given_back", no_database)
    await _run_one_tick(
        now=NOW,
        sm=db_session_factory,
        fire=fire,
        max_concurrent_fires=1,
        dispatcher=dispatcher,
        notify_owner=notify,
    )
    task = dispatcher._tasks[routine.id]
    try:
        await wait_parked(waiting, task, "unstarted fire")
        with capture_logs() as logs:
            await dispatcher.close()
        await asyncio.gather(*notice_tasks)
    finally:
        await dispatcher.close()
        await drain_owner_notices(timeout_s=0)

    async with db_session_factory() as session:
        row = await get_routine(session, routine.id, tenant_id=routine.tenant_id)
    assert row is not None
    given_back = row.next_fire_at == routine.next_fire_at
    assert (row.last_error, given_back, told) == {
        "rolled_back": ("scheduler_shutdown", False, [TerminationReason.INTERRUPTED]),
        "answer_lost": (None, True, []),
        "database_gone": (None, False, []),
    }[fault]
    assert written.is_set() == (fault == "rolled_back"), "the timeout came after the write"
    events = {e["event"] for e in logs}
    assert "release_claimed_slot failed" in events
    assert ("routine.fire_failed" in events) == (fault == "rolled_back"), "an issue iff recorded"
    assert ("record_cut_unless_given_back failed" in events) == (fault == "database_gone")
    assert deadlines == [1, scheduler.SLOT_RELEASE_TIMEOUT_S, scheduler.CUT_RECORD_TIMEOUT_S]
    assert task.cancelled()
    if fault == "rolled_back":
        assert timers[1].expired()
        assert row.last_finished_at == finish
        assert row.last_finished_claim_at == NOW
        assert row.last_result_tail is None
    else:
        assert row.last_finished_at is None
        assert row.last_finished_claim_at is None
    assert "scheduler.interrupted_completion_unconfirmed" not in events


@pytest.mark.parametrize(
    ("finish", "next_minute", "save_result"),
    [
        ("12:02:59.500000", 3, False),
        ("12:03:00", 4, False),
        ("12:03:00.500000", 4, False),
        ("12:03:00", 4, True),
    ],
    ids=["before", "on", "after", "later-slots-after-result"],
)
async def test_slots_due_between_ticks_are_skipped_when_fire_completes(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    finish: str,
    next_minute: int,
    save_result: bool,
) -> None:
    routine = await seed(db_session, due=NOW - timedelta(minutes=1), policy="run-once")
    finished_at = datetime.fromisoformat(f"2026-09-28T{finish}+00:00")
    result_at = NOW + timedelta(minutes=1)
    clock = result_at if save_result else finished_at
    dispatcher = RoutineDispatcher(1, clock=lambda: clock)
    fired = []

    async def fire(row: RoutineRow) -> None:
        nonlocal clock
        observation = current_outcome.get()
        assert observation is not None
        observation.session_id = "ses_completed"
        fired.append(row.id)
        if save_result:
            await scheduler.RoutineFireStore(db_session_factory, row).finish(
                FireResult(tail="ready")
            )
            clock = finished_at

    await _run_one_tick(
        now=NOW, sm=db_session_factory, fire=fire, max_concurrent_fires=1, dispatcher=dispatcher
    )
    await dispatcher.drain()
    await _run_one_tick(
        now=finished_at,
        sm=db_session_factory,
        fire=fire,
        max_concurrent_fires=1,
        dispatcher=dispatcher,
    )
    await dispatcher.drain()
    assert fired == [routine.id]
    async with db_session_factory() as session:
        row = await get_routine(session, routine.id, tenant_id=routine.tenant_id)
    assert row is not None and row.last_skip_reason == "in_flight"
    assert row.last_skipped_from == NOW + timedelta(minutes=2 if save_result else 1)
    assert row.last_skipped_until == finished_at
    assert row.next_fire_at == datetime(2026, 9, 28, 12, next_minute, tzinfo=UTC)
    if save_result:
        assert row.last_finished_at == result_at
    await dispatcher.close()


@pytest.mark.parametrize("policy", ["run-once", "skip"])
@pytest.mark.parametrize("destination", ["channel", "dm"])
@pytest.mark.parametrize("exit_path", ["normal", "shutdown", "lost_reply"])
async def test_cleanup_lock_timeout_does_not_dispatch_an_elapsed_slot(
    db_engine: AsyncEngine,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    policy: CatchUpPolicy,
    destination: str,
    exit_path: str,
) -> None:
    tenant = await make_tenant(db_session)
    routine = await new_routine(
        db_session,
        tenant,
        created_by_user_id="123",
        destination_kind=destination,
        destination_id="123" if destination == "dm" else "channel",
        next_fire_at=NOW - timedelta(minutes=1),
        catch_up_policy=policy,
    )
    await db_session.commit()
    finish = NOW + timedelta(minutes=5)
    dispatcher = RoutineDispatcher(1, clock=lambda: finish)
    restarted = RoutineDispatcher(1, clock=lambda: finish)
    fired: list[datetime | None] = []
    notices: list[str] = []
    locked_after_finish = asyncio.Event()
    skip = scheduler.skip_slots_during_fire
    blocker_engine = sibling_nullpool_engine(db_engine)
    blockers = async_sessionmaker(blocker_engine)

    async def lock_during_cleanup(session: AsyncSession, **kwargs) -> None:
        if fired != [routine.next_fire_at]:
            await skip(session, **kwargs)
            return
        # Hold a different transaction's row lock across the real cleanup statement.
        async with blockers() as blocker, blocker.begin():
            locked = await blocker.scalar(
                select(Routine).where(Routine.id == routine.id).with_for_update()
            )
            assert locked is not None
            assert locked.last_result_tail == "ready"
            assert locked.delivery_status == "pending"
            locked_after_finish.set()
            if exit_path == "shutdown":
                dispatcher.begin_shutdown()
            await session.execute(text("SET LOCAL lock_timeout = '1ms'"))
            await skip(session, **kwargs)

    def lose_commit_reply(*_args: object) -> None:
        raise OperationalError("COMMIT", {}, ConnectionError("lost commit reply"))

    async def record(session: AsyncSession, routine_id, **kwargs) -> bool:
        if exit_path == "lost_reply" and len(fired) == 1:
            event.listen(session.sync_session, "after_commit", lose_commit_reply, once=True)
        return await routine_store.record_result(session, routine_id, **kwargs)

    async def notify(_row: RoutineRow, reason: str, _channel_told: bool) -> None:
        notices.append(reason)

    async def fire(row: RoutineRow) -> None:
        fired.append(row.last_fired_slot)
        observation = current_outcome.get()
        assert observation is not None
        observation.session_id = "ses_completed"
        await scheduler.RoutineFireStore(db_session_factory, row, notify, record=record).finish(
            FireResult(tail="ready", delivery="pending", problem="missing_input")
        )

    monkeypatch.setattr(scheduler, "skip_slots_during_fire", lock_during_cleanup)

    async def tick(now: datetime, owner: RoutineDispatcher) -> None:
        await _run_one_tick(
            now=now,
            sm=db_session_factory,
            fire=fire,
            max_concurrent_fires=1,
            dispatcher=owner,
            notify_owner=notify,
        )

    async def claim_delivery(now: datetime, *, settle: bool) -> list[RoutineRow]:
        async with db_session_factory() as session, session.begin():
            rows = await routine_store.claim_routine_deliveries(
                session,
                platform=tenant.platform,
                owner="poster",
                now=now,
                lease=timedelta(minutes=1),
            )
            if settle:
                [delivery] = rows
                assert await routine_store.settle_routine_delivery(
                    session, delivery.id, owner="poster", status="delivered", now=now
                )
            return rows

    with stopped_clock():
        try:
            await tick(NOW, dispatcher)
            task = dispatcher._tasks[routine.id]
            with capture_logs() as logs:
                await wait_parked(locked_after_finish, task, "post-result cleanup row lock")
                if exit_path == "shutdown":
                    await dispatcher.close()
                    assert task.cancelled()
                else:
                    await task

            [delivery] = await claim_delivery(finish, settle=True)
            assert delivery.id == routine.id
            assert delivery.last_fired_slot == routine.next_fire_at
            await tick(finish, restarted)
            await restarted.drain()
            timeout_logs = [e for e in logs if e["event"] == "scheduler.completion_skip_failed"]
            assert fired == [routine.next_fire_at], f"PostgreSQL cleanup errors: {timeout_logs}"
            assert not timeout_logs
            assert delivery.last_finished_at == finish
            assert delivery.last_finished_claim_at == NOW
            assert delivery.last_error is None
            assert delivery.last_problem == "missing_input"
            assert delivery.last_skipped_from == NOW + timedelta(minutes=1)
            assert delivery.last_skipped_until == finish
            next_slot = finish + timedelta(minutes=1)
            assert delivery.next_fire_at == next_slot
            assert await claim_delivery(finish, settle=False) == []
            await drain_owner_notices(timeout_s=0)
            assert len(notices) == (0 if exit_path == "lost_reply" else 1)

            await tick(next_slot, restarted)
            await restarted.drain()
            assert fired == [routine.next_fire_at, next_slot]
        finally:
            await dispatcher.close()
            await restarted.close()
            await blocker_engine.dispose()


async def test_tick_returns_dispatcher_without_waiting_for_a_fire(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await seed(db_session, due=NOW - timedelta(minutes=1))
    started, release = asyncio.Event(), asyncio.Event()

    async def fire(row: RoutineRow) -> None:
        started.set()
        await release.wait()

    dispatcher = await asyncio.wait_for(
        _run_one_tick(now=NOW, sm=db_session_factory, fire=fire, max_concurrent_fires=1),
        timeout=10,
    )
    try:
        await asyncio.wait_for(started.wait(), timeout=10)
        assert len(dispatcher.in_flight_ids) == 1
    finally:
        release.set()
        await dispatcher.close()


async def test_default_skip_claimed_batch_survives_wait_past_freshness_window(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    first = await seed(db_session, due=NOW - timedelta(minutes=2))
    queued = await seed(db_session, due=NOW - timedelta(minutes=1))
    finished_clock = NOW
    dispatcher = RoutineDispatcher(1, clock=lambda: finished_clock)
    started, release = asyncio.Event(), asyncio.Event()
    fired = []

    async def fire(row: RoutineRow) -> None:
        fired.append(row.id)
        if len(fired) == 1:
            started.set()
            await release.wait()

    async def tick(now: datetime) -> None:
        await _run_one_tick(
            now=now, sm=db_session_factory, fire=fire, max_concurrent_fires=1, dispatcher=dispatcher
        )

    try:
        await tick(NOW)
        await asyncio.wait_for(started.wait(), timeout=10)
        assert len(fired) == 1
        assert dispatcher.in_flight_ids == {first.id, queued.id}
        # Baseline claimed both fresh slots before waiting for the semaphore.
        # Tick repeatedly past max_age: the second claimed fire must survive.
        finished_clock = NOW + timedelta(minutes=16)
        await tick(finished_clock)
        await tick(finished_clock + timedelta(minutes=1))
        assert len(fired) == 1
        release.set()
        await asyncio.wait_for(dispatcher.drain(), timeout=10)
        assert set(fired) == {first.id, queued.id}
        assert len(fired) == 2
        async with db_session_factory() as session:
            row = await get_routine(session, queued.id, tenant_id=queued.tenant_id)
        assert row is not None and row.last_fired_at == NOW
    finally:
        release.set()
        await dispatcher.close()


async def test_claimed_queue_stays_bounded_across_ticks(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    rows = [await seed(db_session, due=NOW - timedelta(minutes=1)) for _ in range(21)]
    dispatcher = RoutineDispatcher(1, clock=lambda: NOW)
    release, started = asyncio.Event(), asyncio.Event()
    fired = []

    async def fire(row: RoutineRow) -> None:
        fired.append(row.id)
        started.set()
        await release.wait()

    try:
        for _ in range(2):
            await _run_one_tick(
                now=NOW,
                sm=db_session_factory,
                fire=fire,
                max_concurrent_fires=1,
                dispatcher=dispatcher,
            )
        await asyncio.wait_for(started.wait(), timeout=10)
        assert len(fired) == 1
        assert len(dispatcher.in_flight_ids) == 20
        assert dispatcher.available == 0
        unclaimed = next(row for row in rows if row.id not in dispatcher.in_flight_ids)
        async with db_session_factory() as session:
            row = await get_routine(session, unclaimed.id, tenant_id=unclaimed.tenant_id)
        assert row is not None and row.last_fired_at is None
    finally:
        release.set()
        await dispatcher.close()


@pytest.mark.usefixtures("fire_error_write_budget")
@pytest.mark.parametrize("stalls_in", ["session_assembly", "drain"])
async def test_dispatch_timeout_through_headless_records_ceiling(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    turn_io_used: TurnIOSpy,
    monkeypatch: pytest.MonkeyPatch,
    stalls_in: str,
) -> None:
    """A fire that outlives the dispatch timeout is recorded as a ceiling breach,
    whichever leg of the headless turn it stalls in. Only a stall in the drain
    reaches the turn I/O, so only that case proves which path ran."""
    import httpx
    from anthropic import AsyncAnthropic
    from daimon.core.headless_runner import run_turn
    from daimon.core.stores.turn_outcomes import list_for_tenant
    from daimon.core.turn.outcomes import drain_outcomes
    from daimon.core.turn.termination import TerminationReason

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    routine = await seed(db_session, due=NOW - timedelta(minutes=1), tenant=tenant)
    started = asyncio.Event()
    timers = []
    requested = []

    async def controlled_wait_for(awaitable, timeout):
        requested.append(timeout)
        async with asyncio.timeout(None) as timer:
            timers.append(timer)
            return await awaitable

    monkeypatch.setattr(
        fire_run,
        "asyncio",
        SimpleNamespace(**(vars(asyncio) | {"wait_for": controlled_wait_for})),
    )
    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents/([^/]+)",
        lambda r, m: httpx.Response(200, json=ma_agent(id=m.group(1)).model_dump(mode="json")),
    )
    router.add(
        "GET",
        r"/v1/environments/([^/]+)",
        lambda r, m: httpx.Response(
            200,
            json=ma_environment(id=m.group(1), name="env", created_at=NOW.isoformat()).model_dump(
                mode="json"
            ),
        ),
    )
    router.add(
        "POST",
        r"/v1/sessions$",
        lambda r, m: httpx.Response(200, json=ma_session(id="ses_stalled").model_dump(mode="json")),
    )
    router.add(
        "POST", r"/v1/sessions/[^/]+/events", lambda r, m: httpx.Response(200, json={"data": None})
    )

    async def stall(request: httpx.Request) -> httpx.Response:
        stalled_leg = (
            request.url.path.endswith("/events/stream")
            if stalls_in == "drain"
            else request.url.path.startswith("/v1/agents/")
        )
        if stalled_leg:
            started.set()
            timers[-1].reschedule(asyncio.get_running_loop().time() - 1)
            await asyncio.Event().wait()
            raise AssertionError("unreachable")
        return router.dispatch(request)

    async with AsyncAnthropic(
        api_key="test", http_client=httpx.AsyncClient(transport=httpx.MockTransport(stall))
    ) as client:

        async def fire(row: RoutineRow) -> None:
            await run_turn(
                anthropic=client,
                agent_id=row.agent_id,
                environment_id="env",
                trigger_message=row.trigger_message,
                tenant_id=row.tenant_id,
                account_id=account.id,
                session_factory=db_session_factory,
                tool_safety=OPEN_TOOL_SAFETY,
            )

        dispatcher = await _run_one_tick(
            now=NOW,
            sm=db_session_factory,
            fire=fire,
            max_concurrent_fires=1,
            dispatch_timeout_s=60,
        )
        try:
            await dispatcher.drain()
        finally:
            await dispatcher.close()
    assert started.is_set()
    assert requested == [60]
    assert len(timers) == 1 and timers[0].expired()
    await drain_outcomes()
    async with db_session_factory() as session:
        rows = await list_for_tenant(session, routine.tenant_id)
        saved = await get_routine(session, routine.id, tenant_id=routine.tenant_id)
    assert len(rows) == 1
    assert rows[0].reason == TerminationReason.CEILING
    assert rows[0].error_class == "TimeoutError"
    assert saved is not None and saved.last_error is not None and "timeout" in saved.last_error
    if stalls_in == "drain":
        turn_io_used.assert_ran()
    else:
        assert turn_io_used.classes == [], "a stall in session assembly never reaches the turn I/O"


async def test_fire_failure_logs_fixed_fields_and_never_the_exception_message(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """`routine.fire_failed` carries the reason and the class name, not the message."""
    routine = await seed(db_session, due=NOW - timedelta(minutes=1), policy="run-once")

    async def fire(row: RoutineRow) -> None:
        raise RuntimeError("secret-detail-from-a-tool")

    with capture_logs() as logs:
        dispatcher = await _run_one_tick(
            now=NOW,
            sm=db_session_factory,
            fire=fire,
            max_concurrent_fires=1,
            wait_for_completion=True,
        )
    await dispatcher.close()
    (failed,) = [e for e in logs if e["event"] == "routine.fire_failed"]
    assert failed["tenant_id"] == str(routine.tenant_id), "tenant is a log field"
    assert failed["routine_id"] == str(routine.id), "routine is a log field"
    assert failed["agent_id"] == routine.agent_id, "agent is a log field"
    assert failed["error_class"] == "RuntimeError", "the class name identifies the failure"
    assert "secret-detail" not in repr(failed), "the exception message must not be logged"
    (finished,) = [e for e in logs if e["event"] == "routine.finished"]
    assert finished["outcome"] == "failed", "the run history records the failure"


async def test_benign_fire_skip_logs_fire_skipped_at_info(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A fire that did not run on purpose is `routine.fire_skipped`, never `fire_failed`; one
    an update cut short after its agent had it is a failure."""
    routine = await seed(db_session, due=NOW)
    interrupted = TerminationReason.INTERRUPTED
    with capture_logs() as logs:
        await _record_fire_error(db_session_factory, routine, "scheduler_shutdown", None)
        await _record_fire_error(db_session_factory, routine, "scheduler_shutdown", interrupted)
    assert [
        (e["event"], e["log_level"], e["reason"])
        for e in logs
        if e["event"].startswith("routine.fire")
    ] == [
        ("routine.fire_skipped", "info", "scheduler_shutdown"),
        ("routine.fire_failed", "warning", "interrupted"),
    ]
