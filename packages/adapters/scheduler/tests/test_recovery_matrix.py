"""A scheduler routine fire interrupted at each recovery point, then restarted.

The real `run_one_tick` claims the slot and the real `_build_fire` runs the
fire against a provider that outlives the process (`daimon.testing.recovery`).
`kill` is SIGKILL (the process's database handle dies with it); `cancel` is the
scheduler's graceful shutdown (`RoutineDispatcher.close`). After the
interruption a fresh process ticks again: the same slot first, then the next.
"""

from __future__ import annotations

import asyncio
import os
import unittest.mock
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal

import pytest
from daimon.adapters.scheduler.main import (
    _build_fire,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core import routine_delivery, scheduler
from daimon.core.config import Settings
from daimon.core.fire import failure
from daimon.core.fire import run as fire_run
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.ops_events import drain_ops_events
from daimon.core.routine_delivery import DeliveryOutcome, poll_deliveries_once
from daimon.core.scheduler import OwnerNotifier, RoutineDispatcher, RoutineFireStore, run_one_tick
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import routines as routine_store
from daimon.core.stores import tenant_ledger
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.routines import (
    claim_due_fireable,
    claim_routine_deliveries,
    create_routine,
    get_routine,
    mark_due,
    pause_routine,
    release_claimed_slot,
    update_routine,
    update_routine_agent_id,
)
from daimon.core.turn.outcomes import current_outcome, drain_outcomes
from daimon.core.turn.persistence import TurnPersistence
from daimon.core.turn.termination import TerminationReason
from daimon.testing.coordination import wait_parked
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.recovery import (
    KillableSessionmaker,
    ProviderWorld,
    ledger,
    record,
)
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.util import await_only
from structlog.testing import capture_logs

from .test_step_boundary import (
    _main_source,  # pyright: ignore[reportPrivateUsage]
    tick_step_names,
)

Mode = Literal["kill", "cancel"]
MODES: tuple[Mode, ...] = ("kill", "cancel")
NOW = datetime(2026, 10, 26, 12, 0, 0, tzinfo=UTC)
TICK = dict(max_age=timedelta(minutes=15), max_concurrent_fires=4, dispatch_timeout_s=60.0)

# Routine fires collect generated files; skip the real 6 s settle wait.
pytestmark = pytest.mark.usefixtures("instant_routine_file_settle")


def make_settings(monkeypatch: pytest.MonkeyPatch) -> Settings:
    for name in list(os.environ):
        if name.startswith("DAIMON_"):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    return Settings(_env_file=None)  # pyright: ignore[reportCallIssue]


@dataclass
class Fleet:
    """Own scheduler processes and clients across the recovery scenario."""

    world: ProviderWorld
    engine: AsyncEngine
    settings: Settings
    tenant_id: Any
    routine: RoutineRow
    sessionmaker: KillableSessionmaker | None = None
    dispatcher: RoutineDispatcher | None = None
    instant: datetime = NOW
    tasks: dict[Any, asyncio.Task[None]] = field(default_factory=dict)
    clients: AsyncExitStack = field(default_factory=AsyncExitStack)

    samples: list[datetime] = field(default_factory=list)

    def clock(self) -> datetime:
        self.samples.append(self.instant)
        return self.instant

    async def tick(
        self, at: datetime, *, notify_owner: OwnerNotifier | None = None
    ) -> RoutineDispatcher:
        assert not self.tasks, "join the previous tick first"
        self.instant = at
        if self.sessionmaker is None:
            self.sessionmaker = KillableSessionmaker(self.engine, expire_on_commit=False)
        if self.dispatcher is None:
            self.dispatcher = RoutineDispatcher(
                TICK["max_concurrent_fires"],
                clock=self.clock,
            )
        client = await self.clients.enter_async_context(self.world.client())
        fire = await _build_fire(
            client=client,
            sm=self.sessionmaker,
            settings=self.settings,
            deployment_default=DeploymentDefault(),
            resolver_cache=new_resolver_cache(),
        )
        self.dispatcher = await run_one_tick(
            now=at,
            sm=self.sessionmaker,
            fire=fire,
            dispatcher=self.dispatcher,
            notify_owner=notify_owner,
            **TICK,
        )
        self.tasks = dict(self.dispatcher._tasks)
        return self.dispatcher

    async def parked(self, reached: asyncio.Event, boundary: str) -> None:
        task = self.tasks.get(self.routine.id)
        if task is None:
            row = await self.row()
            raise AssertionError(f"{boundary}: no fire dispatched: {routine_state(row)}")
        try:
            await wait_parked(reached, task, boundary)
        except AssertionError as error:
            row = await self.row()
            raise AssertionError(f"{error}: {routine_state(row)}") from error

    async def finish(self, *, interrupted: bool) -> None:
        tasks = list(self.tasks.values())
        self.tasks.clear()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await drain_outcomes()
        await drain_ops_events()
        for task in tasks:
            if task.cancelled():
                assert interrupted, "a fire was cancelled during a normal drain"
            else:
                task.result()
        if self.dispatcher is not None:
            assert not self.dispatcher.in_flight_ids

    async def interrupt(self, mode: Mode) -> None:
        assert self.dispatcher is not None and self.sessionmaker is not None
        if mode == "kill":
            self.sessionmaker.dead = True
        await self.dispatcher.close()
        await self.finish(interrupted=True)

    def restart(self) -> None:
        assert not self.tasks
        assert self.dispatcher is None or not self.dispatcher.in_flight_ids
        self.sessionmaker = None
        self.dispatcher = None

    async def drain(self) -> None:
        if self.dispatcher is not None:
            await self.dispatcher.drain()
        await self.finish(interrupted=False)

    async def close(self) -> None:
        try:
            if self.dispatcher is not None:
                await self.dispatcher.close()
            await self.finish(interrupted=True)
        finally:
            try:
                await scheduler.drain_owner_notices(timeout_s=0)
            finally:
                await self.clients.aclose()

    async def row(self) -> RoutineRow:
        sm = KillableSessionmaker(self.engine, expire_on_commit=False)
        async with sm() as session:
            row = await get_routine(session, self.routine.id, tenant_id=self.tenant_id)
        assert row is not None
        return row


@pytest.fixture
async def fleet(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
):
    tenant = await make_tenant(db_session)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("10.00"),
        reason="trial_credit",
        idempotency_key=f"trial:{tenant.id}",
    )
    routine = await create_routine(
        db_session,
        created_by_user_id="U_OWNER",
        agent_id="ag_recovery",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="weekly digest",
        next_fire_at=NOW - timedelta(minutes=1),
        tenant_id=tenant.id,
        destination_kind="channel",
        destination_id="111222333",
    )
    await db_session.commit()
    world = ProviderWorld(
        agent=ma_agent(id="ag_recovery", name="daimon", tenant_id=tenant.id),
        environment=ma_environment(id="env_recovery", name="default", tenant_id=tenant.id),
        tenant_id=tenant.id,
    )
    settings = make_settings(monkeypatch)

    async def resolved(*_args: object, **_kwargs: object) -> str:
        return "ag_recovery"

    async def resolved_env(*_args: object, **_kwargs: object) -> str:
        return "env_recovery"

    # Through the test's own `monkeypatch`, so that a test that sets the same name again
    # undoes its change first and this one last. A separate `patch` context would restore
    # the real function at this fixture's teardown, and the test's `monkeypatch` would then
    # put this stand-in back for every later test in the process.
    monkeypatch.setattr("daimon.adapters.scheduler.main.resolve_agent", resolved)
    monkeypatch.setattr("daimon.adapters.scheduler.main.resolve_environment", resolved_env)
    service = Fleet(
        world=world,
        engine=db_committing_engine,
        settings=settings,
        tenant_id=tenant.id,
        routine=routine,
    )
    try:
        yield service
    finally:
        await service.close()


def routine_state(row: RoutineRow) -> dict[str, object]:
    return {
        "last_error": row.last_error,
        "has_result": row.last_result_tail is not None,
        "delivery_status": row.delivery_status,
        "delivery_note": row.delivery_note,
        "next_fire_at": row.next_fire_at.isoformat() if row.next_fire_at else None,
    }


@dataclass
class FailureWrite:
    deadlines: list[float] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    checkout_started: asyncio.Event = field(default_factory=asyncio.Event)
    updating: asyncio.Event = field(default_factory=asyncio.Event)
    failed: asyncio.Event = field(default_factory=asyncio.Event)
    owner: asyncio.Task[Any] | None = None
    timer: asyncio.Timeout | None = None
    pid: int | None = None
    acquired: bool = False
    committed: bool = False
    rolled_back: bool = False
    notices: int = 0
    session: AsyncSession | None = None
    returned: bool = False

    def expire(self) -> None:
        assert self.timer is not None
        assert not self.timer.expired()
        self.timer.reschedule(asyncio.get_running_loop().time() - 1)


@asynccontextmanager
async def real_deadline(delay):
    async with asyncio.timeout(delay) as timer:
        yield timer


@asynccontextmanager
async def held_deadline(delay):
    async with asyncio.timeout(delay) as timer:
        timer.reschedule(None)
        yield timer


@dataclass
class GrantExit:
    delays: list[float] = field(default_factory=list)
    timers: list[asyncio.Timeout] = field(default_factory=list)
    deletes: list[int] = field(default_factory=list)
    sessions: list[AsyncSession] = field(default_factory=list)
    room_calls: list[object] = field(default_factory=list)
    commits: int = 0
    rollbacks: int = 0


@contextmanager
def grant_exit(fire_task, fault, write=None):
    """Fault one executed DELETE. Later transactions use the real database."""
    grant = GrantExit()
    execute = AsyncSession.execute
    queue = routine_delivery.queue_failure_notice

    def deadline(delay):
        timer = asyncio.timeout(delay)
        grant.delays.append(delay)
        grant.timers.append(timer)
        return timer

    def committed(session):
        grant.commits += 1

    def rolled_back(session):
        grant.rollbacks += 1

    async def executing(session, statement, *args, **kwargs):
        table = getattr(statement, "table", None)
        task = asyncio.current_task()
        target = (
            (task is fire_task or (task is not None and task.get_name() == "routine.settlement"))
            and getattr(statement, "is_delete", False)
            and getattr(table, "name", None) == "lead_intake_executions"
        )
        if not target:
            return await execute(session, statement, *args, **kwargs)
        event.listen(session.sync_session, "after_commit", committed, once=True)
        event.listen(session.sync_session, "after_rollback", rolled_back, once=True)
        result = await execute(session, statement, *args, **kwargs)
        grant.sessions.append(session)
        grant.deletes.append(result.rowcount)
        if len(grant.deletes) != 1:
            return result
        if fault == "error":
            raise RuntimeError("controlled grant revocation failure")
        if fault == "expire":
            timer = write.timer if write is not None else None
            if timer is None and grant.timers:
                timer = grant.timers[-1]
            if timer is None:
                raise RuntimeError("grant DELETE has no deadline")
            timer.reschedule(asyncio.get_running_loop().time() - 1)
            await asyncio.Event().wait()
            raise AssertionError("grant deadline failed to cancel its owner")
        if fault == "cancel":
            fire_task.cancel("second shutdown during grant revocation")
            await asyncio.Event().wait()
            raise AssertionError("second cancellation did not reach grant revocation")
        return result

    async def queue_notice(*args, **kwargs):
        grant.room_calls.append(args[1])
        return await queue(*args, **kwargs)

    module = SimpleNamespace(**(vars(asyncio) | {"timeout": deadline}))
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(fire_run, "asyncio", module)
        patch.setattr(AsyncSession, "execute", executing)
        patch.setattr(routine_delivery, "queue_failure_notice", queue_notice)
        yield grant


async def live_execution(fleet):
    async with fleet.engine.connect() as connection:
        result = await connection.execute(
            text(
                "SELECT id, routine_revision FROM lead_intake_executions "
                "WHERE tenant_id=:tenant AND routine_id=:routine"
            ),
            keys(fleet),
        )
        return tuple(result.one())


async def assert_retired(fleet, execution):
    from daimon.core.stores.lead_intake import execution_is_active, fire_revision

    identity, revision = execution
    assert revision is not None
    sm = sessions(fleet)
    async with sm() as session:
        active = await execution_is_active(session, fleet.tenant_id, fleet.routine.id, identity)
        saved = await fire_revision(session, fleet.tenant_id, fleet.routine.id, identity)
    assert active is False
    assert saved is None


async def grant_count(fleet):
    async with fleet.engine.connect() as connection:
        return await connection.scalar(
            text(
                "SELECT count(*) FROM lead_intake_executions "
                "WHERE tenant_id=:tenant AND routine_id=:routine"
            ),
            keys(fleet),
        )


@asynccontextmanager
async def failure_write(fleet: Fleet, timer_factory=held_deadline, *, fault="none"):
    """Observe the write with a deadline the test can expire at a known boundary."""
    write = FailureWrite()
    original_fail = RoutineFireStore.fail
    original_tell = RoutineFireStore.tell_owner

    @asynccontextmanager
    async def deadline(delay, *, absolute=None):
        write.deadlines.append(delay if absolute is None else absolute)
        write.owner = asyncio.current_task()
        try:
            async with timer_factory(delay) as timer:
                write.timer = timer
                yield timer
            if fault == "answer_lost":
                assert write.committed
                raise RuntimeError("failure commit answer lost")
        except Exception as error:
            write.errors.append(type(error).__name__)
            write.failed.set()
            raise
        finally:
            write.owner = None

    def began(session, transaction, connection):
        write.acquired = True
        write.pid = connection.connection.driver_connection.get_server_pid()

    def committed(session):
        write.committed = True

    def rolled_back(session):
        write.rolled_back = True

    async def fail(store, session, *, error, reason):
        write.session = session
        event.listen(session.sync_session, "after_begin", began, once=True)
        event.listen(session.sync_session, "after_commit", committed, once=True)
        event.listen(session.sync_session, "after_rollback", rolled_back, once=True)
        told = await original_fail(store, session, error=error, reason=reason)
        write.returned = True
        if fault == "rollback":
            raise RuntimeError("failure write rolled back")
        return told

    def tell(store, reason, *, channel_told):
        write.notices += 1
        original_tell(store, reason, channel_told=channel_told)

    def executing(connection, cursor, statement, parameters, context, many):
        if asyncio.current_task() is not write.owner:
            return
        sql = " ".join(statement.lower().split())
        if sql.startswith("update routines set") and "last_error" in sql:
            write.updating.set()

    engine = fleet.engine.sync_engine
    with pytest.MonkeyPatch.context() as patch:

        def deadline_at(end):
            remaining = end - asyncio.get_running_loop().time()
            return deadline(remaining, absolute=end)

        module = SimpleNamespace(
            **(vars(asyncio) | {"timeout": deadline, "timeout_at": deadline_at})
        )
        patch.setattr(failure, "asyncio", module)
        patch.setattr(RoutineFireStore, "fail", fail)
        patch.setattr(RoutineFireStore, "tell_owner", tell)
        event.listen(engine, "before_cursor_execute", executing)
        try:
            yield write
        finally:
            event.remove(engine, "before_cursor_execute", executing)


@dataclass
class Settlement:
    deadlines: list[float] = field(default_factory=list)
    cleanup_delays: list[float] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    matches: list[int] = field(default_factory=list)
    completions: list[int] = field(default_factory=list)
    order: list[str] = field(default_factory=list)
    transactions: list[Any] = field(default_factory=list)
    sessions: list[AsyncSession] = field(default_factory=list)
    skip_claims: list[RoutineRow | None] = field(default_factory=list)
    skip_instants: list[datetime] = field(default_factory=list)
    notice_tasks: list[asyncio.Task[Any]] = field(default_factory=list)
    checkout_started: asyncio.Event = field(default_factory=asyncio.Event)
    checkout_release: asyncio.Event = field(default_factory=asyncio.Event)
    cancelled: bool = False
    entered: asyncio.Event = field(default_factory=asyncio.Event)
    proceed: asyncio.Event = field(default_factory=asyncio.Event)
    stalled: asyncio.Event = field(default_factory=asyncio.Event)
    release: asyncio.Event = field(default_factory=asyncio.Event)
    timer: asyncio.Timeout | None = None
    owner: asyncio.Task[Any] | None = None
    committed: bool = False
    rolled_back: bool = False
    confirmed: bool = False
    skip_calls: int = 0

    def expire(self) -> None:
        assert self.timer is not None
        assert not self.timer.expired()
        self.timer.reschedule(asyncio.get_running_loop().time() - 1)


@asynccontextmanager
async def settlement(fleet: Fleet, write: FailureWrite, *, fault="none"):
    observed = Settlement()
    original_skip = scheduler.skip_slots_during_fire

    @asynccontextmanager
    async def deadline(delay):
        if observed.entered.is_set():
            observed.cleanup_delays.append(delay)
            async with held_deadline(delay) as cleanup:
                yield cleanup
            return
        observed.deadlines.append(delay)
        observed.owner = asyncio.current_task()
        try:
            async with held_deadline(delay) as timer:
                observed.timer = timer
                observed.entered.set()
                await observed.proceed.wait()
                yield timer
            if fault == "answer_lost":
                assert observed.committed
                raise RuntimeError("settlement commit answer lost")
            observed.confirmed = True
        except asyncio.CancelledError:
            observed.cancelled = True
            raise
        except Exception as error:
            observed.errors.append(type(error).__name__)
            raise
        finally:
            observed.owner = None

    def committed(session):
        observed.committed = True

    def rolled_back(session):
        observed.rolled_back = True

    async def skip(session, **kwargs):
        observed.sessions.append(session)
        observed.skip_claims.append(kwargs.get("expected_claim"))
        observed.skip_instants.append(kwargs["finished_at"])
        observed.skip_calls += 1
        event.listen(session.sync_session, "after_commit", committed, once=True)
        event.listen(session.sync_session, "after_rollback", rolled_back, once=True)
        await original_skip(session, **kwargs)
        if fault == "rollback":
            raise RuntimeError("controlled settlement rollback after schedule advancement")
        if fault == "stall":
            observed.stalled.set()
            await observed.release.wait()

    def executed(connection, cursor, statement, parameters, context, many):
        if asyncio.current_task() is not observed.owner:
            return
        sql = " ".join(statement.lower().split())
        if "routines" not in sql:
            return
        assignments = sql.partition(" where ")[0]
        if sql.startswith("update routines set") and "last_error" in assignments:
            observed.matches.append(cursor.rowcount)
            observed.order.append("repair")
        elif sql.startswith("update routines set") and "last_finished_at" in assignments:
            assert "last_finished_claim_at" in assignments
            observed.completions.append(cursor.rowcount)
            observed.order.append("complete")
        elif sql.startswith("select") and "from routines" in sql:
            observed.order.append("lock" if "for update" in sql else "read")
        elif sql.startswith("update routines set") and "last_skipped_from" in sql:
            observed.order.append("skip")
        else:
            observed.order.append("other")
        observed.transactions.append(connection.get_transaction())

    engine = fleet.engine.sync_engine
    with pytest.MonkeyPatch.context() as patch:

        def create_task(coro, **kwargs):
            task = asyncio.create_task(coro, **kwargs)
            if kwargs.get("name") == "routine.owner_notice":
                observed.notice_tasks.append(task)
            return task

        module = SimpleNamespace(
            **(vars(asyncio) | {"timeout": deadline, "create_task": create_task})
        )
        patch.setattr(scheduler, "asyncio", module)
        patch.setattr(scheduler, "skip_slots_during_fire", skip)
        event.listen(engine, "after_cursor_execute", executed)
        try:
            yield observed
        finally:
            observed.proceed.set()
            observed.release.set()
            observed.checkout_release.set()
            event.remove(engine, "after_cursor_execute", executed)


async def until_blocked(engine, holder, writer, shutdown, write):
    statement = text("SELECT :holder = ANY(pg_blocking_pids(:writer))")
    async with engine.connect() as observer:
        while not shutdown.done() and not write.failed.is_set():
            if await observer.scalar(statement, {"holder": holder, "writer": writer}):
                return
    if shutdown.done():
        shutdown.result()
    raise AssertionError(f"writer {writer} never waited for holder {holder}")


@contextmanager
def checkout_gate(fleet, owner, reached, release):
    pool = fleet.engine.sync_engine.pool
    connect = pool.connect

    async def hold():
        reached.set()
        await release.wait()

    def checkout():
        if asyncio.current_task() is owner():
            await_only(hold())
            raise AssertionError("controlled checkout resumed without cancellation")
        return connect()

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(pool, "connect", checkout)
        try:
            yield
        finally:
            release.set()


async def wait_first(signal, shutdown, observed, name):
    reached = asyncio.create_task(signal.wait())
    passed = asyncio.create_task(observed.entered.wait())
    try:
        await asyncio.wait((reached, passed, shutdown), return_when=asyncio.FIRST_COMPLETED)
        if shutdown.done():
            shutdown.result()
        assert signal.is_set(), f"{name}: first writer passed the expected boundary"
    finally:
        reached.cancel()
        passed.cancel()
        await asyncio.gather(reached, passed, return_exceptions=True)


async def hold_row(stack, fleet):
    blocker = await stack.enter_async_context(fleet.engine.connect())
    transaction = await blocker.begin()
    holder = await blocker.scalar(text("SELECT pg_backend_pid()"))
    locked = await blocker.scalar(
        text("SELECT id FROM routines WHERE tenant_id=:tenant AND id=:routine FOR UPDATE"),
        keys(fleet),
    )
    assert locked == fleet.routine.id
    return transaction, holder


async def join_notices(observed):
    if observed.notice_tasks:
        await asyncio.gather(*observed.notice_tasks)


def events(logs, name):
    return [entry for entry in logs if entry["event"] == name]


async def assert_reporting(fleet, logs, *, first_failed=True):
    async with fleet.engine.connect() as connection:
        result = await connection.execute(
            text(
                "SELECT count(*), coalesce(sum(count), 0) FROM ops_events "
                "WHERE tenant_id=:tenant AND routine_id=:routine "
                "AND code='routine.fire_failed' AND reason='interrupted'"
            ),
            keys(fleet),
        )
        assert tuple(result.one()) == (1, 1)

    warnings = [
        entry
        for entry in events(logs, "routine.fire_failed")
        if entry.get("routine_id") == str(fleet.routine.id) and entry.get("reason") == "interrupted"
    ]
    assert len(warnings) == 1
    assert warnings[0]["log_level"] == "warning"
    failures = [
        entry
        for entry in events(logs, "record_result(error) failed")
        if entry.get("routine_id") == str(fleet.routine.id)
    ]
    assert len(failures) == int(first_failed)
    finished = [
        entry
        for entry in events(logs, "routine.finished")
        if entry.get("routine_id") == str(fleet.routine.id)
    ]
    assert len(finished) == 1
    assert finished[0]["outcome"] == "failed"
    assert finished[0]["skip_reason"] is None


async def wait_for_failure(write: FailureWrite, shutdown: asyncio.Task[None]) -> None:
    waiter = asyncio.create_task(write.failed.wait())
    try:
        await asyncio.wait((waiter, shutdown), return_when=asyncio.FIRST_COMPLETED)
        if shutdown.done():
            shutdown.result()
        assert write.failed.is_set(), write
    finally:
        waiter.cancel()
        await asyncio.gather(waiter, return_exceptions=True)


async def finish_observer(task: asyncio.Task[None]) -> None:
    if not task.done():
        task.cancel()
    await asyncio.gather(task, return_exceptions=True)


SLOT = NOW - timedelta(minutes=1)
NEXT = NOW + timedelta(minutes=1)
LATER = NOW + timedelta(minutes=2)
SHORT = NOW + timedelta(seconds=5)
ELAPSED = NOW + timedelta(seconds=90)
PRIOR = NOW - timedelta(minutes=3)
PRIOR_FINISH = NOW - timedelta(minutes=2)
INTERRUPTED = TerminationReason.INTERRUPTED
SKIP_FIELDS = {"next_fire_at", "last_skipped_from", "last_skipped_until", "last_skip_reason"}
DELIVERY_FIELDS = (
    "delivery_status",
    "delivery_payload",
    "delivery_note",
    "delivery_hold",
    "delivery_lease_owner",
    "delivery_lease_expires_at",
    "delivered_at",
)


def keys(fleet):
    return {"tenant": fleet.tenant_id, "routine": fleet.routine.id}


def sessions(fleet):
    return async_sessionmaker(fleet.engine, expire_on_commit=False)


async def extra(fleet):
    async with fleet.engine.connect() as connection:
        result = await connection.execute(
            text(
                "SELECT delivery_status, delivery_payload, delivery_note, delivery_hold, "
                "delivery_lease_owner, delivery_lease_expires_at, delivered_at, "
                "last_problem, last_problem_claim_at, owner_notice "
                "FROM routines WHERE tenant_id=:tenant AND id=:routine"
            ),
            keys(fleet),
        )
        return dict(result.mappings().one())


async def fixed_update(session, fleet, statement, **values):
    result = await session.execute(text(statement), keys(fleet) | values)
    assert result.rowcount == 1


async def seed_pending(fleet, previous_error):
    async with sessions(fleet)() as session, session.begin():
        await fixed_update(
            session,
            fleet,
            """
            UPDATE routines
            SET last_fired_at=:prior, last_fired_slot=:prior,
                last_finished_at=:finish, last_finished_claim_at=:prior,
                last_result_tail='previous result', last_error=:error,
                delivery_status='pending', delivery_payload='previous result',
                delivery_note='previous delivery',
                delivery_hold=CAST('{"held": false}' AS jsonb),
                delivery_lease_owner=NULL, delivery_lease_expires_at=NULL,
                delivered_at=NULL, last_problem='previous problem',
                last_problem_claim_at=:prior,
                owner_notice=CAST('{"owner": "U_OWNER", "kind": "failure"}' AS jsonb)
            WHERE tenant_id=:tenant AND id=:routine
            """,
            prior=PRIOR,
            finish=PRIOR_FINISH,
            error=previous_error,
        )
    prior = await fleet.row()
    assert prior.last_finished_at == PRIOR_FINISH < NOW
    assert prior.last_finished_claim_at == prior.last_fired_at == PRIOR
    assert prior.last_result_tail == "previous result"
    assert prior.delivery_note == "previous delivery"
    assert prior.delivery_hold == {"held": False}
    assert prior.next_fire_at == SLOT


async def seed_dm(fleet):
    async with sessions(fleet)() as session, session.begin():
        await fixed_update(
            session,
            fleet,
            """
            UPDATE routines
            SET created_by_user_id='100000000000000001',
                destination_kind='dm', destination_id='100000000000000001'
            WHERE tenant_id=:tenant AND id=:routine
            """,
        )
    fleet.routine = await fleet.row()
    assert fleet.routine.destination_id == fleet.routine.created_by_user_id


ISOLATED = {
    "owner": "UPDATE routines SET created_by_user_id='U_OTHER' "
    "WHERE tenant_id=:tenant AND id=:routine",
    "agent": "UPDATE routines SET agent_name='other_agent' WHERE tenant_id=:tenant AND id=:routine",
    "destination": "UPDATE routines SET destination_id='444555666' "
    "WHERE tenant_id=:tenant AND id=:routine",
    "kind": "UPDATE routines SET destination_kind='thread' WHERE tenant_id=:tenant AND id=:routine",
    "disabled": "UPDATE routines SET enabled=false WHERE tenant_id=:tenant AND id=:routine",
    "claim_time": "UPDATE routines SET last_fired_at=:value "
    "WHERE tenant_id=:tenant AND id=:routine",
    "claim_slot": "UPDATE routines SET last_fired_slot=:value "
    "WHERE tenant_id=:tenant AND id=:routine",
    "finished_at": "UPDATE routines SET last_finished_at=:value "
    "WHERE tenant_id=:tenant AND id=:routine",
    "finished_claim": "UPDATE routines SET last_finished_claim_at=:value "
    "WHERE tenant_id=:tenant AND id=:routine",
    "both_finished": "UPDATE routines SET last_finished_at=:value, "
    "last_finished_claim_at=last_fired_at, last_error='winner', "
    "last_result_tail='winner result' "
    "WHERE tenant_id=:tenant AND id=:routine",
}


async def compete(fleet, change, row):
    async with sessions(fleet)() as session, session.begin():
        expected = dict(tenant_id=row.tenant_id, expected_updated_at=row.updated_at)
        if change == "edit":
            changed = await update_routine(session, row.id, name="revised digest", **expected)
            assert changed is not None and changed.updated_at != row.updated_at
            assert changed.last_error == row.last_error
        elif change == "erase":
            changed = await update_routine(
                session, row.id, clear_destination=True, edited_by="U_OWNER", **expected
            )
            assert changed is not None and changed.updated_at != row.updated_at
            assert changed.last_error is None
            assert changed.destination_kind is None
            assert changed.last_finished_at == row.last_finished_at
            assert changed.last_finished_claim_at == row.last_finished_claim_at
        elif change == "pause":
            changed = await pause_routine(session, row.id, **expected)
            assert changed is not None and not changed.enabled
            assert changed.next_fire_at is None
        elif change in ("new_claim", "new_return"):
            claimed = await claim_due_fireable(session, now=NEXT, limit=1)
            assert len(claimed) == 1
            assert claimed[0].id == row.id
            assert claimed[0].last_fired_at == NEXT
            assert claimed[0].last_fired_slot == NEXT
            assert claimed[0].last_finished_at is None
            if change == "new_return":
                assert await routine_store.release_unstarted_slot(session, claimed[0])
            assert claimed[0].last_finished_claim_at is None
        elif change == "returned":
            assert await release_claimed_slot(session, row)
        elif change == "heal":
            assert await update_routine_agent_id(
                session, row.id, "ag_healed", expected_updated_at=row.updated_at
            )
        elif change in ("mark", "future_mark"):
            instant = SHORT if change == "mark" else NOW + timedelta(seconds=30)
            changed = await mark_due(session, row.id, tenant_id=row.tenant_id, now=instant)
            assert changed is not None
            assert changed.next_fire_at == instant
            assert changed.updated_at == row.updated_at
        elif change in ISOLATED:
            values = {}
            if change in ("claim_time", "finished_at", "both_finished"):
                values["value"] = NOW + timedelta(seconds=2)
            elif change == "claim_slot":
                values["value"] = SLOT - timedelta(minutes=1)
            elif change == "finished_claim":
                values["value"] = NOW
            await fixed_update(session, fleet, ISOLATED[change], **values)
        else:
            raise AssertionError(change)
    return await fleet.row(), await extra(fleet)


def failed_recompute(*args, **kwargs):
    raise ValueError("controlled recompute failure")


@contextmanager
def missing_captured_slot():
    original = scheduler.claim_due_fireable

    async def claim(*args, **kwargs):
        rows = await original(*args, **kwargs)
        return [row.model_copy(update={"last_fired_slot": None}) for row in rows]

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(scheduler, "claim_due_fireable", claim)
        yield


async def make_identity_peer(fleet, foreign=False):
    row = fleet.routine
    async with sessions(fleet)() as session, session.begin():
        tenant_id = (await make_tenant(session)).id if foreign else row.tenant_id
        peer = await create_routine(
            session,
            tenant_id=tenant_id,
            created_by_user_id=row.created_by_user_id,
            agent_id=row.agent_id,
            agent_name=row.agent_name,
            cron_expr=row.cron_expr,
            timezone_=row.timezone,
            trigger_message=row.trigger_message,
            next_fire_at=NOW + timedelta(days=1),
            destination_kind=row.destination_kind,
            destination_id=row.destination_id,
        )
    return peer.id, peer.tenant_id


async def align_identity_peer(fleet, peer_id, peer_tenant, claimed):
    async with sessions(fleet)() as session, session.begin():
        result = await session.execute(
            text(
                "UPDATE routines SET updated_at=:revision, last_fired_at=:fired, "
                "last_fired_slot=:slot, next_fire_at=:next, "
                "last_finished_at=NULL, last_finished_claim_at=NULL "
                "WHERE tenant_id=:tenant AND id=:peer"
            ),
            dict(
                revision=claimed.updated_at,
                fired=NOW,
                slot=SLOT,
                next=NEXT,
                tenant=peer_tenant,
                peer=peer_id,
            ),
        )
        assert result.rowcount == 1


async def read_peer(fleet, peer_id, peer_tenant):
    async with sessions(fleet)() as session:
        peer = await get_routine(session, peer_id, tenant_id=peer_tenant)
        assert peer is not None
        return peer


async def shutdown_case(
    fleet,
    *,
    first="rollback",
    second="none",
    change=None,
    instant=SHORT,
    setup=None,
    send="accept_hang",
    peer_id=None,
    peer_tenant=None,
    grant_fault="none",
):
    notices = []
    initiations = []
    offered_rows = []
    first_tells = []
    ready = asyncio.Event()
    release_turn = asyncio.Event()
    checkout_release = asyncio.Event()
    original_tell = scheduler.tell_owner
    original_store_tell = RoutineFireStore.tell_owner

    async def notify(row, reason, channel_told):
        notices.append((row.id, row.last_fired_at, reason, channel_told))

    async def bound_turn(row):
        observation = current_outcome.get()
        assert observation is not None
        observation.session_id = "ses_bound"
        ready.set()
        await release_turn.wait()

    if setup == "dm":
        await seed_dm(fleet)
        fleet.sessionmaker = KillableSessionmaker(fleet.engine, expire_on_commit=False)
        fleet.dispatcher = RoutineDispatcher(4, clock=fleet.clock)
        await run_one_tick(
            now=NOW,
            sm=fleet.sessionmaker,
            fire=bound_turn,
            dispatcher=fleet.dispatcher,
            notify_owner=notify,
            **TICK,
        )
        fleet.tasks = dict(fleet.dispatcher._tasks)
        await fleet.parked(ready, "bound DM turn")
    else:
        fleet.world.send_faults.append(send)
        with pytest.MonkeyPatch.context() as patch:
            if setup == "null":
                patch.setattr(routine_store, "next_slot_at_or_after", failed_recompute)
            if setup == "missing_slot":
                with missing_captured_slot():
                    await fleet.tick(NOW, notify_owner=notify)
            else:
                await fleet.tick(NOW, notify_owner=notify)
        await fleet.parked(fleet.world.reached_send.event, "input request")

    fire_task = fleet.tasks[fleet.routine.id]
    accepted = list(fleet.world.accepted_inputs)
    calls = list(fleet.world.model_calls)
    created = list(fleet.world.created_sessions)
    assert not fire_task.done()
    if setup == "dm":
        assert accepted == calls == created == []
    elif send == "hang":
        assert accepted == calls == []
        assert len(created) == 1
    else:
        assert len(accepted) == len(calls) == len(created) == 1

    claimed = await fleet.row()
    execution = await live_execution(fleet)
    assert claimed.last_fired_at == NOW
    assert claimed.last_fired_slot == SLOT
    assert claimed.last_finished_at is None
    assert claimed.last_finished_claim_at is None
    assert claimed.next_fire_at == (None if setup == "null" else NEXT)
    captured = claimed.model_copy(
        update={
            "next_fire_at": None,
            "last_fired_slot": None if setup == "missing_slot" else SLOT,
        }
    )
    fleet.samples.clear()
    write_fault = first if first in ("rollback", "answer_lost") else "none"
    settle_fault = "stall" if second in ("cancel", "join") else second
    transaction = None
    shutdown = None

    async with (
        failure_write(fleet, fault=write_fault) as write,
        settlement(fleet, write, fault=settle_fault) as observed,
        AsyncExitStack() as stack,
    ):

        def tell(notifier, row, reason, *, channel_told):
            initiations.append(
                (observed.committed, observed.confirmed, row.id, reason, channel_told)
            )
            offered_rows.append(row)
            original_tell(notifier, row, reason, channel_told=channel_told)

        def store_tell(store, reason, *, channel_told):
            first_tells.append((write.committed, write.owner is None, reason, channel_told))
            write.notices += 1
            original_store_tell(store, reason, channel_told=channel_told)

        patch = stack.enter_context(pytest.MonkeyPatch.context())
        patch.setattr(scheduler, "tell_owner", tell)
        patch.setattr(RoutineFireStore, "tell_owner", store_tell)
        logs = stack.enter_context(capture_logs())
        grant = stack.enter_context(grant_exit(fire_task, grant_fault, write))
        if first in ("checkout", "cancel", "grant_checkout"):

            def checkout_owner():
                if first == "grant_checkout" and grant.timers and not observed.entered.is_set():
                    return fire_task
                return write.owner

            stack.enter_context(
                checkout_gate(fleet, checkout_owner, write.checkout_started, checkout_release)
            )
        if second == "checkout":
            stack.enter_context(
                checkout_gate(
                    fleet,
                    lambda: observed.owner if observed.proceed.is_set() else None,
                    observed.checkout_started,
                    observed.checkout_release,
                )
            )
        if first == "lock":
            transaction, holder = await hold_row(stack, fleet)
        try:
            shutdown = asyncio.create_task(fleet.interrupt("cancel"))
            if first in ("checkout", "cancel", "grant_checkout"):
                await wait_first(write.checkout_started, shutdown, observed, "checkout")
                assert not write.acquired
                if first == "cancel":
                    fire_task.cancel()
                elif write.timer is not None:
                    write.expire()
                else:
                    assert first == "grant_checkout"
                    assert len(grant.timers) == 1
                    grant.timers[0].reschedule(asyncio.get_running_loop().time() - 1)
            elif first == "lock":
                await wait_first(write.updating, shutdown, observed, "failure UPDATE")
                assert write.acquired
                assert write.pid is not None and write.pid != holder
                await until_blocked(fleet.engine, holder, write.pid, shutdown, write)
                write.expire()
                await wait_for_failure(write, shutdown)
                assert write.rolled_back
                await transaction.rollback()

            await wait_parked(observed.entered, shutdown, "shutdown settlement")
            assert write.owner is None
            if first in ("grant_fault", "grant_checkout"):
                assert not write.committed or grant.delays == [1]
            else:
                if grant.timers:
                    assert grant.delays == [1]
                    assert write.deadlines == [grant.timers[0].when()]
                else:
                    assert write.deadlines == [1]
                assert write.failed.is_set() == (first not in ("confirmed", "cancel"))
            if first in ("checkout", "lock"):
                assert write.timer is not None and write.timer.expired()
                assert write.errors == ["TimeoutError"]
                assert not write.returned
                assert not write.committed
            if first == "checkout":
                assert not write.acquired
            if first == "lock":
                assert write.acquired and write.rolled_back
            if first in ("rollback", "answer_lost", "confirmed"):
                assert write.acquired
                assert write.updating.is_set() == (setup != "missing_slot" or bool(grant.timers))
                assert write.returned
                assert write.committed == (first != "rollback")
                assert write.rolled_back == (first == "rollback")
                assert write.errors == ([] if first == "confirmed" else ["RuntimeError"])
            if first == "cancel":
                assert not write.acquired
                assert not write.committed
                assert write.errors == []

            original = await fleet.row()
            if write.committed:
                assert original.last_error == (claimed.last_error or "scheduler_shutdown")
                assert original.last_finished_at is not None
                assert original.last_finished_claim_at == NOW
                assert original.last_result_tail is None
            else:
                assert original == claimed

            winner = original
            if peer_id is not None:
                await align_identity_peer(fleet, peer_id, peer_tenant, claimed)
            before_delivery = await extra(fleet)
            if change is not None:
                winner, before_delivery = await compete(fleet, change, original)

            fleet.instant = instant
            observed.proceed.set()
            if second == "checkout":
                await wait_parked(observed.checkout_started, shutdown, "settlement checkout")
                observed.expire()
            elif second in ("stall", "cancel", "join"):
                await wait_parked(observed.stalled, shutdown, "settlement skip")
                if second == "join":
                    fire_task.cancel("second shutdown during settlement")
                    await asyncio.sleep(0)
                    observed.release.set()
                elif second == "cancel":
                    assert observed.owner is not None
                    observed.owner.cancel("cancel settlement writer")
                else:
                    observed.expire()

            await shutdown
            await join_notices(observed)
            row = await fleet.row()
            after_delivery = await extra(fleet)
        finally:
            observed.proceed.set()
            observed.release.set()
            observed.checkout_release.set()
            checkout_release.set()
            release_turn.set()
            try:
                if transaction is not None and transaction.is_active:
                    await transaction.rollback()
            finally:
                if shutdown is not None:
                    await finish_observer(shutdown)
                await join_notices(observed)

    return SimpleNamespace(
        grant=grant,
        execution=execution,
        write=write,
        observed=observed,
        logs=logs,
        fire_task=fire_task,
        notices=notices,
        initiations=initiations,
        first_tells=first_tells,
        offered_rows=offered_rows,
        captured=captured,
        claimed=claimed,
        original=original,
        winner=winner,
        row=row,
        before_delivery=before_delivery,
        after_delivery=after_delivery,
        accepted=accepted,
        calls=calls,
        created=created,
        samples=list(fleet.samples),
        instant=instant,
    )


def assert_bound(c):
    fire_task = c.fire_task
    write = c.write
    observed = c.observed
    assert fire_task.cancelled()
    assert write.notices == 0
    assert observed.deadlines == [1]


def assert_transaction(c, order, *, fenced=True):
    observed = c.observed
    assert observed.order == order
    assert observed.skip_calls == 1
    assert len(observed.sessions) == 1
    assert observed.sessions[0] is not c.write.session
    assert observed.skip_claims == [c.captured if fenced else None]
    assert observed.skip_instants == [c.instant]
    assert c.samples == [c.instant]
    assert observed.transactions
    assert observed.transactions[0] is not None
    assert all(t is observed.transactions[0] for t in observed.transactions)
    assert observed.committed and observed.confirmed
    assert not observed.rolled_back
    assert observed.errors == []
    assert not events(c.logs, "scheduler.interrupted_completion_unconfirmed")
    assert not events(c.logs, "scheduler.completion_skip_failed")


def assert_offer(c, eligible=True):
    initiations = c.initiations
    notices = c.notices
    assert initiations == [(True, True, c.row.id, INTERRUPTED, False)]
    assert c.offered_rows == [c.captured]
    assert notices == ([(c.row.id, NOW, INTERRUPTED, False)] if eligible else [])


def assert_quiet(c):
    initiations = c.initiations
    notices = c.notices
    assert initiations == []
    assert notices == []
    assert c.offered_rows == []


def assert_finish(c):
    row = c.row
    assert row.last_fired_at == NOW
    assert row.last_fired_slot == SLOT
    assert row.last_finished_at == c.instant
    assert row.last_finished_claim_at == NOW
    assert row.last_error == "scheduler_shutdown"
    assert row.last_result_tail is None


def assert_elapsed(row, instant, start=NEXT):
    assert row.next_fire_at == LATER
    assert row.last_skipped_from == start
    assert row.last_skipped_until == instant
    assert row.last_skip_reason == "in_flight"


def assert_preserved(c):
    assert c.after_delivery == c.before_delivery
    assert all(c.after_delivery[k] is None for k in DELIVERY_FIELDS)


def assert_no_extra_work(fleet, c):
    assert fleet.world.accepted_inputs == c.accepted
    assert fleet.world.model_calls == c.calls
    assert fleet.world.created_sessions == c.created


async def assert_not_replayed(fleet, c, next_at):
    assert_no_extra_work(fleet, c)
    accepted = c.accepted
    same, after_row, _ = await restart_and_tick_twice(fleet, next_at=next_at)
    assert same == [value for _, value in accepted]
    assert fleet.world.accepted_inputs[:1] == accepted
    assert fleet.world.model_calls[:1] == c.calls
    assert fleet.world.created_sessions[:1] == c.created
    assert len(fleet.world.accepted_inputs) == 2
    assert len(fleet.world.model_calls) == 2
    assert len(fleet.world.created_sessions) == 2
    assert after_row.last_fired_at == next_at
    assert after_row.last_fired_slot == next_at
    assert after_row.last_finished_claim_at == next_at
    assert after_row.last_error is None
    assert after_row.delivery_status == "pending"


async def assert_repaired(fleet, c, *, elapsed=False):
    assert_bound(c)
    observed = c.observed
    assert observed.matches == [1]
    assert_transaction(c, ["repair", "lock", "skip"] if elapsed else ["repair", "lock"])
    assert_finish(c)
    assert_offer(c)
    assert_preserved(c)
    await assert_reporting(fleet, c.logs)
    if elapsed:
        assert_elapsed(c.row, c.instant)
    else:
        assert c.row.next_fire_at == NEXT
    await assert_not_replayed(fleet, c, LATER if elapsed else NEXT)


def assert_diagnostic(fleet, c):
    diagnostics = events(c.logs, "scheduler.interrupted_completion_unconfirmed")
    assert len(diagnostics) == 1
    diagnostic = diagnostics[0]
    assert diagnostic["log_level"] == "warning"
    assert diagnostic["routine_id"] == str(fleet.routine.id)
    assert diagnostic["tenant_id"] == str(fleet.tenant_id)
    assert diagnostic["last_fired_at"] == NOW.isoformat()
    assert diagnostic["last_fired_slot"] == SLOT.isoformat()
    assert diagnostic["error_class"] == c.observed.errors[0]
    assert "error" not in diagnostic
    assert not events(c.logs, "scheduler.completion_skip_failed")


async def run_to(fleet: Fleet, reached: asyncio.Event, mode: Mode):
    """Interrupt a live fire at the requested boundary and inspect committed state."""
    await fleet.tick(NOW)
    await fleet.parked(reached, "recovery fault")
    await fleet.interrupt(mode)
    return await fleet.row(), await ledger(fleet.engine, fleet.tenant_id)


async def restart_and_tick_twice(fleet: Fleet, *, next_at: datetime = NOW + timedelta(minutes=2)):
    fleet.restart()
    await fleet.tick(NOW + timedelta(seconds=30))
    await fleet.drain()
    same_slot_inputs = [t for _, t in fleet.world.accepted_inputs]
    await fleet.tick(next_at)
    await fleet.drain()
    return same_slot_inputs, await fleet.row(), await ledger(fleet.engine, fleet.tenant_id)


def summarize(
    fleet, dead_row, dead_ledger, same_slot_inputs, after_row, after
) -> dict[str, object]:
    world = fleet.world
    calls = world.model_calls
    return {
        "after_death_routine": routine_state(dead_row),
        "provider_inputs_after_restart_same_slot": same_slot_inputs,
        "provider_inputs_accepted": [
            t.split("</turn_controls>\n")[-1] for _, t in world.accepted_inputs
        ],
        "provider_sessions_created": len(world.created_sessions),
        "provider_model_calls": len(calls),
        "debits": after.debits,
        "billed_model_calls": sum(1 for c in calls if after.usage_events.get(c, 0) >= 1),
        "max_debit_rows_per_call": max(after.usage_events.values(), default=0),
        "leases_held_after_death": dead_ledger.live_leases,
        "operations_after_death": dead_ledger.operations_by_status,
        "after_next_slot_routine": routine_state(after_row),
    }


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("create_fault", ["hang", "accept_hang"])
async def test_r1_before_session_creation(
    fleet: Fleet, mode: Mode, create_fault: Literal["hang", "accept_hang"]
) -> None:
    fleet.world.create_faults.append(create_fault)
    dead_row, dead = await run_to(fleet, fleet.world.reached_create.event, mode)
    same, after_row, after = await restart_and_tick_twice(fleet)
    if mode == "cancel":
        # The shutdown came before the session was bound, so the agent received nothing.
        assert dead_row.last_error is None, "no error left to mute a later failure's notice"
        assert dead_row.next_fire_at == NOW - timedelta(minutes=1), "the slot was given back"
        assert len(same) == 1, "the restarted process fires the claimed slot, once"
        assert len(fleet.world.accepted_inputs) == 2, "that slot and the next, each once"
    else:
        assert same == [], "a killed process gives nothing back: the claimed slot is lost"
        assert len(fleet.world.accepted_inputs) == 1, "only the next slot reached the provider"
    assert after_row.last_error is None and after_row.delivery_status == "pending"
    point = "R1 before session creation" + (
        " (request lost)" if create_fault == "hang" else " (session created, response lost)"
    )
    record(
        "routine",
        point,
        mode,
        **summarize(fleet, dead_row, dead, same, after_row, after),
    )


@pytest.mark.parametrize("mode", MODES)
async def test_r2_input_accepted_but_receipt_never_arrives(fleet, mode):
    if mode == "cancel":
        c = await shutdown_case(fleet, first="confirmed")
        write = c.write
        observed = c.observed
        dead_row = c.row
        accepted = c.accepted
        assert c.fire_task.cancelled()
        assert write.returned
        assert write.notices == 1
        assert c.first_tells == [(True, True, INTERRUPTED, False)]
        assert observed.deadlines == [1]
        assert observed.matches == []
        assert_transaction(c, ["lock"], fenced=False)
        assert c.initiations == [(False, False, dead_row.id, INTERRUPTED, False)]
        assert c.offered_rows == [c.captured]
        assert c.notices == [(dead_row.id, NOW, INTERRUPTED, False)]
        assert dead_row.last_error == "scheduler_shutdown"
        assert dead_row.last_finished_claim_at == dead_row.last_fired_at == NOW
        assert dead_row.last_finished_at is not None
        assert dead_row.last_result_tail is None
        assert_preserved(c)
        assert_no_extra_work(fleet, c)
        await assert_reporting(fleet, c.logs, first_failed=False)
    else:
        fleet.world.send_faults.append("accept_hang")
        await fleet.tick(NOW)
        await fleet.parked(fleet.world.reached_send.event, "accepted input")
        assert len(fleet.world.accepted_inputs) == 1
        assert len(fleet.world.model_calls) == 1
        accepted = list(fleet.world.accepted_inputs)
        await fleet.interrupt("kill")
        dead_row = await fleet.row()
        assert dead_row.last_finished_at is None
        assert dead_row.last_finished_claim_at is None

    dead = await ledger(fleet.engine, fleet.tenant_id)
    assert dead_row.next_fire_at == NEXT
    same, after_row, after = await restart_and_tick_twice(fleet, next_at=NEXT)
    assert same == [value for _, value in accepted]
    assert fleet.world.accepted_inputs[:1] == accepted
    assert len(fleet.world.accepted_inputs) == 2
    assert len(fleet.world.model_calls) == 2
    assert len(fleet.world.created_sessions) == 2
    assert after_row.last_fired_at == NEXT
    assert after_row.last_fired_slot == NEXT
    assert after_row.last_finished_claim_at == NEXT
    assert after_row.last_error is None
    assert after_row.delivery_status == "pending"
    record(
        "routine",
        "R2 input accepted, receipt lost",
        mode,
        **summarize(fleet, dead_row, dead, same, after_row, after),
    )


@pytest.mark.parametrize("case", ["error", "expire", "outage", "cancel", "confirmed"])
async def test_shutdown_preserves_interruption_across_grant_exit(fleet, monkeypatch, case):
    signals = []
    guarded = scheduler.fire_guarded

    async def observe_signal(*args, **kwargs):
        try:
            return await guarded(*args, **kwargs)
        except asyncio.CancelledError as error:
            signals.append(error.args)
            raise

    monkeypatch.setattr(scheduler, "fire_guarded", observe_signal)
    fault = {
        "error": "error",
        "expire": "expire",
        "outage": "expire",
        "cancel": "cancel",
        "confirmed": "none",
    }[case]
    c = await shutdown_case(
        fleet,
        first="confirmed" if case == "confirmed" else "grant_fault",
        second="checkout" if case == "outage" else "none",
        grant_fault=fault,
    )
    grant = c.grant
    assert c.fire_task.cancelled()
    assert signals == ([("second shutdown during grant revocation",)] if case == "cancel" else [()])
    assert grant.room_calls == []
    assert not events(c.logs, "routine.failure_notice_queued")
    assert len(c.accepted) == len(c.calls) == len(c.created) == 1
    assert await grant_count(fleet) == 0
    await assert_retired(fleet, c.execution)
    assert grant.delays == []
    assert c.write.deadlines == [1]
    assert grant.sessions[0] is c.write.session

    if case == "outage":
        assert grant.deletes == [1, 1]
        assert (grant.commits, grant.rollbacks) == (1, 1)
        assert grant.sessions[1] is not c.write.session
        assert c.observed.cleanup_delays == [1]
        assert not c.write.committed
        assert c.observed.matches == []
        assert c.observed.timer is not None and c.observed.timer.expired()
        assert c.observed.errors == ["TimeoutError"]
        assert not c.observed.committed
        assert c.observed.skip_calls == 0
        assert c.row == c.claimed
        assert_preserved(c)
        assert_quiet(c)
        assert_diagnostic(fleet, c)
        await assert_reporting(fleet, c.logs)
        await assert_not_replayed(fleet, c, NEXT)
        return

    assert c.observed.cleanup_delays == []
    assert grant.sessions[-1] is c.observed.sessions[0]
    if case == "confirmed":
        assert grant.deletes == [1, 0]
        assert (grant.commits, grant.rollbacks) == (2, 0)
        assert c.write.committed
        assert c.write.notices == 1
        assert c.first_tells == [(True, True, INTERRUPTED, False)]
        assert c.observed.matches == []
        assert_transaction(c, ["lock"], fenced=False)
        assert c.notices == [(c.row.id, NOW, INTERRUPTED, False)]
        assert c.row.last_finished_claim_at == NOW
        assert c.row.last_finished_at is not None
        assert c.row.last_error == "scheduler_shutdown"
        assert_preserved(c)
        await assert_reporting(fleet, c.logs, first_failed=False)
        await assert_not_replayed(fleet, c, NEXT)
        return

    assert grant.deletes == [1, 1]
    assert (grant.commits, grant.rollbacks) == (1, 1)
    assert c.write.rolled_back
    assert not c.write.committed
    assert c.original == c.claimed
    if case == "expire":
        assert c.write.timer is not None and c.write.timer.expired()
        assert c.write.errors == ["TimeoutError"]
    if case == "error":
        assert c.write.errors == ["RuntimeError"]
    if case == "cancel":
        assert c.write.errors == []
        assert_bound(c)
        assert c.observed.matches == [1]
        assert_transaction(c, ["repair", "lock"])
        assert_finish(c)
        assert_offer(c)
        assert_preserved(c)
        await assert_reporting(fleet, c.logs, first_failed=False)
        await assert_not_replayed(fleet, c, NEXT)
    else:
        await assert_repaired(fleet, c)


@pytest.mark.parametrize(
    ("path", "change", "fault"),
    [
        ("admission", "edit", "checkout"),
        ("admission", "pause", "checkout"),
        ("admission", "edit", "rollback"),
        ("admission", "edit", "answer_lost"),
        ("admission", "unchanged", "checkout"),
        ("outage", "unchanged", "rollback"),
        ("admission", "returned", "checkout"),
        ("admission", "new_claim", "checkout"),
        ("admission", "heal", "checkout"),
        ("admission", "owner", "checkout"),
        ("admission", "finished_at", "checkout"),
        ("admission", "finished_claim", "checkout"),
        ("admission", "both_finished", "checkout"),
        ("admission", "new_claim", "answer_lost"),
        ("ceiling", "unchanged", "rollback"),
        ("routines_off", "edit", "checkout"),
        ("routines_off", "returned", "checkout"),
        ("intake_off", "pause", "rollback"),
        ("intake_off", "new_claim", "checkout"),
    ],
)
async def test_unconfirmed_admission_failure(fleet, monkeypatch, path, change, fault):
    await seed_pending(fleet, None)
    executions = []
    winners = []
    tell = unittest.mock.Mock()
    gated = path in ("routines_off", "intake_off")
    late = change == "new_claim" and fault == "answer_lost"

    async def race():
        claimed = await fleet.row()
        assert claimed.last_fired_at == NOW
        assert claimed.last_fired_slot == SLOT
        assert claimed.last_finished_at is None
        assert claimed.last_finished_claim_at is None
        if change == "unchanged" or late:
            winners.append((claimed, await extra(fleet)))
        else:
            winners.append(await compete(fleet, change, claimed))

    async def fail(*args, **kwargs):
        executions.append(await live_execution(fleet))
        await race()
        if path == "ceiling":
            raise TimeoutError("controlled dispatch ceiling")
        raise RuntimeError("controlled admission failure")

    async def feature(sm, settings, place, key):
        selected = "lead_intake" if path == "intake_off" else "routines"
        if key == selected:
            await race()
            return SimpleNamespace(on=False)
        return SimpleNamespace(on=True)

    if gated:
        bindings = {(fleet.tenant_id, fleet.routine.id)}
        monkeypatch.setattr(
            scheduler, "configured_routines", unittest.mock.AsyncMock(return_value=bindings)
        )
        monkeypatch.setattr(fire_run, "place_feature_or_none", feature)
    else:
        monkeypatch.setattr(fire_run, "admit_place", fail)
    monkeypatch.setattr(scheduler, "tell_owner", tell)

    settlement_fault = "rollback" if path == "outage" else "none"
    async with (
        failure_write(fleet, fault=fault) as write,
        settlement(fleet, write, fault=settlement_fault) as observed,
        AsyncExitStack() as stack,
    ):
        logs = stack.enter_context(capture_logs())
        if fault == "checkout":
            stack.enter_context(
                checkout_gate(fleet, lambda: write.owner, write.checkout_started, asyncio.Event())
            )
        await fleet.tick(NOW)
        task = fleet.tasks[fleet.routine.id]
        try:
            if fault == "checkout":
                await wait_first(write.checkout_started, task, observed, "failure checkout")
                assert not write.acquired
                write.expire()
            await fleet.parked(observed.entered, "ordinary failure settlement")
            assert write.deadlines == [1]
            assert write.errors == ["TimeoutError" if fault == "checkout" else "RuntimeError"]
            assert write.committed == (fault == "answer_lost")
            if fault == "checkout":
                assert write.timer is not None and write.timer.expired()
                assert not write.acquired
                assert not write.returned
                assert not write.updating.is_set()
            else:
                assert write.acquired and write.returned
                assert write.rolled_back == (fault == "rollback")
            [(winner, delivery)] = winners
            before = await fleet.row()
            if fault == "answer_lost":
                assert before.last_finished_at is not None
                assert before.last_finished_claim_at == NOW
                assert await grant_count(fleet) == 0
                if late:
                    winner, delivery = await compete(fleet, change, before)
                else:
                    assert before == winner.model_copy(
                        update={
                            "last_finished_at": before.last_finished_at,
                            "last_finished_claim_at": NOW,
                        }
                    )
                    winner = before
            else:
                assert before == winner
                assert await grant_count(fleet) == int(not gated)
            if change == "new_claim":
                fleet.instant = NOW + timedelta(minutes=3)
            elif change in ("unchanged", "heal", "owner"):
                fleet.instant = ELAPSED
        finally:
            observed.proceed.set()
            await fleet.drain()

    row = await fleet.row()
    expected = winner
    eligible = change in {"edit", "pause", "unchanged", "heal", "owner"}
    completed = eligible and fault != "answer_lost"
    elapsed = change in ("unchanged", "heal")
    assert observed.completions == [int(completed)]
    assert observed.order == (["complete", "lock", "skip"] if elapsed else ["complete", "lock"])
    if path == "outage":
        assert row == winner
        assert observed.rolled_back
        assert not observed.committed
        assert not observed.confirmed
        assert observed.errors == ["RuntimeError"]
        assert observed.cleanup_delays == [1]
    else:
        assert observed.committed and observed.confirmed
        assert not observed.rolled_back
        assert observed.cleanup_delays == []
        if completed:
            expected = winner.model_copy(
                update={"last_finished_at": fleet.instant, "last_finished_claim_at": NOW}
            )
        if elapsed:
            assert_elapsed(row, ELAPSED)
            actual = row.model_dump(exclude=SKIP_FIELDS)
            assert actual == expected.model_dump(exclude=SKIP_FIELDS)
        else:
            assert row == expected
    assert await extra(fleet) == delivery
    assert await grant_count(fleet) == 0
    assert len(executions) == int(not gated)
    for execution in executions:
        await assert_retired(fleet, execution)
    assert observed.deadlines == [1]
    assert observed.matches == []
    assert observed.skip_calls == 1
    assert observed.skip_instants == [fleet.instant]
    [captured] = observed.skip_claims
    assert captured is not None
    assert captured.id == fleet.routine.id
    assert captured.last_fired_at == NOW
    assert captured.last_fired_slot == SLOT
    assert observed.transactions and observed.transactions[0] is not None
    assert all(tx is observed.transactions[0] for tx in observed.transactions)
    assert write.notices == 0
    tell.assert_not_called()
    assert len(events(logs, "routine.fire_failed")) == int(not gated)
    assert len(events(logs, "routine.fire_skipped")) == int(gated)
    assert len(events(logs, "record_result(error) failed")) == 1
    assert not events(logs, "scheduler.interrupted_completion_unconfirmed")
    warnings = events(logs, "scheduler.failure_completion_unconfirmed")
    if path == "outage":
        [warning] = warnings
        assert warning["routine_id"] == str(row.id)
        assert warning["error_class"] == "RuntimeError"
        assert not events(logs, "scheduler.execution_grant_retirement_unconfirmed")
    else:
        assert not warnings
    assert not events(logs, "routine.failure_notice_queued")
    assert fleet.world.accepted_inputs == []
    assert fleet.world.model_calls == []


def hold_scheduler_deadlines(monkeypatch):
    module = SimpleNamespace(**(vars(asyncio) | {"timeout": held_deadline}))
    monkeypatch.setattr(scheduler, "asyncio", module)


@pytest.mark.parametrize("fault", ["rollback", "answer_lost", "recovery"])
async def test_unconfirmed_configuration_failure(fleet, monkeypatch, fault):
    await seed_pending(fleet, None)
    peer_id, peer_tenant = await make_identity_peer(fleet)
    async with sessions(fleet)() as session, session.begin():
        assert await mark_due(session, peer_id, tenant_id=peer_tenant, now=SLOT) is not None

    winners = []
    tell = unittest.mock.Mock()

    async def unavailable(*args):
        claimed = await fleet.row()
        assert claimed.last_fired_at == NOW
        winners.append(await compete(fleet, "edit", claimed))
        raise RuntimeError("controlled configuration failure")

    monkeypatch.setattr(scheduler, "configured_routines", unavailable)
    monkeypatch.setattr(scheduler, "tell_owner", tell)
    hold_scheduler_deadlines(monkeypatch)
    recoveries = []
    original = scheduler.complete_claim
    write_fault = "rollback" if fault == "recovery" else fault

    async def complete(session, row, *, finished_at):
        recoveries.append(row.id)
        await original(session, row, finished_at=finished_at)
        if fault == "recovery" and len(recoveries) == 1:
            raise RuntimeError("controlled configuration recovery rollback")

    monkeypatch.setattr(scheduler, "complete_claim", complete)
    async with failure_write(fleet, fault=write_fault) as write:
        with capture_logs() as logs:
            await fleet.tick(NOW)
            await fleet.drain()

    assert write.deadlines == [1, 1]
    assert write.errors == ["RuntimeError", "RuntimeError"]
    assert write.committed == (write_fault == "answer_lost")
    assert write.rolled_back == (write_fault == "rollback")
    [(winner, delivery)] = winners
    row = await fleet.row()
    peer = await read_peer(fleet, peer_id, peer_tenant)
    assert peer is not None
    assert len(recoveries) == 2
    assert set(recoveries) == {row.id, peer.id}
    failed_id = recoveries[0] if fault == "recovery" else None
    for current in (row, peer):
        assert current.last_fired_at == NOW
        if current.id == failed_id:
            assert current.last_finished_at is None
            assert current.last_finished_claim_at is None
        else:
            assert current.last_finished_at is not None
            assert current.last_finished_claim_at == NOW
            if write_fault == "rollback":
                assert current.last_finished_at == NOW
    assert row == winner.model_copy(
        update={
            "last_finished_at": row.last_finished_at,
            "last_finished_claim_at": row.last_finished_claim_at,
        }
    )
    assert await extra(fleet) == delivery
    assert peer.next_fire_at == NEXT
    if write_fault == "rollback":
        assert peer.last_error is None
    else:
        assert peer.last_error == "routine_configuration_check_failed"
    assert len(events(logs, "routine.fire_failed")) == 2
    assert len(events(logs, "record_result(error) failed")) == 2
    warnings = events(logs, "scheduler.failure_completion_unconfirmed")
    if failed_id is None:
        assert not warnings
    else:
        [warning] = warnings
        assert warning["routine_id"] == str(failed_id)
        assert warning["error_class"] == "RuntimeError"
        second = row if row.id == recoveries[1] else peer
        assert second.last_finished_at == second.last_finished_claim_at == NOW
    assert not events(logs, "routine.failure_notice_queued")
    tell.assert_not_called()
    assert not fleet.tasks
    assert await grant_count(fleet) == 0
    assert fleet.world.accepted_inputs == []
    assert fleet.world.model_calls == []


@pytest.mark.parametrize(
    "fault",
    ["first", "rollback", "answer_lost", "both", "unstarted", "stale"],
)
async def test_unreadable_retries_an_uncertain_slot_return(fleet, monkeypatch, fault):
    """Snapshot an active fire, commit its return, then execute the tick's locking query."""
    unstarted = fault == "unstarted"
    run_once = fault in ("rollback", "answer_lost")
    at = NOW + timedelta(minutes=20) if run_once or fault == "stale" else SHORT
    if run_once:
        async with sessions(fleet)() as session, session.begin():
            await fixed_update(
                session,
                fleet,
                "UPDATE routines SET catch_up_policy='run-once' "
                "WHERE tenant_id=:tenant AND id=:routine",
            )
        fleet.routine = await fleet.row()

    name = "release_unstarted_slot" if unstarted else "release_claimed_slot"
    original = getattr(scheduler, name)
    original_advance = scheduler.advance_stale
    attempts = []
    commits = []
    snapshots = []
    before_read = []
    touched = []
    deadlines = []
    parked = asyncio.Event()
    proceed = asyncio.Event()
    unexpected = unittest.mock.AsyncMock()
    feature = unittest.mock.AsyncMock(
        return_value=None,
        side_effect=asyncio.CancelledError() if unstarted else None,
    )

    @asynccontextmanager
    async def deadline(delay):
        deadlines.append(delay)
        async with held_deadline(delay) as timer:
            yield timer
        if fault == "answer_lost" and commits == [1]:
            raise RuntimeError("slot return commit answer lost")

    async def release(session, row):
        returned = await original(session, row)
        attempts.append(returned)
        number = len(attempts)

        def committed(_session):
            commits.append(number)

        event.listen(session.sync_session, "after_commit", committed, once=True)
        if fault == "both" or (fault == "rollback" and number == 1):
            raise RuntimeError("controlled slot return rollback")
        if returned:
            parked.set()
            await proceed.wait()
        return returned

    async def advance(session, **kwargs):
        snapshots.append(dict(kwargs["in_flight_versions"]))
        proceed.set()
        await fleet.finish(interrupted=unstarted)
        before_read.append(await fleet.row())
        count = await original_advance(session, **kwargs)
        touched.append(count)
        return count

    write_fault = "none" if fault in ("first", "unstarted") else "rollback"
    module = SimpleNamespace(**(vars(asyncio) | {"timeout": deadline}))
    with monkeypatch.context() as patch:
        patch.setattr(fire_run, "place_feature_or_none", feature)
        patch.setattr(scheduler, name, release)
        patch.setattr(scheduler, "asyncio", module)
        async with failure_write(fleet, fault=write_fault) as write:
            with capture_logs() as logs:
                dispatcher = await fleet.tick(NOW)
                try:
                    if fault == "both":
                        await fleet.drain()
                    else:
                        await fleet.parked(parked, "before slot return commit")
                        assert dispatcher.in_flight_ids == {fleet.routine.id}
                        patch.setattr(scheduler, "advance_stale", advance)
                        await run_one_tick(
                            now=at,
                            sm=sessions(fleet),
                            fire=unexpected,
                            dispatcher=dispatcher,
                            **TICK,
                        )
                finally:
                    proceed.set()

    expected_attempts = {
        "first": ([True], [1]),
        "rollback": ([True, True], [2]),
        "answer_lost": ([True, False], [1, 2]),
        "both": ([True, True], []),
        "unstarted": ([True], [1]),
        "stale": ([True], [1]),
    }
    assert (attempts, commits) == expected_attempts[fault]
    assert deadlines == [1] + [scheduler.SLOT_RELEASE_TIMEOUT_S] * len(attempts)
    assert write.committed == (fault == "first")
    assert write.rolled_back == (write_fault == "rollback")
    assert len(events(logs, "routine.fire_failed")) == int(not unstarted)
    failures = {"rollback": 1, "answer_lost": 1, "both": 2}.get(fault, 0)
    assert len(events(logs, "release_claimed_slot failed")) == failures
    assert not events(logs, "scheduler.interrupted_completion_unconfirmed")
    assert not events(logs, "advance_stale failed")
    assert await grant_count(fleet) == 0
    assert fleet.world.accepted_inputs == []
    assert fleet.world.model_calls == []
    unexpected.assert_not_awaited()

    row = await fleet.row()
    if fault == "both":
        assert row.next_fire_at == NEXT
        assert row.last_finished_at is None
        assert row.last_finished_claim_at is None
        assert row.last_error is None
        return

    assert snapshots == [{fleet.routine.id: fleet.routine.updated_at}]
    [returned] = before_read
    assert returned.next_fire_at == returned.last_fired_slot == SLOT
    assert returned.last_fired_at == NOW
    assert returned.model_dump(include=SKIP_FIELDS) == fleet.routine.model_dump(include=SKIP_FIELDS)
    if fault == "first":
        assert returned.last_finished_at is not None
        assert returned.last_finished_claim_at == NOW
        assert returned.last_error == "feature_read_failed"
    else:
        assert returned.last_finished_at is None
        assert returned.last_finished_claim_at is None
        assert returned.last_error is None
    assert touched == [0]
    assert row == returned
    assert not events(logs, "scheduler.slots_skipped")

    for _ in range(2):
        await fleet.tick(at)
        await fleet.drain()
    after = await fleet.row()
    if fault == "stale":
        assert after.last_skip_reason == "stale"
        assert after.last_skipped_from == SLOT
        assert after.last_skipped_until == at
        assert after.next_fire_at is not None and after.next_fire_at > at
        assert fleet.world.accepted_inputs == []
        assert fleet.world.model_calls == []
    else:
        assert after.last_fired_slot == SLOT
        assert after.last_fired_at == after.last_finished_claim_at == at
        assert after.last_finished_at is not None
        assert after.last_error is None
        assert after.next_fire_at is not None and after.next_fire_at > at
        assert len(fleet.world.accepted_inputs) == 1
        assert len(fleet.world.model_calls) == 1
        assert len(fleet.world.created_sessions) == 1
    assert await grant_count(fleet) == 0


async def test_unreadable_return_rejects_an_owner_change_without_a_revision_change(fleet):
    async with sessions(fleet)() as session, session.begin():
        [claimed] = await claim_due_fireable(session, now=NOW, limit=1)
    winner, delivery = await compete(fleet, "owner", claimed)
    assert winner.updated_at == claimed.updated_at
    assert winner.created_by_user_id != claimed.created_by_user_id
    assert winner.next_fire_at == NEXT
    async with sessions(fleet)() as session, session.begin():
        assert not await release_claimed_slot(session, claimed)
    assert await fleet.row() == winner
    assert await extra(fleet) == delivery


@pytest.mark.usefixtures("fire_error_write_budget")
@pytest.mark.parametrize("change", ["pause", "edit"])
@pytest.mark.parametrize(
    "where",
    [
        "claim",
        "lookup",
        "ready",
        "queue",
        "admission",
        "resolver",
        "create",
        "fallback",
        "unreadable",
    ],
)
async def test_changed_claim_before_binding(fleet, monkeypatch, change, where, request):
    import gc

    from daimon.core.routine_move import routine_rollback_document
    from sqlalchemy.ext.asyncio import AsyncSessionTransaction

    async with sessions(fleet)() as session, session.begin():
        await fixed_update(
            session,
            fleet,
            "UPDATE routines SET last_result_tail='previous result' "
            "WHERE tenant_id=:tenant AND id=:routine",
        )
    winners = []
    offers = []
    executions = []
    dispatcher = RoutineDispatcher(1, clock=fleet.clock)
    fleet.dispatcher = dispatcher

    def tell(*args, **kwargs):
        offers.append(kwargs)

    async def change_row():
        claimed = await fleet.row()
        assert claimed.last_fired_at == NOW and claimed.last_fired_slot == SLOT
        assert claimed.last_finished_at is claimed.last_finished_claim_at is None
        winners.append(await compete(fleet, change, claimed))

    async def lookup(*args):
        await change_row()
        if where == "lookup":
            raise asyncio.CancelledError
        return set()

    async def fail(*args, **kwargs):
        executions.append(await live_execution(fleet))
        await change_row()
        raise RuntimeError("controlled failure before binding")

    async def cancel_read(*args, **kwargs):
        await change_row()
        raise asyncio.CancelledError

    async def no_return(*args):
        raise RuntimeError("controlled return failure")

    monkeypatch.setattr(scheduler, "tell_owner", tell)
    if where == "claim":
        leave = AsyncSessionTransaction.__aexit__

        async def after_commit(transaction, *args):
            await leave(transaction, *args)
            monkeypatch.setattr(AsyncSessionTransaction, "__aexit__", leave)
            await change_row()
            raise asyncio.CancelledError

        monkeypatch.setattr(AsyncSessionTransaction, "__aexit__", after_commit)
    elif where in ("lookup", "ready"):
        monkeypatch.setattr(scheduler, "configured_routines", lookup)
    elif where == "admission":
        monkeypatch.setattr(fire_run, "admit_place", fail)
    elif where == "resolver":
        monkeypatch.setattr("daimon.adapters.scheduler.main.resolve_agent", fail)
    elif where == "unreadable":
        unreadable = unittest.mock.AsyncMock(return_value=None)
        monkeypatch.setattr(fire_run, "place_feature_or_none", unreadable)
        monkeypatch.setattr(RoutineFireStore, "fail", cancel_read)
    elif where in ("create", "fallback"):
        fleet.world.create_faults.append("hang")
        if where == "fallback":
            monkeypatch.setattr(scheduler, "release_unstarted_slot", no_return)

    timings = []
    collections = []
    measured = None

    @asynccontextmanager
    async def measured_deadline(delay):
        loop = asyncio.get_running_loop()
        start = loop.time()

        def collection(phase, info):
            collections.append((phase, info["generation"], loop.time() - start))

        gc.callbacks.append(collection)
        try:
            async with real_deadline(delay) as timer:
                yield timer
        finally:
            gc.callbacks.remove(collection)
            timings.append((delay, loop.time() - start))

    async with AsyncExitStack() as stack:
        logs = stack.enter_context(capture_logs())
        if where in ("admission", "resolver"):
            measured = await stack.enter_async_context(failure_write(fleet, measured_deadline))
        if where in ("claim", "lookup"):
            with pytest.raises(asyncio.CancelledError):
                await fleet.tick(NOW)
        elif where == "queue":
            async with dispatcher.semaphore:
                await fleet.tick(NOW)
                await asyncio.sleep(0)
                assert await grant_count(fleet) == 0
                await change_row()
                await fleet.interrupt("cancel")
        else:
            await fleet.tick(NOW)
            if where == "ready":
                await fleet.interrupt("cancel")
            elif where in ("create", "fallback"):
                await fleet.parked(fleet.world.reached_create.event, "before binding")
                executions.append(await live_execution(fleet))
                await change_row()
                await fleet.interrupt("cancel")
            elif where == "unreadable":
                await fleet.finish(interrupted=True)
            else:
                await fleet.drain()
    [(winner, delivery)] = winners
    row = await fleet.row()
    diagnostics = {
        "where": where,
        "change": change,
        "transactions": timings,
        "gc": collections,
        "warnings": [
            (entry["event"], entry.get("error_class"))
            for entry in logs
            if entry.get("log_level") in {"warning", "error"}
        ],
    }
    if measured is not None:
        diagnostics["writer"] = {
            "errors": measured.errors,
            "acquired": measured.acquired,
            "updating": measured.updating.is_set(),
            "returned": measured.returned,
            "committed": measured.committed,
            "rolled_back": measured.rolled_back,
        }
        request.node.user_properties.append(("failure_write", repr(diagnostics)))
    assert row.last_finished_at is not None, diagnostics
    assert row.last_finished_claim_at == NOW
    assert row == winner.model_copy(
        update={"last_finished_at": row.last_finished_at, "last_finished_claim_at": NOW}
    )
    assert row.last_result_tail == winner.last_result_tail == "previous result"
    assert row.next_fire_at != SLOT
    assert row.last_error is None
    assert await extra(fleet) == delivery
    assert routine_store.reword_blocked_by(row) is None
    if change == "pause":
        assert routine_rollback_document([row], exported_at=ELAPSED)["final"]
    assert offers == []
    reported = where in ("admission", "resolver", "unreadable")
    assert len(events(logs, "routine.fire_failed")) == int(reported)
    assert len(events(logs, "release_claimed_slot failed")) == int(where == "fallback")
    assert await grant_count(fleet) == 0
    for execution in executions:
        await assert_retired(fleet, execution)
    assert fleet.world.accepted_inputs == []
    assert fleet.world.model_calls == []


async def test_shutdown_grant_error_preserves_an_unstarted_slot(fleet):
    fleet.world.create_faults.append("hang")
    await fleet.tick(NOW)
    await fleet.parked(fleet.world.reached_create.event, "before session binding")
    task = fleet.tasks[fleet.routine.id]
    execution = await live_execution(fleet)
    with grant_exit(task, "error") as grant, capture_logs() as logs:
        await fleet.interrupt("cancel")
    assert task.cancelled()
    assert await grant_count(fleet) == 0
    await assert_retired(fleet, execution)
    assert grant.deletes == [1, 1]
    assert (grant.commits, grant.rollbacks) == (1, 1)
    assert grant.room_calls == []
    assert fleet.world.accepted_inputs == []
    assert fleet.world.model_calls == []
    row = await fleet.row()
    assert row.next_fire_at == SLOT
    assert row.last_error is None
    assert row.last_finished_at is None
    assert row.last_finished_claim_at is None
    assert row.delivery_status is None
    assert not events(logs, "routine.fire_failed")
    assert not events(logs, "scheduler.interrupted_completion_unconfirmed")
    warnings = events(logs, "scheduler.execution_grant_revoke_failed")
    assert len(warnings) == 1
    assert warnings[0]["error_class"] == "RuntimeError"
    assert "error" not in warnings[0]
    assert "exc_info" not in warnings[0]
    same, after, _ = await restart_and_tick_twice(fleet, next_at=NEXT)
    assert len(same) == 1
    assert len(fleet.world.accepted_inputs) == 2
    assert after.last_fired_slot == NEXT
    assert after.last_error is None


async def test_unstarted_fallback_retires_the_execution(fleet, monkeypatch):
    async def failed_return(session, row):
        raise RuntimeError("controlled return failure")

    monkeypatch.setattr(scheduler, "release_claimed_slot", failed_return)
    monkeypatch.setattr(scheduler, "release_unstarted_slot", failed_return, raising=False)
    fleet.world.create_faults.append("hang")
    await fleet.tick(NOW)
    await fleet.parked(fleet.world.reached_create.event, "unstarted grant")
    task = fleet.tasks[fleet.routine.id]
    execution = await live_execution(fleet)
    with grant_exit(task, "error") as grant, capture_logs() as logs:
        await fleet.interrupt("cancel")
    assert task.cancelled()
    assert await grant_count(fleet) == 0
    await assert_retired(fleet, execution)
    assert grant.deletes == [1, 1]
    assert (grant.commits, grant.rollbacks) == (1, 1)
    assert grant.sessions[0] is not grant.sessions[1]
    row = await fleet.row()
    assert row.last_error == "scheduler_shutdown"
    assert row.last_finished_at is not None
    assert row.last_finished_claim_at == NOW
    assert row.next_fire_at == NEXT
    assert fleet.world.accepted_inputs == []
    assert fleet.world.model_calls == []
    assert len(events(logs, "release_claimed_slot failed")) == 1
    assert not events(logs, "record_cut_unless_given_back failed")
    assert not events(logs, "scheduler.execution_grant_retirement_unconfirmed")


async def test_shutdown_expiring_during_checkout_recovers_the_completion(fleet):
    c = await shutdown_case(fleet, first="checkout", instant=SHORT)
    await assert_retired(fleet, c.execution)
    await assert_repaired(fleet, c)


async def test_slow_grant_checkout_cannot_leave_a_recorded_run_live(fleet):
    c = await shutdown_case(fleet, first="grant_checkout")
    assert c.row.last_error == "scheduler_shutdown"
    assert c.row.last_finished_claim_at == NOW
    assert await grant_count(fleet) == 0
    await assert_retired(fleet, c.execution)
    assert c.write.deadlines == [1]
    assert c.write.timer is not None and c.write.timer.expired()
    assert not c.write.acquired
    assert not c.write.committed
    assert c.grant.deletes == [1]
    assert c.grant.sessions == c.observed.sessions
    assert (c.grant.commits, c.grant.rollbacks) == (1, 0)
    assert c.observed.cleanup_delays == []
    await assert_repaired(fleet, c)


@pytest.mark.usefixtures("fire_error_write_budget")
@pytest.mark.parametrize(
    "case",
    [
        "finish_edit",
        "refuse",
        "refuse_edit",
        "role",
        "role_edit",
        "failure",
        "timeout",
        "spend_edit",
    ],
)
async def test_outcome_retires_before_settlement(fleet, case):
    from daimon.core.fire.store import FireResult

    sm = sessions(fleet)
    dispatcher = RoutineDispatcher(1, clock=fleet.clock)
    executions = []
    notices = []
    pauses = []

    async def notify(row, reason, channel_told):
        notices.append((row.id, reason, channel_told))

    async def fire(row):
        executions.append(await live_execution(fleet))
        store = RoutineFireStore(sm, row, notify)
        if case.endswith("_edit"):
            await compete(fleet, "edit", row)
        fleet.instant = ELAPSED
        if case == "spend_edit":
            reason = TerminationReason.ADMISSION_BALANCE_DEPLETED
            async with sm() as session, session.begin():
                told = await store.fail(session, error="balance_depleted", reason=reason)
            store.tell_owner(reason, channel_told=told)
            return
        if case == "failure":
            raise RuntimeError("controlled provider failure")
        if case == "timeout":
            raise TimeoutError("controlled timeout")
        if case == "finish_edit":
            await store.finish(FireResult("obsolete", payload="obsolete", delivery="pending"))
            return
        async with sm() as session, session.begin():
            if case.startswith("refuse"):
                await store.refuse(session, "owner_not_allowed")
            else:
                pauses.append(
                    await store.pause_for_lapsed_role(session, error="owner_lacks_agent_role")
                )

    fleet.dispatcher = dispatcher
    async with settlement(fleet, FailureWrite()) as observed:
        await run_one_tick(
            now=NOW,
            sm=sm,
            fire=fire,
            dispatcher=dispatcher,
            notify_owner=notify,
            **TICK,
        )
        fleet.tasks = dict(dispatcher._tasks)
        try:
            await fleet.parked(observed.entered, "before settlement")
            assert len(executions) == 1
            before = await fleet.row()
            assert before.last_finished_at is not None
            assert before.last_finished_claim_at == before.last_fired_at == NOW
            assert await grant_count(fleet) == 0
            await assert_retired(fleet, executions[0])
            assert observed.skip_calls == 0
            if case.endswith("_edit"):
                assert before.name == "revised digest"
                assert before.last_error is None
                assert before.last_result_tail is None
                assert before.delivery_status is None
                assert before.enabled
            elif case == "role":
                assert not before.enabled
                assert before.last_error == "owner_lacks_agent_role"
                assert before.next_fire_at is None
            elif case == "refuse":
                assert before.last_error == "owner_not_allowed"
            elif case == "failure":
                assert before.last_error == "RuntimeError: controlled provider failure"
            else:
                assert before.last_error == "timeout: exceeded 60.0s"
        finally:
            observed.proceed.set()
            await fleet.drain()
            await join_notices(observed)
    after = await fleet.row()
    assert after.last_finished_at == before.last_finished_at
    assert after.last_finished_claim_at == NOW
    if case.endswith("_edit") or case == "role":
        assert after == before
        assert notices == []
    else:
        assert_elapsed(after, ELAPSED)
    if case.startswith("role"):
        assert pauses == [case == "role"]
    assert await grant_count(fleet) == 0


@pytest.mark.parametrize("case", ["bind", "cleanup", "cancel"])
async def test_standalone_execution_preserves_the_primary_error(fleet, monkeypatch, case):
    from daimon.core.stores import lead_intake

    primary = ValueError("controlled grant INSERT failure")
    secondary = RuntimeError("controlled grant DELETE failure")
    cancellation = asyncio.CancelledError("controlled cleanup cancellation")
    attempts = []

    @asynccontextmanager
    async def bind(*args, **kwargs):
        if case != "cleanup":
            raise primary
        yield

    def unavailable():
        attempts.append("delete")
        if case == "cancel":
            raise cancellation
        raise secondary

    async def execute():
        async with lead_intake.routine_execution(
            unavailable, fleet.tenant_id, fleet.routine.id, lifetime_s=60, started_private=False
        ):
            assert case == "cleanup"

    monkeypatch.setattr(lead_intake, "bind_routine_execution", bind)
    with (
        capture_logs() as logs,
        pytest.raises((ValueError, RuntimeError, asyncio.CancelledError)) as caught,
    ):
        await execute()
    assert attempts == ["delete"]
    expected = {"bind": primary, "cleanup": secondary, "cancel": cancellation}
    assert caught.value is expected[case]
    warnings = events(logs, "scheduler.standalone_grant_cleanup_failed")
    assert len(warnings) == int(case == "bind")
    if warnings:
        assert warnings[0]["error_class"] == "RuntimeError"
        assert "error" not in warnings[0]
        assert "exc_info" not in warnings[0]


@pytest.mark.usefixtures("fire_error_write_budget")
@pytest.mark.parametrize("boundary", ["delete", "skip", "after_commit"])
async def test_shutdown_cannot_replace_a_committed_result(fleet, monkeypatch, boundary):
    committed = asyncio.Event()
    parked = asyncio.Event()
    resume = asyncio.Event()
    notices = []
    offers = []
    room_calls = []
    deletions = []
    original_finish = RoutineFireStore.finish
    original_execute = AsyncSession.execute
    original_tell = scheduler.tell_owner
    original_queue = routine_delivery.queue_failure_notice

    async def notify(row, reason, channel_told):
        notices.append((row.id, reason, channel_told))

    def tell(notifier, row, reason, *, channel_told):
        offers.append((row.id, reason, channel_told))
        original_tell(notifier, row, reason, channel_told=channel_told)

    async def queue(*args, **kwargs):
        room_calls.append(args[1])
        return await original_queue(*args, **kwargs)

    async def finish(store, result):
        await original_finish(store, result)
        committed.set()
        fleet.instant = ELAPSED
        if boundary == "after_commit":
            parked.set()
            await resume.wait()

    async def execute(session, statement, *args, **kwargs):
        result = await original_execute(session, statement, *args, **kwargs)
        table = getattr(statement, "table", None)
        if (
            getattr(statement, "is_delete", False)
            and getattr(table, "name", None) == "lead_intake_executions"
        ):
            deletions.append((committed.is_set(), result.rowcount))
            if boundary == "delete" and committed.is_set() and not parked.is_set():
                parked.set()
                await resume.wait()
        return result

    original_skip = scheduler.skip_slots_during_fire

    async def skip(session, **kwargs):
        await original_skip(session, **kwargs)
        if boundary == "skip" and not parked.is_set():
            parked.set()
            await resume.wait()

    monkeypatch.setattr(scheduler, "skip_slots_during_fire", skip)
    monkeypatch.setattr(RoutineFireStore, "finish", finish)
    monkeypatch.setattr(AsyncSession, "execute", execute)
    monkeypatch.setattr(scheduler, "tell_owner", tell)
    monkeypatch.setattr(routine_delivery, "queue_failure_notice", queue)
    with capture_logs() as logs:
        await fleet.tick(NOW, notify_owner=notify)
        task = fleet.tasks[fleet.routine.id]
        try:
            await fleet.parked(parked, boundary)
            assert committed.is_set()
            before = await fleet.row()
            delivery = await extra(fleet)
            assert before.last_finished_claim_at == NOW
            assert before.last_finished_at is not None
            assert before.last_result_tail
            assert before.last_error is None
            assert before.delivery_status == "pending"
            fleet.instant = ELAPSED
            task.cancel("shutdown after commit")
            await asyncio.sleep(0)
            resume.set()
            await fleet.finish(interrupted=True)
        finally:
            resume.set()

    assert task.cancelled()
    after = await fleet.row()
    assert after.last_error == before.last_error
    assert after.last_finished_at == before.last_finished_at
    assert after.last_finished_claim_at == before.last_finished_claim_at
    assert after.last_result_tail == before.last_result_tail
    assert await extra(fleet) == delivery
    assert offers == []
    assert notices == []
    assert room_calls == []
    assert not events(logs, "routine.fire_failed")
    assert await grant_count(fleet) == 0
    assert deletions[0] == (False, 1)
    assert (True, 0) in deletions
    assert before.next_fire_at == NEXT
    assert_elapsed(after, ELAPSED)
    assert after.model_dump(exclude=SKIP_FIELDS) == before.model_dump(exclude=SKIP_FIELDS)
    if boundary == "after_commit":
        assert deletions == [(False, 1), (True, 0), (True, 0)]
    else:
        assert deletions == [(False, 1), (True, 0)]
    assert len(fleet.world.accepted_inputs) == 1
    assert len(fleet.world.model_calls) == 1
    fleet.restart()
    await fleet.tick(ELAPSED)
    await fleet.drain()
    assert len(fleet.world.accepted_inputs) == 1
    assert len(fleet.world.model_calls) == 1
    poster = Poster()
    sm = sessions(fleet)
    first = await poll_deliveries_once(sm, platform="discord", post=poster, now=NOW)
    again = await poll_deliveries_once(sm, platform="discord", post=poster, now=NOW)
    assert (first, again, len(poster.posted)) == (1, 0, 1)


@pytest.mark.usefixtures("fire_error_write_budget")
@pytest.mark.parametrize("change", ["owner", "edit", "new_claim", "returned"])
async def test_preserved_outcome_cannot_consume_a_competing_schedule(fleet, monkeypatch, change):
    from daimon.core.fire.store import FireResult

    parked = asyncio.Event()
    release = asyncio.Event()
    original_finish = RoutineFireStore.finish
    original_tell = scheduler.tell_owner
    offers = []

    async def finish(store, result):
        await original_finish(store, result)
        parked.set()
        await release.wait()

    def tell(notifier, row, reason, *, channel_told):
        offers.append((reason, channel_told))
        original_tell(notifier, row, reason, channel_told=channel_told)

    monkeypatch.setattr(RoutineFireStore, "finish", finish)
    monkeypatch.setattr(scheduler, "tell_owner", tell)
    if change == "returned":
        fleet.world.send_faults.append("accept_hang")
    with capture_logs() as logs:
        await fleet.tick(NOW)
        task = fleet.tasks[fleet.routine.id]
        try:
            if change == "returned":
                await fleet.parked(fleet.world.reached_send.event, "before slot return")
            else:
                await fleet.parked(parked, "committed result")
            before = await fleet.row()
            await compete(fleet, change, before)
            if change == "new_claim":
                newer = await fleet.row()
                await original_finish(
                    RoutineFireStore(sessions(fleet), newer, None),
                    FireResult("newer result", payload="newer result", delivery="pending"),
                )
                async with sessions(fleet)() as session, session.begin():
                    await mark_due(session, newer.id, tenant_id=newer.tenant_id, now=SHORT)
            winner, delivery = await fleet.row(), await extra(fleet)
            fleet.instant = ELAPSED
            await fleet.interrupt("cancel")
        finally:
            release.set()
    assert task.cancelled()
    assert offers == []
    assert not events(logs, "routine.fire_failed")
    assert not events(logs, "routine.failure_notice_queued")
    assert await grant_count(fleet) == 0
    assert await fleet.row() == winner
    assert await extra(fleet) == delivery
    if change == "returned":
        assert winner.next_fire_at == SLOT
    elif change == "new_claim":
        assert winner.last_finished_claim_at == NEXT
        assert winner.last_result_tail == "newer result"
        assert winner.next_fire_at == SHORT
    else:
        assert winner.next_fire_at == NEXT


@pytest.mark.usefixtures("fire_error_write_budget")
async def test_ordinary_error_after_commit_preserves_the_result(fleet, monkeypatch):
    original_finish = RoutineFireStore.finish
    original_tell = scheduler.tell_owner
    offers = []
    saved = []

    async def finish(store, result):
        await original_finish(store, result)
        saved.append((await fleet.row(), await extra(fleet)))
        raise RuntimeError("controlled post-commit failure")

    def tell(notifier, row, reason, *, channel_told):
        offers.append((reason, channel_told))
        original_tell(notifier, row, reason, channel_told=channel_told)

    monkeypatch.setattr(RoutineFireStore, "finish", finish)
    monkeypatch.setattr(scheduler, "tell_owner", tell)
    with capture_logs() as logs:
        await fleet.tick(NOW)
        await fleet.drain()
    [(winner, delivery)] = saved
    after = await fleet.row()
    assert after.last_error is None
    assert after == winner
    assert await extra(fleet) == delivery
    assert offers == []
    assert not events(logs, "routine.fire_failed")
    assert not events(logs, "routine.failure_notice_queued")
    assert await grant_count(fleet) == 0
    assert len(fleet.world.accepted_inputs) == 1


async def test_grant_sweep_error_after_commit_preserves_the_result(fleet, monkeypatch):
    original_finish = RoutineFireStore.finish
    original_execute = AsyncSession.execute
    saved = []
    failed = []

    async def finish(store, result):
        await original_finish(store, result)
        saved.append((await fleet.row(), await extra(fleet)))

    async def execute(session, statement, *args, **kwargs):
        result = await original_execute(session, statement, *args, **kwargs)
        table = getattr(statement, "table", None)
        if (
            saved
            and not failed
            and getattr(statement, "is_delete", False)
            and getattr(table, "name", None) == "lead_intake_executions"
        ):
            failed.append(result.rowcount)
            raise RuntimeError("controlled post-commit DELETE failure")
        return result

    monkeypatch.setattr(RoutineFireStore, "finish", finish)
    monkeypatch.setattr(AsyncSession, "execute", execute)
    with capture_logs() as logs:
        await fleet.tick(NOW)
        await fleet.drain()
    [(winner, delivery)] = saved
    after = await fleet.row()
    assert after.last_error is None
    assert after == winner
    assert await extra(fleet) == delivery
    assert failed == [0]
    assert not events(logs, "routine.fire_failed")
    assert not events(logs, "routine.failure_notice_queued")
    assert len(events(logs, "scheduler.completion_skip_failed")) == 1
    assert await grant_count(fleet) == 0


async def test_shutdown_during_the_result_delete_rolls_back_both_writes(fleet, monkeypatch):
    parked = asyncio.Event()
    resume = asyncio.Event()
    original = AsyncSession.execute
    seen = []
    result_sessions = []
    delete_sessions = []

    async def execute(session, statement, *args, **kwargs):
        result = await original(session, statement, *args, **kwargs)
        table = getattr(statement, "table", None)
        name = getattr(table, "name", None)
        if getattr(statement, "is_update", False) and name == "routines":
            result_sessions.append(session)
        if not seen and getattr(statement, "is_delete", False) and name == "lead_intake_executions":
            seen.append(result.rowcount)
            delete_sessions.append(session)
            parked.set()
            await resume.wait()
        return result

    monkeypatch.setattr(AsyncSession, "execute", execute)
    await fleet.tick(NOW)
    task = fleet.tasks[fleet.routine.id]
    try:
        await fleet.parked(parked, "result grant DELETE")
        before = await fleet.row()
        execution = await live_execution(fleet)
        published_by = result_sessions[-1]
        await fleet.interrupt("cancel")
    finally:
        resume.set()
    assert before.last_finished_at is None
    assert before.last_finished_claim_at is None
    assert before.delivery_status is None
    assert seen == [1]
    assert delete_sessions == [published_by]
    assert task.cancelled()
    row = await fleet.row()
    assert row.last_finished_claim_at == NOW
    assert row.last_error == "scheduler_shutdown"
    assert row.last_result_tail is None
    assert row.delivery_status is None
    await assert_retired(fleet, execution)
    assert len(fleet.world.accepted_inputs) == 1


@pytest.mark.parametrize(
    "change", ["finished_at", "finished_claim", "both_finished", "edit", "pause"]
)
async def test_first_interruption_write_preserves_a_winner(fleet, monkeypatch, change):
    original = RoutineFireStore.fail
    interruptions = []
    notices = []
    entered_fail = asyncio.Event()
    release_fail = asyncio.Event()

    async def fail(store, session, *, error, reason):
        if reason is INTERRUPTED:
            interruptions.append((reason, error))
            entered_fail.set()
            await release_fail.wait()
        return await original(store, session, error=error, reason=reason)

    async def notify(row, reason, channel_told):
        notices.append((row.id, reason, channel_told))

    monkeypatch.setattr(RoutineFireStore, "fail", fail)
    fleet.world.send_faults.append("accept_hang")
    await fleet.tick(NOW, notify_owner=notify)
    await fleet.parked(fleet.world.reached_send.event, "bound turn")
    execution = await live_execution(fleet)
    async with AsyncExitStack() as stack:
        write = await stack.enter_async_context(failure_write(fleet))
        logs = stack.enter_context(capture_logs())
        shutdown = asyncio.create_task(fleet.interrupt("cancel"))
        try:
            await wait_parked(entered_fail, shutdown, "first interruption write")
            assert write.timer is not None and write.timer.when() is None
            winner, delivery = await compete(fleet, change, await fleet.row())
        finally:
            release_fail.set()
            await shutdown
    assert interruptions == [(INTERRUPTED, "scheduler_shutdown")]
    assert write.returned and write.committed
    row = await fleet.row()
    if change in ("edit", "pause"):
        assert row.last_finished_at is not None
        assert row.last_finished_claim_at == NOW
        assert row == winner.model_copy(
            update={"last_finished_at": row.last_finished_at, "last_finished_claim_at": NOW}
        )
        assert routine_store.reword_blocked_by(row) is None
        await assert_reporting(fleet, logs, first_failed=False)
    else:
        assert row.last_finished_at == winner.last_finished_at
        assert row.last_finished_claim_at == winner.last_finished_claim_at
        assert not events(logs, "routine.fire_failed")
    assert row.last_error == winner.last_error
    assert row.last_result_tail == winner.last_result_tail
    assert await extra(fleet) == delivery
    assert notices == []
    await assert_retired(fleet, execution)


async def test_shutdown_retires_only_the_interrupted_execution(fleet):
    from daimon.core.lead_intake_execution import current_intake_execution
    from daimon.core.stores.lead_intake import execution_is_active, routine_execution

    fleet.world.send_faults.append("accept_hang")
    await fleet.tick(NOW)
    await fleet.parked(fleet.world.reached_send.event, "bound turn")
    execution = await live_execution(fleet)
    sm = sessions(fleet)
    async with routine_execution(
        sm, fleet.tenant_id, fleet.routine.id, lifetime_s=60, started_private=False
    ):
        peer = current_intake_execution.get()
        assert peer is not None and peer[1] != execution[0]
        await fleet.interrupt("cancel")
        await assert_retired(fleet, execution)
        async with sm() as session:
            assert await execution_is_active(session, fleet.tenant_id, fleet.routine.id, peer[1])
        assert await grant_count(fleet) == 1
    assert await grant_count(fleet) == 0


async def test_cancelled_grant_entry_retires_the_committed_insert(fleet, monkeypatch):
    from sqlalchemy.ext.asyncio import AsyncSessionTransaction
    from sqlalchemy.orm import Session

    parked = asyncio.Event()
    resume = asyncio.Event()
    original = AsyncSessionTransaction.__aexit__
    inserted = set()
    observed = []

    def began(session, flush_context, instances):
        if any(type(row).__name__ == "LeadIntakeExecution" for row in session.new):
            inserted.add(id(session))

    async def leave(transaction, *args):
        result = await original(transaction, *args)
        if id(transaction.session.sync_session) in inserted and not parked.is_set():
            parked.set()
            await resume.wait()
        return result

    event.listen(Session, "before_flush", began)
    monkeypatch.setattr(AsyncSessionTransaction, "__aexit__", leave)
    try:
        await fleet.tick(NOW)
        task = fleet.tasks[fleet.routine.id]
        await fleet.parked(parked, "committed grant INSERT")
        observed.append(await live_execution(fleet))
        assert observed[0][1] is not None
        await fleet.interrupt("cancel")
    finally:
        resume.set()
        event.remove(Session, "before_flush", began)
    assert task.cancelled()
    assert await grant_count(fleet) == 0
    await assert_retired(fleet, observed[0])
    row = await fleet.row()
    assert row.next_fire_at == SLOT
    assert row.last_finished_at is None
    assert row.last_finished_claim_at is None
    assert fleet.world.accepted_inputs == []


async def test_shutdown_expiring_behind_the_routine_lock_recovers_after_rollback(fleet):
    c = await shutdown_case(fleet, first="lock", instant=SHORT)
    await assert_repaired(fleet, c)


async def test_shutdown_recovers_an_executed_failure_update_that_rolled_back(fleet):
    c = await shutdown_case(fleet, first="rollback", instant=ELAPSED)
    await assert_repaired(fleet, c, elapsed=True)


@pytest.mark.parametrize("elapsed", [False, True])
async def test_shutdown_lost_failure_commit_answer_preserves_the_original_completion(
    fleet, elapsed
):
    c = await shutdown_case(fleet, first="answer_lost", instant=ELAPSED if elapsed else SHORT)
    assert_bound(c)
    observed = c.observed
    row = c.row
    original = c.original
    assert observed.matches == [0]
    assert_quiet(c)
    assert_transaction(c, ["repair", "lock", "skip"] if elapsed else ["repair", "lock"])
    assert row.last_finished_at == original.last_finished_at
    assert row.last_finished_claim_at == original.last_finished_claim_at
    assert row.last_error == original.last_error
    assert row.last_result_tail == original.last_result_tail
    assert c.after_delivery == c.before_delivery
    if elapsed:
        assert_elapsed(row, ELAPSED)
        assert row.model_dump(exclude=SKIP_FIELDS) == original.model_dump(exclude=SKIP_FIELDS)
    else:
        assert row == original
    assert_no_extra_work(fleet, c)
    await assert_reporting(fleet, c.logs)


COMPETITORS = [
    "edit",
    "erase",
    "pause",
    "new_claim",
    "returned",
    "owner",
    "agent",
    "destination",
    "kind",
    "disabled",
    "claim_time",
    "claim_slot",
    "finished_at",
    "finished_claim",
    "both_finished",
]


@pytest.mark.parametrize(
    ("first", "change"),
    [pytest.param("rollback", value, id=value) for value in COMPETITORS]
    + [
        pytest.param("answer_lost", value, id=f"lost-{value}")
        for value in ("edit", "erase", "pause", "new_claim", "returned", "owner")
    ],
)
async def test_shutdown_recovery_preserves_a_competing_change(fleet, first, change):
    if change == "new_claim":
        instant = NOW + timedelta(minutes=3)
    elif change in ("returned", "finished_at", "finished_claim", "both_finished"):
        instant = SHORT
    else:
        instant = ELAPSED
    c = await shutdown_case(fleet, first=first, change=change, instant=instant)
    winner = c.winner
    observed = c.observed
    assert_bound(c)
    if change in ("owner", "agent", "destination", "kind", "claim_time", "claim_slot"):
        assert winner.enabled
        assert winner.updated_at == c.claimed.updated_at
        assert winner.next_fire_at == NEXT <= instant
    if change == "owner":
        assert winner.created_by_user_id == "U_OTHER"
        assert winner.last_fired_at == NOW
        assert winner.last_fired_slot == SLOT
    if change == "returned":
        assert winner.next_fire_at == SLOT <= instant
    if change == "new_claim":
        assert winner.last_fired_at == NEXT
        assert winner.next_fire_at == LATER <= instant
    if change == "finished_at":
        assert winner.last_finished_at is not None
        assert winner.last_finished_claim_at is None
    if change == "finished_claim":
        assert winner.last_finished_at is None
        assert winner.last_finished_claim_at == NOW
    if first == "answer_lost" and change == "erase":
        assert c.original.last_error == "scheduler_shutdown"
        assert winner.last_error is None
        assert winner.last_finished_at == c.original.last_finished_at
    completion_only = first == "rollback" and change in {
        "edit",
        "erase",
        "pause",
        "owner",
        "agent",
        "destination",
        "kind",
        "disabled",
    }
    assert observed.matches == [int(completion_only)]
    assert observed.committed and observed.confirmed
    await assert_retired(fleet, c.execution)
    if completion_only:
        assert c.row.last_finished_at == instant
        assert c.row.last_finished_claim_at == NOW
        assert c.row == winner.model_copy(
            update={"last_finished_at": instant, "last_finished_claim_at": NOW}
        )
        assert routine_store.reword_blocked_by(c.row) is None
    else:
        assert await fleet.row() == winner
    assert c.after_delivery == c.before_delivery
    assert_quiet(c)
    assert_transaction(c, ["repair", "lock"])
    assert_no_extra_work(fleet, c)
    await assert_reporting(fleet, c.logs)


@pytest.mark.parametrize("previous_error", [None, "scheduler_shutdown", "earlier_failure"])
async def test_shutdown_recovery_preserves_pending_delivery_and_failure_streak(
    fleet, previous_error
):
    await seed_pending(fleet, previous_error)
    c = await shutdown_case(fleet, first="rollback", instant=SHORT)
    assert_bound(c)
    observed = c.observed
    row = c.row
    before_delivery = c.before_delivery
    after_delivery = c.after_delivery
    assert c.claimed.last_result_tail == "previous result"
    assert c.claimed.last_error == previous_error
    assert before_delivery["last_problem"] == "previous problem"
    assert before_delivery["last_problem_claim_at"] == PRIOR
    assert before_delivery["owner_notice"] is not None
    assert observed.matches == [1]
    assert row.last_finished_at == c.instant
    assert row.last_finished_claim_at == NOW
    assert row.last_result_tail is None
    assert row.last_error == (previous_error or "scheduler_shutdown")
    assert row.delivery_status == "pending"
    assert row.delivery_payload == "previous result"
    assert after_delivery == before_delivery
    assert_offer(c, eligible=previous_error is None)
    assert_transaction(c, ["repair", "lock"])
    assert_no_extra_work(fleet, c)
    await assert_reporting(fleet, c.logs)


@pytest.mark.parametrize(
    ("first", "second"),
    [
        pytest.param(first, second, id=prefix + second)
        for first, prefix in (("rollback", ""), ("answer_lost", "lost-"))
        for second in ("checkout", "stall", "answer_lost")
    ],
)
async def test_shutdown_unconfirmed_settlement_is_bounded_and_diagnosed(fleet, first, second):
    instant = ELAPSED if second == "stall" else SHORT
    c = await shutdown_case(fleet, first=first, second=second, instant=instant)
    assert_bound(c)
    observed = c.observed
    row = c.row
    assert not observed.confirmed
    assert_quiet(c)
    assert_no_extra_work(fleet, c)
    if second in ("checkout", "stall"):
        assert observed.timer is not None and observed.timer.expired()
        assert observed.errors == ["TimeoutError"]
        assert not observed.committed
    else:
        assert observed.errors == ["RuntimeError"]
        assert observed.committed
    if second == "checkout":
        assert observed.matches == []
    elif first == "rollback":
        assert observed.matches == [1]
    else:
        assert observed.matches == [0]
    if second == "stall":
        assert observed.order == ["repair", "lock", "skip"]
        assert observed.rolled_back
        assert all(t is observed.transactions[0] for t in observed.transactions)
    if second == "answer_lost" and first == "rollback":
        assert_finish(c)
        assert row.next_fire_at == NEXT
    else:
        assert row == c.original
    assert c.after_delivery == c.before_delivery
    assert_diagnostic(fleet, c)
    if second == "checkout":
        assert observed.skip_calls == 0
        assert observed.order == []
    else:
        assert observed.skip_calls == 1
    assert c.samples == [instant]
    await assert_reporting(fleet, c.logs)
    await assert_not_replayed(fleet, c, NEXT)


@pytest.mark.parametrize(
    "case",
    [
        "null",
        "dm",
        "heal",
        "dm_heal",
        "mark",
        "future_mark",
        "finished_elapsed",
        "missing_slot",
        "bound_without_acceptance",
        "identity",
        "tenant",
    ],
)
async def test_shutdown_recovery_uses_the_captured_claim(fleet, case):
    setup = {
        "null": "null",
        "dm": "dm",
        "dm_heal": "dm",
        "missing_slot": "missing_slot",
    }.get(case)
    change = {
        "heal": "heal",
        "dm_heal": "heal",
        "mark": "mark",
        "future_mark": "future_mark",
        "finished_elapsed": "both_finished",
    }.get(case)
    instant = (
        ELAPSED
        if case in ("heal", "dm_heal", "finished_elapsed", "missing_slot", "identity")
        else SHORT
    )
    peer_id, peer_tenant = (
        await make_identity_peer(fleet, foreign=case == "tenant")
        if case in ("identity", "tenant")
        else (None, None)
    )
    c = await shutdown_case(
        fleet,
        first="rollback",
        setup=setup,
        change=change,
        instant=instant,
        send="hang" if case == "bound_without_acceptance" else "accept_hang",
        peer_id=peer_id,
        peer_tenant=peer_tenant,
    )
    assert_bound(c)
    observed = c.observed
    row = c.row
    if case == "missing_slot":
        assert observed.matches == []
        assert observed.errors == []
        assert observed.order == []
        assert observed.skip_calls == 1
        assert observed.committed and observed.confirmed
        assert row == c.winner
        assert_quiet(c)
    elif case == "finished_elapsed":
        assert observed.matches == [0]
        assert_quiet(c)
        assert_transaction(c, ["repair", "lock", "skip"])
        assert_elapsed(row, ELAPSED)
        assert row.model_dump(exclude=SKIP_FIELDS) == c.winner.model_dump(exclude=SKIP_FIELDS)
    else:
        assert observed.matches == [1]
        elapsed = case in ("heal", "dm_heal", "mark", "identity")
        assert_transaction(c, ["repair", "lock", "skip"] if elapsed else ["repair", "lock"])
        assert_finish(c)
        if peer_id is not None:
            peer = await read_peer(fleet, peer_id, peer_tenant)
            assert peer.last_finished_at is None
            assert peer.last_finished_claim_at is None
            assert peer.last_error is None
            assert peer.next_fire_at == NEXT
        assert_offer(c)
        if case == "null":
            assert row.next_fire_at is None
        elif case == "mark":
            assert row.last_skipped_from == SHORT
            assert row.last_skipped_until == SHORT
            assert row.last_skip_reason == "in_flight"
            assert row.next_fire_at == NEXT
        elif case == "future_mark":
            assert row.next_fire_at == NOW + timedelta(seconds=30)
            assert row.last_skipped_from is None
        elif case in ("heal", "dm_heal"):
            assert row.agent_id == "ag_healed"
            assert row.updated_at == c.claimed.updated_at
            assert_elapsed(row, ELAPSED)
        elif case == "identity":
            assert_elapsed(row, ELAPSED)
        else:
            assert row.next_fire_at == NEXT
        if setup == "dm":
            assert row.destination_kind == "dm"
            assert row.destination_id == row.created_by_user_id
    assert c.after_delivery == c.before_delivery
    assert_no_extra_work(fleet, c)
    await assert_reporting(fleet, c.logs)
    if case == "null":
        fleet.restart()
        await fleet.tick(SHORT)
        await fleet.drain()
        advanced = await fleet.row()
        assert advanced.next_fire_at == NEXT
        assert advanced.last_finished_claim_at == NOW
        assert_no_extra_work(fleet, c)
    if case == "bound_without_acceptance":
        fleet.restart()
        await fleet.tick(NOW + timedelta(seconds=30))
        await fleet.drain()
        assert fleet.world.accepted_inputs == []
        assert fleet.world.created_sessions == c.created


@pytest.mark.parametrize("where", ["first", "settlement", "writer"])
async def test_shutdown_second_cancellation_propagates(fleet, where):
    c = await shutdown_case(
        fleet,
        first="cancel" if where == "first" else "rollback",
        second={"first": "none", "settlement": "join", "writer": "cancel"}[where],
        instant=SHORT if where == "first" else ELAPSED,
    )
    assert_bound(c)
    observed = c.observed
    if where == "settlement":
        await assert_retired(fleet, c.execution)
        await assert_repaired(fleet, c, elapsed=True)
        return
    if where == "first":
        assert observed.matches == [1]
        assert_transaction(c, ["repair", "lock"])
        assert not c.write.failed.is_set()
        assert_finish(c)
        assert_offer(c)
        assert observed.cleanup_delays == []
    else:
        assert_quiet(c)
        assert observed.matches == [1]
        assert observed.cancelled
        assert observed.rolled_back
        assert not observed.committed
        assert not observed.confirmed
        assert observed.errors == []
        assert observed.order == ["repair", "lock", "skip"]
        assert c.row == c.claimed
        assert observed.cleanup_delays == [1]
    await assert_retired(fleet, c.execution)
    assert c.after_delivery == c.before_delivery
    assert not events(c.logs, "scheduler.interrupted_completion_unconfirmed")
    assert not events(c.logs, "scheduler.completion_skip_failed")
    await assert_reporting(fleet, c.logs, first_failed=where != "first")
    await assert_not_replayed(fleet, c, NEXT)


@pytest.mark.parametrize("case", ["elapsed", "skip_failed", "superseded", "returned"])
async def test_shutdown_confirmed_write_keeps_ordinary_settlement(fleet, case):
    instant = NOW + timedelta(minutes=3) if case == "superseded" else ELAPSED
    change = {"superseded": "new_claim", "returned": "new_return"}.get(case)
    c = await shutdown_case(
        fleet,
        first="confirmed",
        second="stall" if case == "skip_failed" else "none",
        change=change,
        instant=instant,
    )
    observed = c.observed
    assert c.fire_task.cancelled()
    assert c.write.notices == 1
    assert c.first_tells == [(True, True, INTERRUPTED, False)]
    assert observed.deadlines == [1]
    assert observed.matches == []
    assert observed.skip_claims == [None]
    assert c.initiations == [(False, False, c.row.id, INTERRUPTED, False)]
    assert c.notices == [(c.row.id, NOW, INTERRUPTED, False)]
    assert not events(c.logs, "scheduler.interrupted_completion_unconfirmed")
    if case == "skip_failed":
        assert observed.errors == ["TimeoutError"]
        assert observed.rolled_back
        assert c.row == c.original
        ordinary = events(c.logs, "scheduler.completion_skip_failed")
        assert len(ordinary) == 1
        assert ordinary[0]["routine_id"] == str(c.row.id)
    elif case == "returned":
        assert_transaction(c, ["lock"], fenced=False)
        assert c.winner.last_fired_at == NEXT
        assert c.winner.last_fired_slot == NEXT
        assert c.winner.next_fire_at == NEXT
        assert c.winner.last_finished_at is None
        assert c.winner.last_finished_claim_at is None
        assert c.row == c.winner
        assert c.after_delivery == c.before_delivery
    else:
        assert_transaction(c, ["lock", "skip"], fenced=False)
        if case == "elapsed":
            assert_elapsed(c.row, ELAPSED)
            assert c.row.last_finished_at == c.original.last_finished_at
        else:
            assert c.winner.last_fired_at == NEXT
            assert c.winner.next_fire_at == LATER
            assert c.row.last_fired_at == NEXT
            assert c.row.last_finished_at is None
            assert c.row.last_skipped_from == LATER
            assert c.row.last_skipped_until == instant
            assert c.row.next_fire_at == NOW + timedelta(minutes=4)
    assert_no_extra_work(fleet, c)
    await assert_reporting(fleet, c.logs, first_failed=False)


@pytest.mark.parametrize("mode", MODES)
async def test_r3_interrupted_while_waiting_out_a_retryable_refusal(
    fleet: Fleet, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    waiting = asyncio.Event()
    delays = []

    async def parked_retry(self, delay, *, honour_cancel):
        assert fleet.world.reached_refusal.count == 1
        assert honour_cancel
        assert not fleet.world.accepted_inputs
        delays.append(delay)
        waiting.set()
        await asyncio.Event().wait()
        raise AssertionError("an interrupted retry cannot resume")

    fleet.world.send_faults.append("refuse_429")
    with monkeypatch.context() as patch:
        patch.setattr(TurnPersistence, "_wait_to_retry", parked_retry)
        dead_row, dead = await run_to(fleet, waiting, mode)

    assert len(delays) == 1
    assert delays[0] >= 0
    assert fleet.world.posts("/events") == 1
    assert fleet.world.model_calls == []
    same, after_row, after = await restart_and_tick_twice(fleet)
    assert same == [], "a refused input never ran"
    assert len(fleet.world.accepted_inputs) == 1
    record(
        "routine",
        "R3 during retryable refusal",
        mode,
        **summarize(fleet, dead_row, dead, same, after_row, after),
    )


@pytest.mark.parametrize("mode", MODES)
async def test_r4_provider_finished_but_process_never_saw_it(fleet: Fleet, mode: Mode) -> None:
    fleet.world.stream_faults.append("hang_before_span")
    dead_row, dead = await run_to(fleet, fleet.world.reached_stream_hang.event, mode)
    same, after_row, after = await restart_and_tick_twice(fleet)
    assert len(same) == 1 and len(fleet.world.accepted_inputs) == 2
    record(
        "routine",
        "R4 completed at provider, unseen",
        mode,
        **summarize(fleet, dead_row, dead, same, after_row, after),
    )


@pytest.mark.parametrize("mode", MODES)
async def test_r5_answer_in_hand_before_the_result_is_committed(
    fleet: Fleet, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    reached = asyncio.Event()
    from daimon.adapters.scheduler import main as scheduler_main

    real_record = scheduler_main.record_result
    stalled = False

    async def stalling_record(*args: Any, **kwargs: Any) -> None:
        nonlocal stalled
        if not stalled and kwargs.get("tail"):
            stalled = True
            reached.set()
            await asyncio.Event().wait()
        await real_record(*args, **kwargs)

    monkeypatch.setattr(scheduler_main, "record_result", stalling_record)
    dead_row, dead = await run_to(fleet, reached, mode)
    same, after_row, after = await restart_and_tick_twice(fleet)
    assert len(same) == 1 and len(fleet.world.accepted_inputs) == 2
    assert dead.usage_events == {fleet.world.model_calls[0]: 1}, "billed as it streamed"
    record(
        "routine",
        "R5a answer in hand, before result commit",
        mode,
        **summarize(fleet, dead_row, dead, same, after_row, after),
    )


class Poster:
    """A platform poster that records every post."""

    def __init__(self) -> None:
        self.posted: list[str] = []

    async def __call__(self, row: RoutineRow) -> DeliveryOutcome:
        self.posted.append(row.delivery_payload or "")
        return DeliveryOutcome(status="delivered")


@pytest.mark.parametrize("mode", MODES)
async def test_r5b_result_committed_process_dies_before_delivery(fleet: Fleet, mode: Mode) -> None:
    await fleet.tick(NOW)
    await fleet.drain()
    committed = await fleet.row()
    assert committed.delivery_status == "pending"
    await fleet.interrupt(mode)
    poster = Poster()
    fleet.restart()
    sm = KillableSessionmaker(fleet.engine, expire_on_commit=False)
    delivered = await poll_deliveries_once(sm, platform="discord", post=poster, now=NOW)
    again = await poll_deliveries_once(sm, platform="discord", post=poster, now=NOW)
    row = await fleet.row()
    assert (delivered, again, len(poster.posted)) == (1, 0, 1)
    assert row.delivery_status == "delivered"
    record(
        "routine",
        "R5b committed, died before delivery",
        mode,
        after_death_routine=routine_state(committed),
        deliveries_posted=len(poster.posted),
        after_restart_routine=routine_state(row),
        provider_model_calls=len(fleet.world.model_calls),
        provider_inputs_accepted=[t for _, t in fleet.world.accepted_inputs][:1],
    )


@pytest.mark.parametrize("mode", MODES)
async def test_r5c_died_mid_delivery_is_skipped_not_reposted(fleet: Fleet, mode: Mode) -> None:
    await fleet.tick(NOW)
    await fleet.drain()
    sm = KillableSessionmaker(fleet.engine, expire_on_commit=False)
    async with sm.begin() as s:
        claimed = await claim_routine_deliveries(
            s, platform="discord", owner="dead-owner", now=NOW, lease=timedelta(seconds=30)
        )
    assert len(claimed) == 1
    await fleet.interrupt(mode)  # the poster may have posted; the process died before settling
    fleet.restart()
    poster = Poster()
    handled = await poll_deliveries_once(
        sm, platform="discord", post=poster, now=NOW + timedelta(minutes=5)
    )
    row = await fleet.row()
    assert handled == 0 and poster.posted == []
    assert (row.delivery_status, row.delivery_note) == ("skipped", "interrupted")
    record(
        "routine",
        "R5c died mid-delivery (claim held)",
        mode,
        deliveries_posted=len(poster.posted),
        after_restart_routine=routine_state(row),
    )


async def test_r2x_connection_drop_after_acceptance_no_restart(fleet: Fleet) -> None:
    fleet.world.send_faults.append("accept_drop")
    fleet.world.quiet_close_s = 0.0
    await fleet.tick(NOW)
    await fleet.drain()
    row = await fleet.row()
    after = await ledger(fleet.engine, fleet.tenant_id)
    inputs = [t for _, t in fleet.world.accepted_inputs]
    assert len(inputs) == 1, "a send is one attempt"
    record(
        "routine",
        "R2x connection drop after acceptance (no restart)",
        "none",
        provider_inputs_count=len(inputs),
        provider_model_calls=len(fleet.world.model_calls),
        debits=after.debits,
        routine=routine_state(row),
    )


#: Each scheduler step that runs an agent unattended, what a release that stops the
#: scheduler mid-run does to its work, and the test named to show it. The contract below
#: checks this list and that each test exists; the tests show the rules. One rule: work
#: the agent never received runs again; work it received is never sent again. Routines
#: follow it in `fire` (R1, R2 above), workflow steps by their lease, long jobs by theirs.
#: A slot given back keeps its catch-up policy: past the freshness window, `skip` rolls it
#: forward as it does any slot missed while the scheduler was down.
SHUTDOWN_LANES: dict[str, tuple[str, str]] = {
    "_run_one_tick_step": (
        "a routine's slot goes back while no session is bound; after, it is an interrupted "
        "failure, told to its owner once",
        "packages/adapters/scheduler/tests/test_recovery_matrix.py"
        "::test_r1_before_session_creation",
    ),
    "_workflow_loops": (
        "a step's lease runs out; `runs.reclaim` runs again a step that sent nothing, "
        "reattaches a saved session, or holds a sent one as unknown for its owner",
        "packages/core/tests/workflows/test_runs.py::test_lost_worker_before_a_send_runs_again",
    ),
    "_workflows_once": (
        "the same engine, one pass (`--once`)",
        "packages/core/tests/workflows/test_runs.py"
        "::test_lost_worker_after_a_send_is_unknown_until_the_owner_decides",
    ),
    "_reattach_agent_chats": (
        "a turn whose runner stops beating is claimed by the next pass: a self-hosted one "
        "goes on under its own key, any other ends as restarted, and its queued message runs",
        "packages/core/tests/test_agent_chat_turns.py"
        "::test_a_stale_turn_and_its_follow_up_go_on_with_no_reader",
    ),
    "_sweep_github_reviews": (
        "its provider run stays available by id; the next scheduler resumes it and delivers "
        "the saved result without starting a second model pass",
        "packages/core/tests/github_reviews/test_runner.py"
        "::test_a_restart_reattaches_the_existing_provider_run",
    ),
    "_sweep_long_jobs": (
        "the job keeps its lease; once it lapses, the next scheduler resumes the same worker "
        "and never sends its task twice",
        "packages/core/tests/test_long_jobs.py::test_restart_reclaims_without_second_user_message",
    ),
}
#: Steps that run no agent: they sweep, settle, refresh or archive stored records, send a
#: held notice, or queue a wake that a chat adapter runs (`OTHER_SHUTDOWN_LANES`).
RUNS_NO_AGENT = frozenset(
    {
        "_check_lock_session",
        "_archive_idle_relay_vaults",
        "_close_github_app_sessions",
        "_drain_github_installation_reconciliations",
        "_drain_github_push_resync",
        "_drain_pending_usage",
        "_poll_compute_tasks",
        "_refresh_github_app_sessions",
        # Queues a wake for a settled personal wait; the chat adapter runs the turn.
        # See test_scheduler_ignores_admin_requests_when_switch_off.
        "_resume_github_requests",
        "_send_held_owner_notices",
        "_settle_promo_credit",
        "_sweep_compute",
        "_sweep_erasure",
        "_sweep_company_data_changes",
        "_sweep_file_grants",
        "_sweep_github_app_tokens",
        "_sweep_github_connect_flows",
        "_sweep_github_issued_tokens",
        "_sweep_headless_usage",
        "_sweep_hub_oauth_kv",
        "_sweep_lead_intake",
        "_sweep_mcp_tokens",
        "_sweep_pending_carry_overs",
        "_sweep_pending_files",
        "_sweep_privacy_deletes",
        "_sweep_retention",
        "_sweep_retired_turn_card_intents",
        "_sweep_routine_outputs",
        "_sweep_secret_shares",
        "_sweep_selfhosted_catalogs",
        "_sweep_slack_event_dedup",
        "_sweep_wizard_sessions",
        "_sweep_write_proofs",
        "_usage_sweep_once",
        # Every staged loop: each is a background refresh behind its switch, never a turn.
        "staged.run_staged_loop",
        "server_move.move_servers",
    }
)
#: Lanes outside the scheduler's steps that run an agent unattended, kept as they were.
OTHER_SHUTDOWN_LANES: dict[str, tuple[str, str]] = {
    "watches, timers and follow-ups": (
        "the chat adapter's own lease: a claim that never started is offered again; a started "
        "one settles `interrupted` and is raised as an issue (`wake.failed`). Its person gets "
        "no message: wakes have no owner notice, and adding one is outside this rule's change",
        "packages/core/tests/continuity/test_wakes.py"
        "::test_an_expired_unstarted_claim_is_retried_and_a_started_one_is_not",
    ),
}
_REPO = Path(__file__).resolve().parents[4]


def unsorted_steps(source: str) -> set[str]:
    """Steps the scheduler runs (found as `test_step_boundary` finds them) that say neither
    their shutdown rule nor that they run no agent."""
    return tick_step_names(source) - set(SHUTDOWN_LANES) - RUNS_NO_AGENT


def test_every_scheduler_step_is_classified_and_each_agent_lane_names_an_existing_test() -> None:
    """Finds every step; each is listed as running an agent or not, and one that does names
    its rule and a test. The named tests show the rules hold: this one checks they exist."""
    steps = tick_step_names(_main_source())
    assert not set(SHUTDOWN_LANES) & RUNS_NO_AGENT
    assert unsorted_steps(_main_source()) == set(), "a new step says which it is"
    assert set(SHUTDOWN_LANES) | RUNS_NO_AGENT == steps, "no step listed that is gone"
    for _, proof in (*SHUTDOWN_LANES.values(), *OTHER_SHUTDOWN_LANES.values()):
        path, name = proof.split("::")
        assert f"def {name}(" in (_REPO / path).read_text(), f"{proof} proves the rule"


def test_a_new_step_fails_until_it_says_whether_it_runs_an_agent() -> None:
    added = _main_source()
    for indent in (" " * 12, " " * 20):
        marker = f"\n{indent}await _sweep_long_jobs(long_jobs)\n"
        assert added.count(marker) == 1, "the --once sequence and housekeeping"
        added = added.replace(marker, marker + f"{indent}await _drive_new_worker(sm)\n")
    added += (
        "\n\n@scheduler_step\nasync def _drive_new_worker(sm: object) -> None:\n    return None\n"
    )
    assert unsorted_steps(added) == {"_drive_new_worker"}
