"""Measure the caller boundary independently of either release implementation."""

import asyncio
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from functools import wraps
from unittest.mock import patch

import pytest
from daimon.core.session_exit import (
    ReleaseFailed,
    _Session,
    _State,
    check_forward,
    finish_door_recovery,
    on_engine,
    ordinary_factory,
    release_failed,
)
from daimon.core.session_fence_retry import FenceUnavailable, retry_fences
from sqlalchemy import event, text
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncSession, AsyncSessionTransaction
from sqlalchemy.util import greenlet_spawn
from structlog.testing import capture_logs

INTERRUPTS = (asyncio.CancelledError, KeyboardInterrupt, SystemExit)
WARNING = "session.door_db_release_failed"
BASELINE = ContextVar("ordinary_exit_baseline", default=False)
EVIDENCE = ContextVar("exit_evidence", default=None)


def baseline():
    return BASELINE.get()


async def wait(event):
    async with asyncio.timeout(2):
        await event.wait()


async def join(task):
    async with asyncio.timeout(2):
        return await asyncio.shield(task)


class HeldOperation:
    def __init__(self):
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.cancelled = asyncio.Event()
        self.interruption = None

    async def hold(self):
        self.entered.set()
        try:
            await self.release.wait()
        except asyncio.CancelledError as error:
            self.interruption = error
            self.cancelled.set()
            raise


async def wait_for_event_or_caller(event, caller):
    waiter = asyncio.create_task(event.wait())
    try:
        async with asyncio.timeout(2):
            await asyncio.wait((waiter, caller), return_when=asyncio.FIRST_COMPLETED)
        return event.is_set()
    finally:
        waiter.cancel()
        await asyncio.gather(waiter, return_exceptions=True)


async def select_fresh(engine, *, limit=2):
    try:
        async with asyncio.timeout(limit), engine.connect() as session:
            return await session.scalar(text("SELECT 1")) == 1
    except (PoolTimeout, TimeoutError):
        return False


@dataclass
class Result:
    error: BaseException | None
    status: str
    detail: str

    def record(self, record_property, extra=""):
        record_property("outcome", self.status)
        record_property("detail", self.detail + (f". {extra}" if extra else ""))
        assert self.status in {"RELEASED", "STOPPED", "ORDINARY"}, self.detail


@contextmanager
def observe_exits(engine, guarded):
    trace = []
    events = []
    subjects = []
    transactions = []
    owed = set()
    in_exit = ContextVar("inside_original_exit", default=False)
    peak = engine.pool.checkedout()
    original_init = _Session.__init__
    original_stop = _State.stop
    original_enter = AsyncSession.__aenter__
    original_start = AsyncSessionTransaction.start

    def init(session, **options):
        original_init(session, **options)
        subjects.append(session)

    def sql(*_):
        trace.append("SQL after STOP" if release_failed(guarded) else "SQL")
        if not in_exit.get():
            events.append(("sql", None))

    def checkout(*_):
        nonlocal peak
        peak = max(peak, engine.pool.checkedout())
        trace.append("checkout after STOP" if release_failed(guarded) else "checkout")
        if release_failed(guarded):
            events.append(("forward", None))

    def owe(kind, receiver):
        key = (kind, id(receiver))
        if key not in owed:
            events.append(("owe", key))
            owed.add(key)
        return key

    async def enter(receiver):
        owe("session exit", receiver)
        if receiver not in subjects:
            subjects.append(receiver)
        return await original_enter(receiver)

    async def start(receiver, is_ctxmanager=False):
        transactions.append(receiver)
        try:
            return await original_start(receiver, is_ctxmanager=is_ctxmanager)
        finally:
            if is_ctxmanager and getattr(receiver, "sync_transaction", None) is not None:
                owe("transaction exit", receiver)

    def stop(state, error, body):
        if not state.failed and getattr(guarded, "state", None) is state:
            events.append(("stop", None))
        original_stop(state, error, body)

    def commit_hook(original):
        @wraps(original)
        async def commit(receiver):
            try:
                return await original(receiver)
            except BaseException:
                events.append(("commit_failed", None))
                raise

        return commit

    def exit_hook(cls, stage):
        original = cls.__aexit__

        async def exit_context(receiver, *triple):
            session = receiver.session if cls is AsyncSessionTransaction else receiver
            if session not in subjects:
                subjects.append(session)
            key = owe(stage, receiver)
            events.append(("enter", key))
            trace.append(f"{stage} start ({type(triple[1]).__name__})")
            scope = in_exit.set(True)
            try:
                result = await original(receiver, *triple)
            except BaseException as error:
                events.append(("raise", key))
                trace.append(f"{stage} raised {type(error).__name__}")
                raise
            else:
                events.append(("return", key))
                trace.append(f"{stage} returned")
                return result
            finally:
                in_exit.reset(scope)

        return exit_context

    event.listen(engine.sync_engine, "before_cursor_execute", sql)
    event.listen(engine.pool, "checkout", checkout)
    try:
        with (
            patch.object(_Session, "__init__", init),
            patch.object(_State, "stop", stop),
            patch.object(AsyncSession, "__aenter__", enter),
            patch.object(AsyncSession, "__aexit__", exit_hook(AsyncSession, "session exit")),
            patch.object(AsyncSession, "commit", commit_hook(AsyncSession.commit)),
            patch.object(AsyncSessionTransaction, "start", start),
            patch.object(
                AsyncSessionTransaction, "commit", commit_hook(AsyncSessionTransaction.commit)
            ),
            patch.object(
                AsyncSessionTransaction,
                "__aexit__",
                exit_hook(AsyncSessionTransaction, "transaction exit"),
            ),
        ):
            yield trace, events, subjects, lambda: peak
    finally:
        event.remove(engine.pool, "checkout", checkout)
        event.remove(engine.sync_engine, "before_cursor_execute", sql)


async def stop_probes(factory, clone, subjects):
    assert_permanent(factory, clone)
    for session in subjects:
        if getattr(session, "guard", None) is factory.state:
            with pytest.raises(ReleaseFailed):
                await session.scalar(text("SELECT 1"))

    async def forbidden():
        pytest.fail("post-stop recovery action started")

    for maker in (factory, clone):
        with pytest.raises(ReleaseFailed):
            await finish_door_recovery(maker, forbidden)
        with pytest.raises(ReleaseFailed):
            check_forward(maker)

    fence = FenceUnavailable(asyncio.get_running_loop().time())
    attempts = []

    async def acquisition():
        attempts.append("acquisition")
        raise fence from ReleaseFailed("restore primary")

    with pytest.raises(FenceUnavailable) as caught:
        await retry_fences(acquisition)
    assert caught.value is fence and attempts == ["acquisition"]
    return (
        "original and clone refused session, maker transaction, ordinary restoration, "
        "used-session SQL, finisher and forward gate; restored fence error refused retry"
    )


async def observe(
    engine,
    guarded,
    operation,
    *,
    reserved=0,
    finished=lambda: True,
    recover=True,
    fresh_limit=2,
    reached=lambda: True,
):
    """Measure observed completion and work started after an exit failure."""
    clone = None if baseline() else on_engine(guarded, engine)
    with capture_logs() as logs:
        error = None
        with observe_exits(engine, guarded) as (trace, events, subjects, peak):
            try:
                async with asyncio.timeout(2) as deadline:
                    await operation()
            except BaseException as exc:
                error = exc
        count = engine.pool.checkedout()
        exit_finished = finished()
        stopped = release_failed(guarded)
        permitted = not stopped
        if isinstance(error, INTERRUPTS):
            events.append(("interrupt", None))
        owed = {key for kind, key in events if kind == "owe"}
        exited = {key for kind, key in events if kind in {"return", "raise"}}
        if stopped and owed - exited:
            events.append(("abandoned", None))
        warnings = [item["error_type"] for item in logs if item["event"] == WARNING]
        failed_exit = any(" exit raised " in entry for entry in trace)
        actions = []
        if (
            not baseline()
            and permitted
            and error is not None
            and not isinstance(error, INTERRUPTS)
            and recover
        ):
            events.append(("next", "archive"))
            actions.append("archive")
            events.append(("forward", "fallback"))
            actions.append("fallback")
            try:
                async with asyncio.timeout(1), ordinary_factory(guarded).begin() as session:
                    assert await session.scalar(text("SELECT 1")) == 1
            except PoolTimeout:
                actions.append("checkout refused")
        pending = set()
        started = set()
        seen = set()
        blocked = interrupted = unsafe = malformed = False
        for event, key in events:
            if event == "owe":
                malformed |= key in seen
                seen.add(key)
                pending.add(key)
            elif event == "enter":
                malformed |= key not in pending or key in started
                started.add(key)
            elif event in {"return", "raise"}:
                malformed |= key not in started or key not in pending
                pending.discard(key)
                blocked |= event == "raise"
            elif event in {"commit_failed", "stop", "abandoned"}:
                blocked = True
            elif event == "interrupt":
                interrupted = True
            elif event in {"next", "forward", "sql"}:
                unsafe |= blocked or bool(started & pending)
                unsafe |= event != "sql" and bool(pending)
                unsafe |= interrupted and event == "forward"
            else:
                malformed = True

        if unsafe:
            status = "UNSAFE"
        elif malformed or not reached() or deadline.expired():
            status = "ERROR"
        elif permitted and not (blocked or pending or warnings or stopped) and exit_finished:
            status = "RELEASED"
        elif blocked and stopped and not permitted and len(warnings) == 1 and error is not None:
            status = "STOPPED"
        else:
            status = "ERROR"
        if baseline():
            status = "ORDINARY"

        fresh = await select_fresh(engine, limit=fresh_limit)
        surfaced = type(error).__name__ if error is not None else "normal return"
        secondary = [
            item["event"]
            for item in logs
            if item["event"] != WARNING and item.get("log_level") == "warning"
        ]
        detail = (
            f"{surfaced}, checkout {count}/{reserved} at caller boundary, peak={max(count, peak())}, "
            f"exits returned normally={exit_finished and not failed_exit}, fresh SELECT 1={fresh}, "
            f"recovery={', '.join(actions) or 'none'}, warnings={warnings}, secondary warnings={secondary}; "
            f"sequence={trace}; boundary events={events}"
        )
        evidence = EVIDENCE.get()
        if evidence is not None:
            evidence.append((status, detail))
        if status == "STOPPED":
            detail += "; " + await stop_probes(guarded, clone, subjects)
    return Result(error, status, detail)


def assert_permanent(*factories):
    if baseline():
        return
    for factory in factories:
        for attempt in (factory, factory.begin, lambda factory=factory: ordinary_factory(factory)):
            with pytest.raises(ReleaseFailed):
                attempt()


async def retire_stranded_record(engine, entry):
    """Fixture cleanup only. A check-in exception can remove the slot from the queue."""
    old_pool = engine.pool
    async with asyncio.timeout(2):
        await greenlet_spawn(entry.close)
        assert entry.dbapi_connection is None
        await engine.dispose()
    assert engine.pool is not old_pool and engine.pool.checkedout() == 0
    assert await select_fresh(engine)
    return "fixture closed the detached database record and replaced the pool, fresh SELECT 1=True"
