"""Advisory-lock contention tests for the scheduler entrypoint.

Two-process behavior:
- ``_acquire_advisory_lock`` returns a held connection iff
  ``pg_try_advisory_lock`` succeeds; returns ``None`` otherwise.
- The lock is connection-scoped: once the holding connection closes (or
  unlocks), a subsequent acquire on the same key succeeds.

These tests use the real test Postgres — schema-per-test isolation does
NOT cover advisory locks (locks are session-scoped at the Postgres
``pg_locks`` level, independent of search_path), so we use a unique
per-test key.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import AsyncIterator
from contextlib import aclosing
from unittest.mock import AsyncMock, MagicMock

import pytest
from daimon.adapters.scheduler import main as scheduler_main
from daimon.adapters.scheduler.boundary import scheduler_step
from daimon.adapters.scheduler.main import (
    _acquire_advisory_lock,
    _holds_scheduler_lock,
    _SchedulerLock,
    _SchedulerLockLost,
)
from daimon.core import db
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine


def _test_dsn() -> str:
    url = os.environ.get("DAIMON_DATABASE__TEST_URL")
    if not url:
        pytest.skip("DAIMON_DATABASE__TEST_URL must be set for advisory-lock tests")
    return url


def _unique_key() -> int:
    """Generate a per-test int64 key from a uuid. Hashing avoids collision
    with any other test or process holding a different scheduler key."""
    return uuid.uuid4().int >> 65  # fits in signed int64, distinct per test


async def test_acquire_returns_connection_when_uncontended() -> None:
    engine = create_async_engine(_test_dsn())
    try:
        key = _unique_key()
        conn = await _acquire_advisory_lock(engine, key)
        assert conn is not None, "uncontended acquire must return a held connection"
        try:
            assert not conn.in_transaction(), (
                "the held connection must not sit idle in a transaction, "
                "or concurrent index builds wait on it forever"
            )
            # Verify the lock is actually held by this connection.
            result = await conn.execute(
                text("SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND objid=:k"),
                {"k": key & 0xFFFFFFFF},
            )
            count = result.scalar_one()
            assert count >= 1, "pg_locks should record an advisory lock for this key"
        finally:
            await conn.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": key})
            await conn.close()
    finally:
        await engine.dispose()


async def test_advisory_role_survives_short_idle_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(
        db._ROLE_TIMEOUTS["advisory_lock"], "idle_in_transaction_session_timeout", "20"
    )
    engine = db.build_engine(_test_dsn(), role="advisory_lock", apply_role_timeouts=True)
    try:
        key = _unique_key()
        holder = await _acquire_advisory_lock(engine, key)
        assert holder is not None
        async with aclosing(holder), engine.connect() as control:
            # Leave SQLAlchemy's implicit transaction open. The PostgreSQL
            # connection itself should remain outside of a transaction.
            assert await holder.scalar(text("SHOW idle_in_transaction_session_timeout")) == "20ms"
            await control.execute(text("SELECT pg_sleep(0.06)"))
            assert await _holds_scheduler_lock(holder, key)
            assert await holder.scalar(text("SELECT pg_advisory_unlock(:key)"), {"key": key})
    finally:
        await engine.dispose()


async def test_second_acquire_returns_none_when_first_holds_lock() -> None:
    engine = create_async_engine(_test_dsn())
    try:
        key = _unique_key()
        first = await _acquire_advisory_lock(engine, key)
        assert first is not None, "first acquire should succeed"
        try:
            second = await _acquire_advisory_lock(engine, key)
            assert second is None, "second acquire on the same key must return None"
        finally:
            await first.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": key})
            await first.close()

        # After release, a fresh acquire succeeds.
        third = await _acquire_advisory_lock(engine, key)
        assert third is not None, "after unlock, acquire must succeed"
        await third.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": key})
        await third.close()
    finally:
        await engine.dispose()


async def test_receiver_dispatch_requires_the_holding_backend(db_nullpool_engine) -> None:
    key = -(_unique_key() | (1 << 49))
    original = await _acquire_advisory_lock(db_nullpool_engine, key)
    assert original is not None
    async with aclosing(original):
        assert await _holds_scheduler_lock(original, key)
        assert await original.scalar(text("SELECT pg_advisory_unlock(:key)"), {"key": key})
        await original.rollback()
        replacement = await _acquire_advisory_lock(db_nullpool_engine, key)
        assert replacement is not None
        async with aclosing(replacement):
            assert not await _holds_scheduler_lock(original, key), (
                "only the owning backend can dispatch"
            )
            assert await _holds_scheduler_lock(replacement, key)


async def test_receiver_lock_probe_ends_its_transaction(db_nullpool_engine) -> None:
    key = _unique_key()
    original = await _acquire_advisory_lock(db_nullpool_engine, key)
    assert original is not None
    async with aclosing(original), db_nullpool_engine.connect() as other:
        assert await _holds_scheduler_lock(original, key)
        assert not original.in_transaction(), "a positive probe must end its transaction"
        assert not await _holds_scheduler_lock(other, key)
        assert not other.in_transaction(), "a negative probe must end its transaction"


@pytest.fixture
async def scheduler_lock(db_nullpool_engine: AsyncEngine) -> AsyncIterator[_SchedulerLock]:
    key = _unique_key()
    connection = await _acquire_advisory_lock(db_nullpool_engine, key)
    assert connection is not None
    owner = _SchedulerLock(connection, key)
    try:
        await owner.watch()
        yield owner
    finally:
        await owner.release()


@pytest.mark.parametrize("log_breaks", [False, True])
async def test_probe_detects_silent_driver_closure(
    scheduler_lock: _SchedulerLock, monkeypatch: pytest.MonkeyPatch, log_breaks: bool
) -> None:
    """The caller hears of the loss, and not of a log whose reader is gone."""
    if log_breaks:
        broken = MagicMock(**{"error.side_effect": BrokenPipeError})
        monkeypatch.setattr(scheduler_main, "log", broken)
    raw = scheduler_lock.raw
    assert raw is not None
    raw.remove_termination_listener(scheduler_lock.on_disconnect)
    await raw.close()
    assert not scheduler_lock.lost.is_set()
    forbidden = AsyncMock(side_effect=AssertionError("a closed driver cannot be queried"))
    monkeypatch.setattr(type(raw), "fetchval", forbidden)

    with pytest.raises(_SchedulerLockLost, match="session_closed"):
        await scheduler_lock.probe()
    forbidden.assert_not_called()
    assert scheduler_lock.lost.is_set()


async def test_slow_probes_keep_dispatch_on_the_same_session(
    scheduler_lock: _SchedulerLock, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = scheduler_lock.raw
    assert raw is not None
    original = type(raw).fetchval
    pid = raw.get_server_pid()
    loop = asyncio.get_running_loop()
    now = loop.time()
    elapsed = 0

    async def slow_probe(driver, *args, **kwargs):
        nonlocal elapsed
        assert driver is raw and driver.get_server_pid() == pid
        elapsed += 8
        return await original(driver, *args, **kwargs)

    @scheduler_step
    async def failing_step() -> None:
        raise OperationalError("SELECT", None, Exception("wrapped step failure"))

    fired: list[int] = []

    async def dispatch() -> None:
        fired.append(elapsed)
        await failing_step()
        assert not scheduler_lock.connection.in_transaction()
        assert not raw.is_in_transaction()

    with monkeypatch.context() as simulated:
        simulated.setattr(loop, "time", lambda: now + elapsed)
        simulated.setattr(type(raw), "fetchval", slow_probe)
        scheduler_lock.require_live()
        await dispatch()
        for _ in range(3):
            elapsed += 30
            await scheduler_lock.probe()
            await dispatch()
        elapsed = 120
        scheduler_lock.require_live()

    assert fired == [0, 38, 76, 114]
    assert not scheduler_lock.lost.is_set()


async def test_pending_probe_spends_the_whole_budget(
    scheduler_lock: _SchedulerLock, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = scheduler_lock.raw
    assert raw is not None
    started, cancelled, finish_cancel = asyncio.Event(), asyncio.Event(), asyncio.Event()
    calls = 0

    async def pending(*_args, **_kwargs) -> None:
        nonlocal calls
        calls += 1
        started.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            cancelled.set()
            await finish_cancel.wait()
            raise

    loop = asyncio.get_running_loop()
    now = loop.time()
    elapsed = 0
    monkeypatch.setattr(type(raw), "fetchval", pending)
    with monkeypatch.context() as simulated:
        simulated.setattr(loop, "time", lambda: now + elapsed)
        task = asyncio.create_task(scheduler_lock.probe())
        try:
            await asyncio.wait_for(started.wait(), timeout=3)
            # Run through the timer queue at the short allowance.
            elapsed = 5
            checkpoint = asyncio.Event()
            loop.call_at(loop.time(), checkpoint.set)
            await checkpoint.wait()
            assert not task.done() and not cancelled.is_set()
            assert not scheduler_lock.lost.is_set()

            elapsed = 35
            expired = asyncio.Event()
            loop.call_at(loop.time(), loop.call_soon, expired.set)
            await expired.wait()
            assert scheduler_lock.lost.is_set() and cancelled.is_set()
            assert not task.done(), "loss must be reported before a stalled command unwinds"
            finish_cancel.set()
            with pytest.raises(_SchedulerLockLost, match="probe_timeout"):
                await task
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    assert cancelled.is_set() and scheduler_lock.lost.is_set()
    assert calls == 1


@pytest.mark.parametrize("check_name", ["probe", "verify_holder"])
async def test_lock_check_budget_includes_waiting_for_the_session(
    scheduler_lock: _SchedulerLock, monkeypatch: pytest.MonkeyPatch, check_name: str
) -> None:
    raw = scheduler_lock.raw
    assert raw is not None
    forbidden = AsyncMock(side_effect=AssertionError("a queued check cannot send SQL"))
    loop = asyncio.get_running_loop()
    now = loop.time()
    started = asyncio.Event()
    budget_s = 0.125

    async def check() -> None:
        started.set()
        with pytest.raises(_SchedulerLockLost, match="probe_timeout"):
            await getattr(scheduler_lock, check_name)()

    async with scheduler_lock._use_connection:
        with monkeypatch.context() as simulated:
            simulated.setattr(scheduler_main, "_SCHEDULER_LOCK_CHECK_BUDGET_S", budget_s)
            simulated.setattr(type(raw), "fetchval", forbidden)
            simulated.setattr(AsyncConnection, "scalar", forbidden)
            simulated.setattr(loop, "time", lambda: now)
            queued = asyncio.create_task(check())
            try:
                await started.wait()
                assert not queued.done() and not scheduler_lock.lost.is_set()
                now += budget_s
                expired = asyncio.Event()
                loop.call_at(loop.time(), loop.call_soon, expired.set)
                await expired.wait()
                assert queued.done() and scheduler_lock.lost.is_set()
                await queued
            finally:
                queued.cancel()
                await asyncio.gather(queued, return_exceptions=True)

    forbidden.assert_not_called()


async def test_erasure_check_skips_rollback_if_its_query_uses_the_budget(
    scheduler_lock: _SchedulerLock, monkeypatch: pytest.MonkeyPatch
) -> None:
    loop = asyncio.get_running_loop()
    now = loop.time()
    budget_s = 0.125
    scalar = AsyncConnection.scalar
    rollback = AsyncMock(side_effect=AssertionError("a timed-out socket cannot be reused"))

    async def delayed_result(connection, *args, **kwargs):
        nonlocal now
        result = await scalar(connection, *args, **kwargs)
        # Deliver the result at the deadline, before the timer callback runs.
        now += budget_s
        return result

    with monkeypatch.context() as simulated:
        simulated.setattr(scheduler_main, "_SCHEDULER_LOCK_CHECK_BUDGET_S", budget_s)
        simulated.setattr(AsyncConnection, "scalar", delayed_result)
        simulated.setattr(AsyncConnection, "rollback", rollback)
        simulated.setattr(loop, "time", lambda: now)
        with pytest.raises(_SchedulerLockLost, match="probe_timeout"):
            await scheduler_lock.verify_holder()

    rollback.assert_not_called()


@pytest.mark.parametrize("first_check", ["tick", "erasure"])
@pytest.mark.parametrize("terminate", [False, True], ids=["healthy", "backend-terminated"])
async def test_tick_and_erasure_serialize_on_the_holding_session(
    scheduler_lock: _SchedulerLock,
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    first_check: str,
    terminate: bool,
) -> None:
    raw = scheduler_lock.raw
    assert raw is not None
    paused, resume, waiting = asyncio.Event(), asyncio.Event(), asyncio.Event()
    calls: list[str] = []
    real_probe = type(raw).fetchval
    real_scalar = AsyncConnection.scalar
    connection = scheduler_lock.connection

    async def pause(name: str) -> None:
        if name == first_check and not paused.is_set():
            paused.set()
            await resume.wait()

    async def tick_query(driver, *args, **kwargs):
        calls.append("tick")
        value = await real_probe(driver, *args, **kwargs)
        await pause("tick")
        return value

    async def erasure_query(conn, *args, **kwargs):
        value = await real_scalar(conn, *args, **kwargs)
        if conn is connection and "FROM pg_locks" in str(args[0]):
            calls.append("erasure")
            assert conn.in_transaction(), "the check must hold the mutex through rollback"
            await pause("erasure")
        return value

    checks = {"tick": scheduler_lock.probe, "erasure": scheduler_lock.verify_holder}
    second_check = "erasure" if first_check == "tick" else "tick"

    async def call(name: str, *, queued: bool = False) -> None:
        if queued:
            waiting.set()
        if terminate:
            with pytest.raises(_SchedulerLockLost):
                await checks[name]()
        else:
            await checks[name]()

    monkeypatch.setattr(type(raw), "fetchval", tick_query)
    monkeypatch.setattr(AsyncConnection, "scalar", erasure_query)

    gate = asyncio.get_running_loop()
    async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
        first = tasks.create_task(call(first_check))
        await paused.wait()

        # Cancel a queued caller. Its replacement still queues behind the first
        # operation, and neither gets to send SQL before the first gives up the socket.
        async def abandon_waiter() -> None:
            waiting.set()
            await checks[second_check]()

        abandoned = tasks.create_task(abandon_waiter())
        await waiting.wait()
        abandoned.cancel()
        with pytest.raises(asyncio.CancelledError):
            await abandoned
        assert calls == [first_check]
        waiting.clear()
        second = tasks.create_task(call(second_check, queued=True))
        await waiting.wait()
        assert calls == [first_check] and not second.done()

        if terminate:
            async with db_nullpool_engine.connect() as control:
                assert await control.scalar(
                    text("SELECT pg_terminate_backend(:pid)"), {"pid": raw.get_server_pid()}
                )
            await scheduler_lock.lost.wait()
        else:
            # Give an incorrectly unqueued query a turn before resuming the first.
            checkpoint = asyncio.Event()
            gate.call_soon(checkpoint.set)
            await checkpoint.wait()
            assert calls == [first_check] and not scheduler_lock.lost.is_set()

        resume.set()
        await first
        await second

    if terminate:
        assert calls == [first_check]
        winner = await _acquire_advisory_lock(db_nullpool_engine, scheduler_lock.key)
        assert winner is not None
        async with aclosing(winner):
            assert await _acquire_advisory_lock(db_nullpool_engine, scheduler_lock.key) is None
    else:
        assert calls == [first_check, second_check]
        assert not scheduler_lock.lost.is_set()
        assert not connection.in_transaction() and not raw.is_in_transaction()
        assert await _acquire_advisory_lock(db_nullpool_engine, scheduler_lock.key) is None
