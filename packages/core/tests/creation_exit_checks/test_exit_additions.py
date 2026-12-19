"""Measure what the caller sees after failures outside a guarded commit."""

import asyncio
import errno
import socket
from contextlib import ExitStack

import pytest
from daimon.core.session_exit import (
    ReleaseFailed,
    creation_sessions,
    protect,
)
from daimon.testing.db import sibling_nullpool_engine
from sqlalchemy import event, text
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.util import await_only, greenlet_spawn

from .evidence import (
    assert_permanent,
    baseline,
    join,
    observe,
    retire_stranded_record,
    select_fresh,
    wait,
)

pytestmark = [
    pytest.mark.asyncio(loop_scope="session"),
    pytest.mark.parametrize("bounded_engine", [1], indirect=True),
]


class CloseFault(Exception):
    pass


def record(record_property, result, detail):
    record_property("outcome", result.status)
    record_property("detail", f"{result.detail}. {detail}")


@pytest.mark.parametrize("fault_at", ["close_error", "close_cancel", "reset_cancel"])
async def test_explicit_commit_after_transaction_detaches(
    bounded_engine, fault_at, monkeypatch, record_property
):
    engine = bounded_engine
    boundary = ExitStack()
    factory = boundary.enter_context(creation_sessions(async_sessionmaker(engine)))
    reached, blocked = asyncio.Event(), asyncio.Event()
    fault = CloseFault("before check-in")
    connection = None
    delivered = []
    commit_error = []
    library_invalidations = []
    close_returned = False

    def invalidate(dbapi, entry, error):
        library_invalidations.append((entry, error))

    async def hold():
        reached.set()
        try:
            await wait(blocked)
        except asyncio.CancelledError as error:
            delivered.append(error)
            raise

    def fail_before_checkin():
        assert not session.in_transaction(), "commit still owns its transaction"
        assert engine.pool.checkedout() == 1, "fault must precede check-in"
        if fault_at == "close_error":
            reached.set()
            raise fault
        await_only(hold())

    async def run():
        nonlocal connection, session, close_returned
        with boundary:
            async with factory() as session:
                await session.scalar(text("SELECT 1"))
                connection = await session.connection()
                if fault_at == "reset_cancel":
                    patch.setattr(
                        engine.sync_engine.dialect, "do_rollback", lambda _: fail_before_checkin()
                    )
                else:
                    patch.setattr(connection.sync_connection, "close", fail_before_checkin)
                try:
                    await session.commit()
                except (CloseFault, asyncio.CancelledError, RuntimeError) as error:
                    commit_error.append(error)
                    if fault_at == "reset_cancel":
                        raise
            close_returned = True

    session = None
    event.listen(engine.pool, "invalidate", invalidate)
    try:
        with monkeypatch.context() as patch:
            request = asyncio.create_task(observe(engine, factory, run))
            try:
                await wait(reached)
                if fault_at != "close_error":
                    assert request.cancel("explicit commit cancellation"), "commit already returned"
            finally:
                result = await join(request)
        assert connection is not None, "fault requires a real checkout"
        if fault_at == "reset_cancel":
            [(entry, finalizer_error)] = library_invalidations
            raw = await connection.get_raw_connection()
            assert finalizer_error is delivered[0], "the library invalidated for a different error"
            assert entry.dbapi_connection is None and raw.dbapi_connection is not None, (
                "expected the finalizer to clear the entry and leave the proxy attached"
            )
        if result.status == "STOPPED":
            assert_permanent(factory)
    finally:
        event.remove(engine.pool, "invalidate", invalidate)
        if connection is not None and engine.pool.checkedout():
            async with asyncio.timeout(1):
                if fault_at == "reset_cancel":
                    await connection.invalidate()
                await connection.close()

    record(
        record_property,
        result,
        f"explicit commit={type(commit_error[0]).__name__}, "
        f"session exit returned={close_returned}, pool invalidations={len(library_invalidations)}, "
        f"fixture cleanup checkouts={engine.pool.checkedout()}",
    )
    if fault_at == "reset_cancel":
        assert result.error is delivered[0], "the original cancellation was masked"
    else:
        expected = fault if fault_at == "close_error" else delivered[0]
        assert commit_error == [expected], "the body caught a different fault"
    assert result.status in {"RELEASED", "STOPPED", "ORDINARY"}, result.detail


@pytest.mark.parametrize("placement", ["new", "recycled", "pre_ping"])
async def test_refused_connection_leaves_attempt_usable(
    bounded_engine, placement, monkeypatch, record_property
):
    engine = bounded_engine
    factory = protect(async_sessionmaker(engine))
    checkouts = []
    refusals = []
    pings = []
    observer = sibling_nullpool_engine(engine)
    original_ping = engine.sync_engine.dialect.do_ping

    def ping(connection):
        try:
            return original_ping(connection)
        except Exception as error:
            pings.append(type(error).__name__)
            raise

    if placement != "new":
        async with engine.connect() as warm:
            pid = await warm.scalar(text("SELECT pg_backend_pid()"))
        if placement == "pre_ping":
            try:
                async with observer.connect() as control:
                    assert await control.scalar(
                        text("SELECT pg_terminate_backend(:pid, 1000)"), {"pid": pid}
                    )
            finally:
                await observer.dispose()

    async def query():
        async with factory() as session:
            assert await session.scalar(text("SELECT 1")) == 1, "query did not run"

    def checkout(*_):
        checkouts.append(engine.pool.checkedout())

    with socket.socket() as refused_socket, monkeypatch.context() as patch:
        if placement == "recycled":
            patch.setattr(engine.pool, "_recycle", 0)
        if placement == "pre_ping":
            patch.setattr(engine.sync_engine.dialect, "do_ping", ping)
        refused_socket.bind(("127.0.0.1", 0))
        host, port = refused_socket.getsockname()

        def refuse(dialect, _entry, args, params):
            params.update(host=host, port=port)
            try:
                return dialect.connect(*args, **params)
            except ConnectionRefusedError as error:
                refusals.append(error)
                raise

        event.listen(engine.pool, "checkout", checkout)
        event.listen(engine.sync_engine, "do_connect", refuse, once=True)
        try:
            error = None
            try:
                async with asyncio.timeout(1):
                    await query()
            except (ConnectionRefusedError, ReleaseFailed) as exc:
                error = exc
            count = engine.pool.checkedout()
            assert count == 0 and not checkouts, "a checkout occurred before the refusal"
            [refusal] = refusals
            assert refusal.errno == errno.ECONNREFUSED, (
                "the local socket did not refuse the connection"
            )
        finally:
            event.remove(engine.sync_engine, "do_connect", refuse)
            event.remove(engine.pool, "checkout", checkout)

    if isinstance(error, ReleaseFailed):
        assert_permanent(factory)
        status = "STOPPED"
    else:
        status = "RELEASED"
        async with asyncio.timeout(1):
            await query()
    fresh = await select_fresh(engine)
    record_property("outcome", status)
    record_property(
        "detail",
        f"{type(error).__name__}, checkouts={count}, fresh SELECT 1={fresh}, failed pings={pings}",
    )
    assert bool(pings) == (placement == "pre_ping")
    assert error is refusal, (
        "the attempt stopped even though the refused connection never checked out"
    )


async def test_cancelled_retained_exit_loses_later_close_failure(
    bounded_engine, monkeypatch, record_property
):
    engine = bounded_engine
    factory = protect(async_sessionmaker(engine))
    closing, fail = asyncio.Event(), asyncio.Event()
    fault = CloseFault("after request resumed")
    original_exit = AsyncSession.__aexit__
    retained_exit = inner_close = session = None
    invalidations = []

    async def original(receiver, *triple):
        nonlocal retained_exit
        retained_exit = asyncio.current_task()
        return await original_exit(receiver, *triple)

    async def close(receiver):
        nonlocal inner_close
        assert receiver is session, "unrelated close reached the gate"
        inner_close = asyncio.current_task()
        closing.set()
        await wait(fail)
        raise fault

    def invalidate(*_):
        invalidations.append(engine.pool.checkedout())

    async def run():
        nonlocal session
        async with factory() as session:
            await session.scalar(text("SELECT 1"))

    event.listen(engine.pool, "invalidate", invalidate)
    try:
        with monkeypatch.context() as patch:
            patch.setattr(AsyncSession, "__aexit__", original)
            patch.setattr(AsyncSession, "close", close)
            request = asyncio.create_task(
                observe(engine, factory, run, finished=lambda: fail.is_set())
            )
            try:
                await wait(closing)
                assert retained_exit is not None and retained_exit is not inner_close, (
                    "the library did not start a separate close task"
                )
                assert retained_exit.cancel(), "retained exit already completed"
                result = await join(request)
                assert inner_close is not None and not inner_close.done(), "close already completed"
                assert_permanent(factory)
            finally:
                fail.set()
                if inner_close is not None:
                    with pytest.raises(CloseFault) as raised:
                        await join(inner_close)
                    assert raised.value is fault, "the harness joined a different close failure"
            stranded = engine.pool.checkedout()
    finally:
        event.remove(engine.pool, "invalidate", invalidate)
        if session is not None:
            async with asyncio.timeout(1):
                await session.close()
    record(
        record_property,
        result,
        f"inner close={type(fault).__name__}, after late failure={stranded}, "
        f"pool invalidations={invalidations}, fixture cleanup checkouts={engine.pool.checkedout()}",
    )
    assert (
        result.status == ("ORDINARY" if baseline() else "STOPPED")
        and stranded == 1
        and not invalidations
    ), result.detail


async def test_reset_interrupt_with_secondary_invalidation_error(
    bounded_engine, monkeypatch, record_property
):
    engine = bounded_engine
    factory = protect(async_sessionmaker(engine))
    connection = None
    entered_reset = asyncio.Event()
    parked = asyncio.Event()
    original_rollback = engine.sync_engine.dialect.do_rollback
    delivered = []
    transitions = []
    entries = []

    async def hold():
        entered_reset.set()
        try:
            await wait(parked)
        except asyncio.CancelledError as error:
            delivered.append(error)
            raise

    def reset(dbapi):
        if not entered_reset.is_set():
            await_only(hold())
        else:
            original_rollback(dbapi)

    def capture_entry(_dbapi, entry, error):
        entries.append(entry)
        transitions.append(("library invalidate", error is delivered[0]))

    async def run():
        async with factory() as session:
            await session.scalar(text("SELECT 1"))
            nonlocal connection
            connection = await session.connection()
            raw = await connection.get_raw_connection()
            real_invalidate = raw.invalidate

            def direct():
                transitions.append(("direct", entries[0].dbapi_connection is None, raw.is_valid))
                raise CloseFault("secondary invalidation failure")

            def proxy():
                transitions.append(("proxy", engine.pool.checkedout()))
                real_invalidate()

            patch.setattr(engine.sync_engine.dialect, "do_rollback", reset)
            patch.setattr(connection.sync_connection, "invalidate", direct)
            patch.setattr(raw, "invalidate", proxy)
            await session.commit()

    event.listen(engine.pool, "invalidate", capture_entry, once=True)
    with monkeypatch.context() as patch:
        task = asyncio.create_task(observe(engine, factory, run))
        try:
            await wait(entered_reset)
            assert task.cancel("original reset cancellation")
            result = await join(task)
        finally:
            parked.set()
            event.remove(engine.pool, "invalidate", capture_entry)
    if connection is not None and engine.pool.checkedout():
        await connection.invalidate()
        await connection.close()
    result.record(
        record_property,
        f"same cancellation={result.error is delivered[0]}, transitions={transitions}",
    )
    assert (
        result.status == ("ORDINARY" if baseline() else "STOPPED") and result.error is delivered[0]
    )
    assert transitions == [("library invalidate", True)]


async def test_failed_pool_wait_never_claims_an_attempt_checkout(
    bounded_engine, monkeypatch, record_property
):
    engine = bounded_engine
    factory = protect(async_sessionmaker(engine))
    pool = engine.pool
    acquisitions = []
    waiting = asyncio.Event()
    queue = pool._pool._queue
    get = queue.get

    async def wait_on_queue():
        waiting.set()
        return await get()

    async def query():
        async with factory() as session:
            assert await session.scalar(text("SELECT 1")) == 1

    async def cancel_query():
        try:
            await query()
        except asyncio.CancelledError as error:
            return error
        pytest.fail("the blocked query was not cancelled")

    def checkout(*_):
        acquisitions.append(1)

    async with engine.connect():
        event.listen(pool, "checkout", checkout)
        try:
            with monkeypatch.context() as patch:
                patch.setattr(pool, "_timeout", 0)
                with pytest.raises(PoolTimeout):
                    await query()
                timeout_count = pool.checkedout()
            with monkeypatch.context() as patch:
                patch.setattr(queue, "get", wait_on_queue)
                task = asyncio.create_task(cancel_query())
                await wait(waiting)
                assert task.cancel("pool wait")
                error = await join(task)
                assert error.args == ("pool wait",)
                cancel_count = pool.checkedout()
            assert not acquisitions
        finally:
            event.remove(pool, "checkout", checkout)
    await query()
    assert await select_fresh(engine)
    record_property(
        "detail",
        f"timeout and caller cancellation counts {timeout_count}/1 and {cancel_count}/1; maker usable",
    )
    assert timeout_count == cancel_count == 1 and pool.checkedout() == 0


async def test_checkout_failure_with_broken_internal_checkin(bounded_engine, record_property):
    engine = bounded_engine
    source = async_sessionmaker(engine)
    boundary = ExitStack()
    factory = boundary.enter_context(creation_sessions(source))
    actions, stranded = [], []
    checkout_fault = CloseFault("checkout listener")
    checkin_fault = CloseFault("internal check-in listener")

    def checkout(*_):
        actions.append("checkout")
        raise checkout_fault

    def checkin(dbapi, entry):
        actions.append("internal check-in")
        assert dbapi is None and not entry.in_use
        stranded.append(entry)
        raise checkin_fault

    async def run():
        with boundary:
            async with factory() as session:
                await session.scalar(text("SELECT 1"))
                actions.append("query returned")

    event.listen(engine.pool, "checkout", checkout, once=True)
    event.listen(engine.pool, "checkin", checkin, once=True)
    try:
        result = await observe(engine, factory, run, recover=False)
    finally:
        event.remove(engine.pool, "checkout", checkout)
        event.remove(engine.pool, "checkin", checkin)
        if stranded:
            await retire_stranded_record(engine, stranded[0])
    result.record(
        record_property,
        f"actions={actions}, check-in error by identity={result.error is checkin_fault}",
    )
    assert actions == ["checkout", "internal check-in"]
    assert result.error is checkin_fault


async def test_engine_connect_error_after_checkout(bounded_engine, record_property):
    engine = bounded_engine
    boundary = ExitStack()
    factory = boundary.enter_context(creation_sessions(async_sessionmaker(engine)))
    captured = []
    checkins = []
    fault = CloseFault("engine_connect after checkout")

    def engine_connect(connection):
        captured.append((connection, connection.connection, engine.pool.checkedout()))
        raise fault

    def checkin(*_):
        checkins.append(engine.pool.checkedout())

    async def run():
        with boundary:
            async with factory() as session:
                await session.scalar(text("SELECT 1"))

    event.listen(engine.sync_engine, "engine_connect", engine_connect, once=True)
    event.listen(engine.pool, "checkin", checkin)
    try:
        result = await observe(engine, factory, run, recover=False)
        [(connection, raw, at_hook)] = captured
        at_caller = engine.pool.checkedout()
        checkins_at_caller = checkins[:]
        valid = raw.is_valid and not raw.is_detached
        await greenlet_spawn(connection.close)
        assert engine.pool.checkedout() == 0 and await select_fresh(engine)
    finally:
        event.remove(engine.sync_engine, "engine_connect", engine_connect)
        event.remove(engine.pool, "checkin", checkin)
    result.record(
        record_property,
        f"checkouts hook/caller={at_hook}/{at_caller}, "
        f"check-ins by caller={checkins_at_caller}, proxy still valid and attached={valid}, "
        f"original error preserved={result.error is fault}, captured connection.close returned the slot",
    )
    assert result.error is fault and at_hook == at_caller == 1
    assert valid and not checkins_at_caller
