"""Inject at task and driver boundaries shared by both implementations."""

import asyncio

import pytest
from daimon.core.session_exit import finish_door_recovery, on_engine, protect
from daimon.testing.db import sibling_nullpool_engine
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncSession, AsyncSessionTransaction, async_sessionmaker
from sqlalchemy.util import await_only

from .evidence import assert_permanent, baseline, join, observe, select_fresh, wait

pytestmark = [
    pytest.mark.asyncio(loop_scope="session"),
    pytest.mark.parametrize("bounded_engine", [1], indirect=True),
]


class CloseFault(Exception):
    pass


@pytest.mark.parametrize("interrupt", [KeyboardInterrupt, SystemExit])
async def test_interrupt_during_drain_waits_for_exit(
    bounded_engine, interrupt, monkeypatch, record_property
):
    engine = bounded_engine
    factory = protect(async_sessionmaker(engine))
    initial = interrupt("first")
    entered, finish, intercepted = (asyncio.Event() for _ in range(3))
    original_close = AsyncSession.close
    original_shield = asyncio.shield
    closed = False
    caller = None

    async def close(session):
        nonlocal closed
        entered.set()
        await wait(finish)
        await original_close(session)
        closed = True

    async def shield(awaitable):
        if asyncio.current_task() is caller and not intercepted.is_set():
            await wait(entered)
            intercepted.set()
            raise initial
        return await original_shield(awaitable)

    async def run():
        async with factory() as session:
            await session.scalar(text("SELECT 1"))

    with monkeypatch.context() as patch:
        patch.setattr(AsyncSession, "close", close)
        patch.setattr(asyncio, "shield", shield)
        caller = asyncio.create_task(observe(engine, factory, run, finished=lambda: closed))
        try:
            await wait(intercepted)
            assert not caller.done(), "the interrupt escaped the held close"
            assert engine.pool.checkedout() == 1
        finally:
            finish.set()
            result = await join(caller)
    result.record(record_property)
    assert result.error is initial
    assert closed and result.status == ("ORDINARY" if baseline() else "RELEASED")


async def test_retained_exit_cancelled_before_start(bounded_engine, monkeypatch, record_property):
    engine = bounded_engine
    factory = protect(async_sessionmaker(engine))
    clone = on_engine(factory, engine)
    original_create = asyncio.create_task
    original_exit = AsyncSession.__aexit__
    cancel_next = False
    exits = []
    session = None

    def create(coro, *args, **kwargs):
        nonlocal cancel_next
        task = original_create(coro, *args, **kwargs)
        if cancel_next and asyncio.current_task() is caller:
            cancel_next = False
            task.cancel("before first instruction")
        return task

    async def session_exit(receiver, *triple):
        exits.append(receiver)
        await original_exit(receiver, *triple)

    async def run():
        nonlocal cancel_next, session
        async with factory() as session:
            await session.scalar(text("SELECT 1"))
            cancel_next = True

    caller = asyncio.current_task()
    try:
        with monkeypatch.context() as patch:
            patch.setattr(asyncio, "create_task", create)
            patch.setattr(AsyncSession, "__aexit__", session_exit)
            result = await observe(engine, factory, run, finished=lambda: bool(exits))
        assert len(exits) == int(baseline())
        assert_permanent(factory, clone)
    finally:
        if session is not None:
            async with asyncio.timeout(2):
                await session.close()
    result.record(
        record_property,
        f"original exits={len(exits)}, fixture close count={engine.pool.checkedout()}",
    )
    assert result.status == ("ORDINARY" if baseline() else "STOPPED")


async def test_exit_child_cancelled_while_closing(bounded_engine, monkeypatch, record_property):
    engine = bounded_engine
    factory = protect(async_sessionmaker(engine))
    original_exit = AsyncSession.__aexit__
    original_close = AsyncSession.close
    original_invalidate = AsyncSession.invalidate
    closing, finish, resumed = (asyncio.Event() for _ in range(3))
    retained_exit = None
    inner_close = None
    invalidations = []
    closed = False

    async def session_exit(session, *triple):
        nonlocal retained_exit
        retained_exit = asyncio.current_task()
        return await original_exit(session, *triple)

    async def close(session):
        nonlocal closed, inner_close
        inner_close = asyncio.current_task()
        closing.set()
        await wait(finish)
        await original_close(session)
        closed = True

    async def invalidate(session):
        invalidations.append(closed)
        await original_invalidate(session)

    async def run():
        async with factory() as session:
            await session.scalar(text("SELECT 1"))

    async def caller():
        result = await observe(engine, factory, run, finished=lambda: closed)
        resumed.set()
        return result

    with monkeypatch.context() as patch:
        patch.setattr(AsyncSession, "__aexit__", session_exit)
        patch.setattr(AsyncSession, "close", close)
        patch.setattr(AsyncSession, "invalidate", invalidate)
        request = asyncio.create_task(caller())
        try:
            await wait(closing)
            assert retained_exit is not None and inner_close is not None
            assert retained_exit is not inner_close
            assert retained_exit.cancel("during SQLAlchemy shielded close")
            await wait(resumed)
            result = await join(request)
            detached_before_release = not closed and not inner_close.done()
            assert_permanent(factory)
        finally:
            finish.set()
            if inner_close is not None:
                await join(inner_close)
            await join(request)
    result.record(
        record_property,
        f"original close still running at caller={detached_before_release}, "
        f"invalidations while held={invalidations}, only harness joined close, "
        f"final count={engine.pool.checkedout()}, fresh={await select_fresh(engine)}",
    )
    assert result.status == ("ORDINARY" if baseline() else "STOPPED")
    assert not invalidations
    assert closed


async def test_failed_close_direct_invalidation_paused(
    bounded_engine, monkeypatch, record_property
):
    engine = bounded_engine
    factory = protect(async_sessionmaker(engine))
    connection = None
    invalidations = []
    fault = CloseFault("before check-in")

    def close():
        raise fault

    def invalidate(*_args, **_kwargs):
        invalidations.append("direct invalidation")
        pytest.fail("the retired direct-invalidation gate was reached")

    async def run():
        nonlocal connection
        async with factory.begin() as session:
            await session.scalar(text("SELECT 1"))
            connection = await session.connection()
            patch.setattr(connection.sync_connection, "close", close)
            patch.setattr(connection.sync_connection, "invalidate", invalidate)

    try:
        with monkeypatch.context() as patch:
            result = await observe(engine, factory, run)
    finally:
        if connection is not None and not connection.closed:
            await connection.close()
    result.record(
        record_property,
        f"direct invalidations={invalidations}, fixture close count={engine.pool.checkedout()}",
    )
    assert result.status == ("ORDINARY" if baseline() else "STOPPED")
    assert not invalidations


@pytest.mark.parametrize("phase", ["checkout", "begin"])
async def test_cancel_during_checkout_and_begin(
    bounded_engine, phase, monkeypatch, record_property
):
    engine = bounded_engine
    factory = protect(async_sessionmaker(engine))
    reached = asyncio.Event()
    release = asyncio.Event()
    entry_error = []
    session = None
    original_start = AsyncSessionTransaction.start

    async def hold():
        reached.set()
        try:
            await wait(release)
        except asyncio.CancelledError as error:
            entry_error.append(error)
            raise

    def checkout(*args):
        await_only(hold())

    async def start(transaction, is_ctxmanager=False):
        nonlocal session
        result = await original_start(transaction, is_ctxmanager)
        session = transaction.session
        await session.scalar(text("SELECT 1"))
        await hold()
        return result

    async def run():
        async with factory.begin() as db:
            await db.scalar(text("SELECT 1"))

    try:
        with monkeypatch.context() as patch:
            if phase == "checkout":
                event.listen(engine.pool, "checkout", checkout, once=True)
            else:
                patch.setattr(AsyncSessionTransaction, "start", start)
            request = asyncio.create_task(observe(engine, factory, run))
            try:
                await wait(reached)
                assert request.cancel("entry")
            finally:
                release.set()
                result = await join(request)
    finally:
        if session is not None:
            async with asyncio.timeout(2):
                await session.close()
    result.record(record_property, f"fixture close count={engine.pool.checkedout()}")
    assert result.error is entry_error[0]


@pytest.mark.parametrize("phase", ["body", "commit", "explicit_commit"])
async def test_request_cancelled_in_flight(bounded_engine, phase, monkeypatch, record_property):
    engine = bounded_engine
    factory = protect(async_sessionmaker(engine))
    observer = sibling_nullpool_engine(engine)
    reached, finish = asyncio.Event(), asyncio.Event()
    original_shield = asyncio.shield
    caught = []
    request = None
    body_cancel = []
    explicit_cancelled = asyncio.Event()

    async def shield(awaitable):
        try:
            return await original_shield(awaitable)
        except asyncio.CancelledError as error:
            if asyncio.current_task() is request:
                caught.append(error)
            raise

    async def run():
        async with factory.begin() as session:
            await session.execute(text("INSERT INTO creation_inflight VALUES (1)"))
            if phase == "body":
                reached.set()
                try:
                    await wait(finish)
                except asyncio.CancelledError as error:
                    body_cancel.append(error)
                    raise
            else:
                connection = await session.connection()
                raw = await connection.get_raw_connection()
                # asyncpg writes the query before awaiting its response. The
                # deferred trigger keeps PostgreSQL's commit blocked on a lock.
                transport = raw.driver_connection._transport
                original_write = transport.write

                def write(data):
                    original_write(data)
                    if b"COMMIT;" in bytes(data):
                        reached.set()

                monkeypatch.setattr(transport, "write", write)
                if phase == "explicit_commit":
                    try:
                        await session.commit()
                    except asyncio.CancelledError as error:
                        body_cancel.append(error)
                        explicit_cancelled.set()
                        raise

    lock = text("SELECT pg_advisory_lock(hashtextextended(current_schema(), 918))")
    unlock = text("SELECT pg_advisory_unlock(hashtextextended(current_schema(), 918))")
    async with asyncio.timeout(2), engine.begin() as setup:
        await setup.execute(text("CREATE TABLE IF NOT EXISTS creation_inflight (id int)"))
        await setup.execute(text("DELETE FROM creation_inflight"))
        await setup.execute(
            text("""
            CREATE OR REPLACE FUNCTION creation_hold_commit() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM pg_advisory_xact_lock(hashtextextended(current_schema(), 918));
                RETURN NEW;
            END $$;
        """)
        )
        await setup.execute(
            text("DROP TRIGGER IF EXISTS creation_hold_commit ON creation_inflight")
        )
        await setup.execute(
            text("""
            CREATE CONSTRAINT TRIGGER creation_hold_commit AFTER INSERT ON creation_inflight
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION creation_hold_commit();
        """)
        )
    try:
        async with asyncio.timeout(2), observer.connect() as control:
            if phase != "body":
                await control.execute(lock)
            monkeypatch.setattr(asyncio, "shield", shield)
            request = asyncio.create_task(observe(engine, factory, run))
            try:
                await wait(reached)
                assert engine.pool.checkedout() == 1
                assert request.cancel("request")
                if phase == "explicit_commit":
                    await wait(explicit_cancelled)
            finally:
                if phase != "body":
                    assert await control.scalar(unlock) is True
                finish.set()
                result = await join(request)
        async with asyncio.timeout(2), engine.connect() as connection:
            rows = await connection.scalar(text("SELECT count(*) FROM creation_inflight"))
    finally:
        await observer.dispose()
    result.record(record_property, f"committed rows={rows}")
    if phase == "commit":
        assert rows == 1 and result.error is caught[0]
    elif phase == "body":
        assert rows == 0 and result.error is body_cancel[0]
    else:
        assert result.error is body_cancel[0]


async def test_cancelled_inner_close_is_distinct_from_cancelled_waiter(
    bounded_engine, monkeypatch, record_property
):
    engine = bounded_engine
    factory = protect(async_sessionmaker(engine))
    entered = asyncio.Event()
    parked = asyncio.Event()
    subject = waiter = inner = None
    cancelled, waiter_errors = [], []
    original_close, original_exit = AsyncSession.close, AsyncSession.__aexit__

    async def close(session):
        nonlocal inner
        assert session is subject
        inner = asyncio.current_task()
        entered.set()
        try:
            await wait(parked)
        except asyncio.CancelledError as error:
            cancelled.append(error)
            raise
        await original_close(session)

    async def exit_session(session, *triple):
        nonlocal waiter
        waiter = asyncio.current_task()
        try:
            return await original_exit(session, *triple)
        except asyncio.CancelledError as error:
            waiter_errors.append(error)
            raise

    async def run():
        nonlocal subject
        async with factory() as subject:
            await subject.scalar(text("SELECT 1"))

    with monkeypatch.context() as patch:
        patch.setattr(AsyncSession, "close", close)
        patch.setattr(AsyncSession, "__aexit__", exit_session)
        request = asyncio.create_task(
            observe(engine, factory, run, finished=lambda: inner is not None and inner.done())
        )
        try:
            await wait(entered)
            assert inner is not None and waiter is not inner
            assert inner.cancel("library close") and not waiter.cancelling()
            result = await join(request)
        finally:
            parked.set()
    await original_close(subject)
    result.record(
        record_property,
        f"inner cancelled={inner.cancelled()}, caller matches inner={result.error is cancelled[0]}, "
        f"caller matches waiter={result.error is waiter_errors[0]}, waiter cancelling={waiter.cancelling()}",
    )
    assert result.status == ("ORDINARY" if baseline() else "STOPPED")
    assert inner.cancelled() and not waiter.cancelling() and result.error is waiter_errors[0]


async def test_prestart_cancel_during_recovery(bounded_engine, monkeypatch, record_property):
    engine = bounded_engine
    factory = protect(async_sessionmaker(engine))
    caller_cancel = asyncio.CancelledError("original caller cancellation")
    original_create = asyncio.create_task
    cancelled = []
    invoked = []

    def create(coro, *args, **kwargs):
        task = original_create(coro, *args, **kwargs)
        if (
            asyncio.current_task() is caller
            and coro.cr_code.co_qualname == "_finish.<locals>.observe"
        ):
            assert task.cancel("before recovery started")
            cancelled.append(task)
        return task

    async def recovery():
        invoked.append("recovery")
        async with factory() as session:
            assert await session.scalar(text("SELECT 1")) == 1

    async def run():
        try:
            raise caller_cancel
        except asyncio.CancelledError:
            await finish_door_recovery(factory, recovery)
            raise

    caller = asyncio.current_task()
    with monkeypatch.context() as patch:
        patch.setattr(asyncio, "create_task", create)
        result = await observe(engine, factory, run)
    result.record(
        record_property,
        f"same caller cancellation={result.error is caller_cancel}, invoked={invoked}",
    )
    assert (
        result.status == ("ORDINARY" if baseline() else "STOPPED") and result.error is caller_cancel
    )
    if baseline():
        assert not cancelled and invoked == ["recovery"]
    else:
        assert len(cancelled) == 1 and cancelled[0].cancelled() and not invoked
