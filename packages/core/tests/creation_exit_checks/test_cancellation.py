"""Cancellation is observed only after the actual transaction exit and checkin."""

import asyncio

import pytest
from daimon.core.session_exit import ordinary_factory, protect
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncSession, AsyncSessionTransaction, async_sessionmaker
from sqlalchemy.util import await_only

from .evidence import join, select_fresh, wait

pytestmark = pytest.mark.asyncio(loop_scope="session")


class BodyFailure(Exception):
    pass


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
@pytest.mark.parametrize("messages", [("first",), ("first", "second")], ids=["once", "twice"])
@pytest.mark.parametrize(
    ("entry", "phase", "expected_rows", "expected_exits"),
    [
        ("maker_begin", "commit", 1, ("transaction", "session")),
        ("maker_begin", "rollback", 0, ("transaction", "session")),
        ("maker_begin", "close", 1, ("transaction", "session")),
        ("maker_call", "close", 0, ("session",)),
        ("session_begin", "commit", 1, ("transaction",)),
        ("session_begin", "rollback", 0, ("transaction",)),
    ],
)
async def test_cancellation_waits_for_real_exit(
    bounded_engine,
    messages,
    entry,
    phase,
    expected_rows,
    expected_exits,
    monkeypatch,
    record_property,
):
    engine = bounded_engine
    pool = engine.pool
    async with engine.begin() as setup:
        await setup.execute(text("CREATE TABLE IF NOT EXISTS creation_cancel_write (id int)"))
        await setup.execute(text("DELETE FROM creation_cancel_write"))

    factory = protect(async_sessionmaker(engine))
    entered = asyncio.Event()
    proceed = asyncio.Event()
    held_cancelled = asyncio.Event()
    delivered = {message: asyncio.Event() for message in messages}
    interceptions = {}
    holds = []
    calls = []
    observed = []
    body_error = BodyFailure("caller body")
    body_tracebacks = []
    session = None
    original_shield = asyncio.shield
    original_close = AsyncSession.close
    original_session_exit = AsyncSession.__aexit__
    original_transaction_exit = AsyncSessionTransaction.__aexit__

    def note_delivery(error):
        if asyncio.current_task() is caller and error.args:
            message = error.args[0]
            if message in delivered:
                interceptions.setdefault(message, error)
                delivered[message].set()

    async def record_shield(awaitable):
        try:
            return await original_shield(awaitable)
        except asyncio.CancelledError as error:
            note_delivery(error)
            raise

    async def hold():
        holds.append("entered")
        entered.set()
        try:
            await wait(proceed)
        except asyncio.CancelledError as error:
            held_cancelled.set()
            note_delivery(error)
            raise
        holds.append("finished")

    async def close(receiver):
        if receiver is session and phase == "close":
            await hold()
        return await original_close(receiver)

    async def session_exit(receiver, *triple):
        calls.append(("session", triple))
        return await original_session_exit(receiver, *triple)

    async def transaction_exit(receiver, *triple):
        calls.append(("transaction", triple))
        return await original_transaction_exit(receiver, *triple)

    def hold_database_exit(_connection):
        await_only(hold())

    async def body(db):
        await db.execute(text("INSERT INTO creation_cancel_write VALUES (1)"))
        if phase != "close":
            connection = await db.connection()
            event.listen(connection.sync_connection, phase, hold_database_exit, once=True)
        if phase == "rollback" or entry == "maker_call":
            raise body_error

    async def run():
        nonlocal session
        try:
            if entry == "maker_begin":
                async with factory.begin() as session:
                    await body(session)
            elif entry == "maker_call":
                async with factory() as session:
                    await body(session)
            else:
                session = factory()
                async with session.begin():
                    await body(session)
        except asyncio.CancelledError as error:
            note_delivery(error)
            observed.append((error, list(holds), pool.checkedout()))
        finally:
            body_tracebacks.append(body_error.__traceback__)

    with monkeypatch.context() as patch:
        patch.setattr(asyncio, "shield", record_shield)
        patch.setattr(AsyncSession, "close", close)
        patch.setattr(AsyncSession, "__aexit__", session_exit)
        patch.setattr(AsyncSessionTransaction, "__aexit__", transaction_exit)
        caller = asyncio.create_task(run())
        try:
            await wait(entered)
            for message in messages:
                assert caller.cancel(message)
                await wait(delivered[message])
                assert not held_cancelled.is_set(), (
                    "the caller interrupted the actual database exit"
                )
                assert not caller.done(), "cancellation escaped before the held exit finished"
                assert not observed
        finally:
            proceed.set()
            await join(caller)

    try:
        assert len(observed) == 1
        error, completed, checkedout = observed[0]
        assert error is interceptions["first"]
        assert error.args == ("first",)
        assert completed == ["entered", "finished"]
        assert checkedout == 0
        assert ordinary_factory(factory) is not factory
        assert await select_fresh(engine)
        record_property("outcome", "RELEASED")
        record_property(
            "detail",
            f"Exit completed with zero checkouts, fresh SELECT 1, the first cancellation by identity and {expected_rows} committed rows",
        )
        assert tuple(label for label, _ in calls) == expected_exits
        for _, (kind, error, traceback) in calls:
            if phase == "rollback" or entry == "maker_call":
                assert kind is BodyFailure
                assert error is body_error
                assert traceback is body_tracebacks[0]
            else:
                assert (kind, error, traceback) == (None, None, None)
        async with engine.connect() as observer:
            assert (
                await observer.scalar(text("SELECT count(*) FROM creation_cancel_write"))
                == expected_rows
            )
    finally:
        if session is not None:
            await session.close()
