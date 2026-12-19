"""Exit faults on a bounded PostgreSQL pool, including the preparation lock."""

import asyncio
import os
import subprocess
import sys
import uuid
from contextlib import ExitStack

import pytest
from daimon.core.session_exit import (
    ReleaseFailed,
    creation_sessions,
    finish_door_recovery,
    on_engine,
    ordinary_factory,
    protect,
    release_failed,
)
from daimon.core.session_preparation_stages import lock_preparation
from daimon.testing.db import sibling_nullpool_engine
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    AsyncSessionTransaction,
    async_sessionmaker,
)
from sqlalchemy.util import await_only

from .evidence import (
    assert_permanent,
    baseline,
    join,
    observe,
    retire_stranded_record,
    select_fresh,
)

pytestmark = pytest.mark.asyncio(loop_scope="session")


class ExitFault(Exception):
    pass


class BodyFault(Exception):
    pass


@pytest.mark.parametrize("bounded_engine", [1, 2], indirect=True)
@pytest.mark.parametrize(
    "mode",
    [
        "commit_alive",
        "commit_terminated",
        "rollback",
        "close_detached",
        "close_after_checkin",
        "deferred_constraint",
        "noop_invalidate",
        "close_still_tracked",
    ],
)
async def test_successful_invalidation_establishes_pool_release(
    bounded_engine, db_schema, mode, monkeypatch, record_property
):
    await run_fault(bounded_engine, db_schema, mode, monkeypatch, record_property)


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
async def test_owned_connection_invalidate_is_noop(
    bounded_engine, db_schema, monkeypatch, record_property
):
    await run_fault(
        bounded_engine, db_schema, "noop_connection_invalidate", monkeypatch, record_property
    )


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
async def test_checkin_listener_failure_never_proves_return(
    bounded_engine, db_schema, monkeypatch, record_property
):
    await run_fault(bounded_engine, db_schema, "checkin", monkeypatch, record_property)


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
async def test_automatic_invalidation_does_not_reconnect(
    bounded_engine, db_schema, monkeypatch, record_property
):
    await run_fault(
        bounded_engine, db_schema, "automatic_invalidation", monkeypatch, record_property
    )


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
async def test_backend_terminated_mid_attempt(
    bounded_engine, db_schema, monkeypatch, record_property
):
    await run_fault(bounded_engine, db_schema, "terminated_mid_body", monkeypatch, record_property)


async def run_fault(engine, db_schema, mode, monkeypatch, record_property):
    pool = engine.pool
    observer = sibling_nullpool_engine(engine)
    source = async_sessionmaker(engine)
    boundary = ExitStack()
    factory = boundary.enter_context(creation_sessions(source))
    holder = AsyncSession(engine) if pool.size() == 2 else None
    reserved = int(holder is not None)
    connection = None
    exits = []
    invocations = []
    acquisitions = []
    first_fault = []
    statement_errors = []
    orphaned = []
    body_fault = BodyFault("rollback body")
    fault = ExitFault(mode)
    bare = mode in {"noop_invalidate", "close_still_tracked", "automatic_invalidation"}
    original_invalidate = AsyncSession.invalidate
    original_close = AsyncSession.close
    original_session_exit = AsyncSession.__aexit__
    original_transaction_exit = AsyncSessionTransaction.__aexit__

    async def invalidate(session):
        invocations.append("session")
        if mode != "noop_invalidate":
            await original_invalidate(session)

    async def observe_exit(original, receiver, triple):
        try:
            await original(receiver, *triple)
        except BaseException as error:
            exits.append(error)
            raise

    async def transaction_exit(receiver, *triple):
        return await observe_exit(original_transaction_exit, receiver, triple)

    async def session_exit(receiver, *triple):
        return await observe_exit(original_session_exit, receiver, triple)

    def fail(_):
        first_fault.append((mode, pool.checkedout()))
        raise fault

    def fail_close():
        first_fault.append(("connection close", pool.checkedout()))
        assert not session.in_transaction(), "fault must follow ORM root detachment"
        assert pool.checkedout() == reserved + 1
        raise fault

    def fail_after_checkin(_session, _transaction):
        assert pool.checkedout() == reserved
        fail(None)

    def fail_checkin(_connection, entry):
        assert not entry.in_use
        orphaned.append(entry)
        fail(None)

    async def fail_session_close(receiver):
        if receiver is session:
            fail(None)
        await original_close(receiver)

    def noop_direct_invalidate(*args, **kwargs):
        invocations.append("connection no-op")

    def checkout(*args):
        acquisitions.append("checkout")

    async def run():
        nonlocal connection, session
        with boundary:
            async with factory() if bare else factory.begin() as session:
                if mode == "deferred_constraint":
                    await session.execute(
                        text(
                            "CREATE TEMP TABLE creation_deferred (id int UNIQUE "
                            "DEFERRABLE INITIALLY DEFERRED) ON COMMIT DROP"
                        )
                    )
                    await session.execute(text("INSERT INTO creation_deferred VALUES (1), (1)"))
                pid = await session.scalar(text("SELECT pg_backend_pid()"))
                connection = await session.connection()
                assert pool.checkedout() == reserved + 1
                if mode in {"commit_alive", "rollback"}:
                    event.listen(connection.sync_connection, mode.split("_")[0], fail, once=True)
                    if mode == "rollback":
                        raise body_fault
                elif mode in {"commit_terminated", "terminated_mid_body", "automatic_invalidation"}:
                    async with observer.connect() as control:
                        assert (
                            await control.scalar(
                                text("SELECT pg_terminate_backend(:pid, 1000)"), {"pid": pid}
                            )
                            is True
                        )
                    if mode != "commit_terminated":
                        try:
                            await session.scalar(text("SELECT 1"))
                        except DBAPIError as error:
                            statement_errors.append(
                                (error, len(acquisitions) - initial_acquisitions)
                            )
                            raise
                elif mode in {"close_detached", "noop_connection_invalidate"}:
                    patch.setattr(connection.sync_connection, "close", fail_close)
                    if mode == "noop_connection_invalidate":
                        patch.setattr(
                            connection.sync_connection, "invalidate", noop_direct_invalidate
                        )
                elif mode == "close_after_checkin":
                    event.listen(
                        session.sync_session, "after_transaction_end", fail_after_checkin, once=True
                    )
                elif mode == "checkin":
                    event.listen(pool, "checkin", fail_checkin, once=True)

    session = None
    event.listen(pool, "checkout", checkout)
    try:
        if holder is not None:
            async with asyncio.timeout(2):
                await lock_preparation(
                    holder,
                    tenant_id=uuid.UUID(int=1),
                    platform="example",
                    thread_id=f"{db_schema}:thread-1",
                    account_id=uuid.UUID(int=2),
                )
            assert pool.checkedout() == reserved
        initial_acquisitions = len(acquisitions)
        with monkeypatch.context() as patch:
            patch.setattr(AsyncSession, "invalidate", invalidate)
            patch.setattr(AsyncSession, "__aexit__", session_exit)
            patch.setattr(AsyncSessionTransaction, "__aexit__", transaction_exit)
            if bare and mode != "automatic_invalidation":
                patch.setattr(AsyncSession, "close", fail_session_close)
            result = await observe(engine, factory, run, reserved=reserved)
        product_acquisitions = len(acquisitions) - initial_acquisitions
        if result.status == "STOPPED":
            assert_permanent(factory)
        if connection is not None and not connection.closed:
            async with asyncio.timeout(2):
                await connection.close()
        settled = pool.checkedout()
        fresh_after = await select_fresh(engine)
        result.record(
            record_property,
            f"faults={first_fault}, exits={[type(error).__name__ for error in exits]}, "
            f"invalidation calls={invocations}, checkouts including measurement={product_acquisitions}, "
            f"after fixture connection close count={settled}/{reserved}, fresh={fresh_after}",
        )

        if mode == "rollback" and not baseline():
            assert result.error is body_fault
        if mode not in {"terminated_mid_body", "automatic_invalidation"}:
            assert exits, "the instrumented exit must have raised"
        if mode in {"commit_terminated", "terminated_mid_body", "automatic_invalidation"}:
            errors = [*exits, result.error]
            assert any(
                isinstance(error, DBAPIError) and error.connection_invalidated for error in errors
            )
        elif mode == "deferred_constraint":
            assert any(
                isinstance(error, IntegrityError) and error.orig.sqlstate == "23505"
                for error in exits
            )
        elif not baseline() and mode != "rollback":
            assert result.error is fault
        if mode in {"automatic_invalidation", "terminated_mid_body"}:
            assert statement_errors == [(result.error, 1)], "statement reconnected or error changed"
            assert isinstance(result.error, DBAPIError) and result.error.connection_invalidated
            assert not exits
            assert result.status == ("ORDINARY" if baseline() else "RELEASED")
            assert release_failed(factory) is False
            assert ordinary_factory(factory) is source
            async with ordinary_factory(factory).begin() as recovery:
                assert await recovery.scalar(text("SELECT 1")) == 1
        if mode == "checkin":
            assert result.status == ("ORDINARY" if baseline() else "STOPPED")
            assert product_acquisitions == 1, "no replacement slot after the checkin listener fault"
        if mode == "noop_connection_invalidate":
            assert result.status == ("ORDINARY" if baseline() else "STOPPED")
    finally:
        if connection is not None and not connection.closed:
            async with asyncio.timeout(2):
                await connection.close()
        if holder is not None:
            async with asyncio.timeout(2):
                await holder.close()
        await observer.dispose()
        event.remove(pool, "checkout", checkout)
        if orphaned:
            record_property("reclaim", await retire_stranded_record(engine, orphaned[0]))


async def guarded_query(factory):
    async with asyncio.timeout(1), factory() as session:
        assert await session.scalar(text("SELECT 1")) == 1


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
async def test_class_observer_survives_pool_identity_reuse(bounded_engine, record_property):
    engine = bounded_engine
    original = engine.pool
    factory = protect(async_sessionmaker(engine))
    await guarded_query(factory)
    assert original.checkedout() == 0
    await engine.dispose()
    await guarded_query(factory)
    assert engine.pool is not original and engine.pool.checkedout() == 0
    record_property("detail", "queries before and after disposal; both caller counts 0")


async def test_existing_and_future_pools_observe_same_class_callback(db_preflight, record_property):
    # A fresh interpreter is needed because the enclosing suite imports session_exit at collection.
    program = """
import asyncio
import os
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import Pool

def engine():
    return create_async_engine(os.environ["DAIMON_DATABASE__TEST_URL"], pool_size=1, max_overflow=0)

before = engine()
registrations = []
listen = event.listen
def spy(target, name, callback, *args, **kwargs):
    if target is Pool and name == "checkout":
        registrations.append(callback.__name__)
    return listen(target, name, callback, *args, **kwargs)
event.listen = spy
from daimon.core.session_exit import protect
after = engine()

async def main():
    for source in (before, after):
        factory = protect(async_sessionmaker(source))
        for _ in range(4):
            async with factory() as session:
                assert await session.scalar(text("SELECT 1")) == 1
            assert source.pool.checkedout() == 0
            await source.dispose()
    assert registrations == []
asyncio.run(main())
"""
    completed = subprocess.run(
        [sys.executable, "-c", program],
        env={**os.environ, "DAIMON_DATABASE__TEST_URL": db_preflight.url},
        capture_output=True,
        timeout=4,
        check=False,
    )
    assert completed.returncode == 0, "fresh interpreter failed its pool observations"
    record_property("detail", "zero product registrations, eight queries, caller counts 0")


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
async def test_same_task_reentrant_checkout_keeps_outer_proxy(
    bounded_engine, db_engine, monkeypatch, record_property
):
    engine = bounded_engine
    factory = protect(async_sessionmaker(engine))
    nested = []
    invalidated = []
    fault = ExitFault("outer close")

    def connect(_):
        with db_engine.sync_engine.connect() as other:
            nested.append(other.connection)
            assert other.scalar(text("SELECT 1")) == 1

    def fail():
        raise fault

    def invalidate_outer(*_):
        invalidated.append("outer")

    def invalidate_nested(*_):
        invalidated.append("nested")

    connection = None

    async def run():
        nonlocal connection
        async with factory() as session:
            await session.scalar(text("SELECT 1"))
            connection = await session.connection()
            patch.setattr(connection.sync_connection, "close", fail)

    reserved = db_engine.pool.checkedout()
    with monkeypatch.context() as patch:
        event.listen(engine.sync_engine, "engine_connect", connect, once=True)
        event.listen(engine.pool, "invalidate", invalidate_outer)
        event.listen(db_engine.pool, "invalidate", invalidate_nested)
        try:
            result = await observe(engine, factory, run, recover=False)
        finally:
            event.remove(engine.sync_engine, "engine_connect", connect)
            event.remove(engine.pool, "invalidate", invalidate_outer)
            event.remove(db_engine.pool, "invalidate", invalidate_nested)
    if connection is not None:
        await connection.close()
    result.record(record_property, f"nested={len(nested)}, invalidations={invalidated}")
    assert result.status == ("ORDINARY" if baseline() else "STOPPED")
    if baseline():
        assert result.error is fault
    assert len(nested) == 1 and not invalidated
    assert nested[0].is_detached and db_engine.pool.checkedout() == reserved


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
async def test_child_task_does_not_enter_parent_capture(bounded_engine, db_engine, record_property):
    engine = bounded_engine
    factory = protect(async_sessionmaker(engine))
    children = []

    async def child_query():
        async with db_engine.connect() as connection:
            assert await connection.scalar(text("SELECT 1")) == 1

    def checkout(*_):
        task = asyncio.create_task(child_query())
        children.append(task)
        await_only(join(task))

    event.listen(engine.pool, "checkout", checkout, once=True)
    reserved = db_engine.pool.checkedout()
    try:
        result = await observe(engine, factory, lambda: guarded_query(factory), recover=False)
    finally:
        event.remove(engine.pool, "checkout", checkout)
    result.record(
        record_property,
        f"children={len(children)}, child pool delta={db_engine.pool.checkedout() - reserved}",
    )
    assert result.status == ("ORDINARY" if baseline() else "RELEASED") and result.error is None
    assert len(children) == 1 and children[0].done()
    assert db_engine.pool.checkedout() == reserved


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
async def test_failed_checkin_cannot_be_repaired_by_invalidating_again(
    bounded_engine, monkeypatch, record_property
):
    engine = bounded_engine
    factory = protect(async_sessionmaker(engine))
    clone = on_engine(factory, engine)
    entries = []
    calls = []
    fault = ExitFault("check-in before queue return")

    def fail_checkin(_dbapi, entry):
        assert not entry.in_use and engine.pool.checkedout() == 1
        entries.append(entry)
        raise fault

    def invalidate():
        calls.append("invalidate")
        raise AssertionError("invalidated after check-in had already begun")

    async def run():
        async with factory() as session:
            await session.scalar(text("SELECT 1"))
            connection = await session.connection()
            raw = await connection.get_raw_connection()
            monkeypatch.setattr(connection.sync_connection, "invalidate", invalidate)
            monkeypatch.setattr(raw, "invalidate", invalidate)
            event.listen(engine.pool, "checkin", fail_checkin, once=True)

    result = await observe(engine, factory, run)
    if entries:
        event.remove(engine.pool, "checkin", fail_checkin)
        await retire_stranded_record(engine, entries[0])
    result.record(
        record_property, f"broken check-ins={len(entries)}, subsequent invalidations={calls}"
    )
    assert (
        result.status == ("ORDINARY" if baseline() else "STOPPED")
        and len(entries) == 1
        and not calls
    )
    assert_permanent(factory, clone)


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
async def test_connection_and_proxy_invalidation_both_fail(
    bounded_engine, monkeypatch, record_property
):
    engine = bounded_engine
    source = async_sessionmaker(engine)
    boundary = ExitStack()
    factory = boundary.enter_context(creation_sessions(source))
    clone = on_engine(factory, engine)
    calls = []
    handles = []
    fault = ExitFault("original close")

    def fail(name):
        def operation(*_, **__):
            calls.append(name)
            if name == "close":
                raise fault
            raise ExitFault(name)

        return operation

    async def run():
        with boundary:
            async with factory() as session:
                await session.scalar(text("SELECT 1"))
                connection = await session.connection()
                raw = await connection.get_raw_connection()
                handles.extend((connection, raw))
                patch.setattr(connection.sync_connection, "close", fail("close"))
                patch.setattr(
                    connection.sync_connection, "invalidate", fail("connection.invalidate")
                )
                patch.setattr(raw, "invalidate", fail("proxy.invalidate"))

    async def forbidden():
        pytest.fail("recovery started after permanent release failure")

    with monkeypatch.context() as patch:
        result = await observe(engine, factory, run, recover=False)
        connection, raw = handles
        count = engine.pool.checkedout()
        state = raw.is_valid, raw.is_detached
        assert_permanent(factory, clone)
        if not baseline():
            with pytest.raises(ReleaseFailed):
                await finish_door_recovery(factory, forbidden)
        assert not await select_fresh(engine)
    await connection.close()
    assert await select_fresh(engine)
    result.record(
        record_property,
        f"actual guarded maker stopped, reachable proxy valid/detached={state}, "
        f"operations={calls}, checkouts={count}, same original error={result.error is fault}",
    )
    assert (
        result.status == ("ORDINARY" if baseline() else "STOPPED")
        and result.error is fault
        and count == 1
    )
    assert (fault.__cause__ is None) if baseline() else isinstance(fault.__cause__, ReleaseFailed)
    assert calls == ["close"]
