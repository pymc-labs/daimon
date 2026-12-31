"""Tests for daimon.testing.db: the per-worker schema fixture graph.

These tests require an external Postgres instance with a migrated daimon_test
database. Set DAIMON_DATABASE__TEST_URL=postgresql+asyncpg://... before running.
"""

from __future__ import annotations

import asyncio
import os
import re
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any

import asyncpg  # pyright: ignore[reportMissingTypeStubs]
import pytest
from daimon.core import agent_identity
from daimon.core._models import Base
from daimon.core.turn.helper_sessions import HELPER_SESSIONS
from daimon.core.turn.openai_late_usage import LATE_USAGE, LateUsage
from daimon.testing import db as db_fixtures
from daimon.testing.db import (
    _WORKER_ENGINES,  # pyright: ignore[reportPrivateUsage]
    DatabasePreflight,
    _assert_committing_pool_clean,  # pyright: ignore[reportPrivateUsage]
    _create_schema_with_tables,  # pyright: ignore[reportPrivateUsage]
    _drain_background_tasks,  # pyright: ignore[reportPrivateUsage]
    _drop_schema,  # pyright: ignore[reportPrivateUsage]
    _forget_touched_connections,  # pyright: ignore[reportPrivateUsage]
    _fresh_schema_session,  # pyright: ignore[reportPrivateUsage]
    _raise_on_leaked_transactions,  # pyright: ignore[reportPrivateUsage]
    _ready_ddl_schema,  # pyright: ignore[reportPrivateUsage]
    _require_test_dsn,  # pyright: ignore[reportPrivateUsage]
    _schema_fingerprint,  # pyright: ignore[reportPrivateUsage]
    build_test_engine,
    sweep_orphan_schemas,
    truncate_all,
    wipe_schema,
)
from daimon.testing.factories import make_tenant
from daimon.testing.watch_fixtures import install_poll_ports
from sqlalchemy import event, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    AsyncSessionTransaction,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.ext.asyncio import session as async_session_module
from sqlalchemy.pool import ConnectionPoolEntry, NullPool, QueuePool

# A pid past this host's pid_max (4194304 on Linux) can never be alive.
_DEAD_PID = 4194304


async def test_package_drains_continue_after_one_fails(
    db_clean: None, db_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    ran: list[str] = []
    close_started = asyncio.Event()
    release_close = asyncio.Event()
    session = AsyncSession(db_engine)
    await session.execute(text("SELECT 1"))
    original_spawn = async_session_module.greenlet_spawn

    async def delayed_spawn(fn: Any, *args: Any, **kwargs: Any) -> Any:
        if fn == session.sync_session.close:
            close_started.set()
            await release_close.wait()
        return await original_spawn(fn, *args, **kwargs)

    monkeypatch.setattr(async_session_module, "greenlet_spawn", delayed_spawn)
    exit_task = asyncio.create_task(session.close())
    await close_started.wait()

    async def failing() -> None:
        ran.append("failing")
        raise RuntimeError("first drain failed")

    async def following() -> None:
        ran.append("following")

    db_fixtures.add_background_drain(failing)
    db_fixtures.add_background_drain(following)
    drain_task = asyncio.create_task(_drain_background_tasks())
    marker = asyncio.Event()
    asyncio.get_running_loop().call_soon(marker.set)
    try:
        await marker.wait()
        assert not drain_task.done(), "cleanup must await the SQLAlchemy exit after a drain error"
        assert ran == ["failing", "following"]
    finally:
        release_close.set()
        await exit_task
        result = await asyncio.gather(drain_task, return_exceptions=True)
        db_fixtures._PACKAGE_DRAINS.remove(failing)  # pyright: ignore[reportPrivateUsage]
        db_fixtures._PACKAGE_DRAINS.remove(following)  # pyright: ignore[reportPrivateUsage]
    assert len(result) == 1 and isinstance(result[0], RuntimeError)
    assert str(result[0]) == "first drain failed"


@pytest.mark.asyncio
async def test_db_engine_creates_engine(db_engine: AsyncEngine) -> None:
    """db_engine fixture provides an AsyncEngine instance bound to the test DB."""
    assert isinstance(db_engine, AsyncEngine), (
        "db_engine fixture should provide an AsyncEngine instance"
    )


@pytest.mark.asyncio
async def test_db_session_provides_isolation(db_session: AsyncSession) -> None:
    """db_session is an AsyncSession pinned to the worker's schema, named test_*."""
    assert isinstance(db_session, AsyncSession), (
        "db_session fixture should provide an AsyncSession instance"
    )
    # Verify the worker schema is in effect: current_schema() should start with 'test_'
    result = await db_session.execute(text("SELECT current_schema()"))
    schema_name: str = result.scalar_one()
    assert schema_name.startswith("test_"), (
        f"db_session should be pinned to a worker test schema (got: {schema_name!r})"
    )


@pytest.mark.asyncio
async def test_db_session_factory_returns_sessionmaker(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """db_session_factory fixture provides an async_sessionmaker instance."""
    assert isinstance(db_session_factory, async_sessionmaker), (
        "db_session_factory fixture should provide an async_sessionmaker instance"
    )


def test_db_schema_names_this_worker_process_when_requested(db_schema: str) -> None:
    match = re.match(r"^test_w(\d+)_[0-9a-f]{8}$", db_schema)
    assert match is not None, f"worker schema must be test_w<pid>_<8hex>, got {db_schema!r}"
    assert int(match.group(1)) == os.getpid(), "worker schema must carry this process's pid"


async def test_truncate_all_removes_committed_rows_when_called(
    db_engine: AsyncEngine, db_schema: str, db_session: AsyncSession
) -> None:
    await make_tenant(db_session)
    await db_session.commit()

    async with db_engine.begin() as conn:
        await truncate_all(conn, db_schema)

    async with db_engine.connect() as fresh:
        count = (
            await fresh.execute(text(f'SELECT count(*) FROM "{db_schema}".tenants'))
        ).scalar_one()
    assert count == 0, "a fresh connection must see no rows after truncate_all"


async def test_worker_connections_give_up_on_a_lock_wait_after_a_minute(
    db_session: AsyncSession,
) -> None:
    """A lock wait between a test's own connections must end, not hang the job."""
    assert (await db_session.execute(text("SHOW lock_timeout"))).scalar_one() == "1min"


_SESSION_LEAKS = [
    pytest.param("SET search_path = public", "search_path is 'public'", id="set-search-path"),
    pytest.param(
        "SET statement_timeout = '5s'",
        "statement_timeout is '5s'",
        id="set-statement-timeout",
    ),
    pytest.param("SET TIME ZONE 'Asia/Manila'", "TimeZone is 'Asia/Manila'", id="set-timezone"),
    pytest.param("CREATE TEMP TABLE leaked_temp (x integer)", "1 temp object", id="temp-table"),
    pytest.param("LISTEN leaked_channel", "LISTEN channel", id="listen"),
    pytest.param(
        "SELECT pg_advisory_lock(7310042)", "session-level advisory lock", id="advisory-lock"
    ),
]


@pytest.mark.parametrize(("statement", "message"), _SESSION_LEAKS)
async def test_committing_pool_guard_rejects_session_state_left_on_a_pooled_connection(
    db_committing_pool: AsyncEngine, db_schema: str, statement: str, message: str
) -> None:
    """What a test leaves on a pooled connection would reach the next test; the guard names it."""
    pool = db_committing_pool.pool
    if not isinstance(pool, QueuePool):
        pytest.skip("DAIMON_TEST_NULLPOOL=1 closes every connection on checkin")
    baseline = pool.checkedout()
    _forget_touched_connections(pool)
    async with db_committing_pool.connect() as conn:
        await conn.execute(text(statement))
        await conn.commit()  # the session survives the commit; only the pool can end it
    with pytest.raises(AssertionError, match=message):
        await _assert_committing_pool_clean(db_committing_pool, pool, baseline, db_schema)
    # The guard repaired the connection, so the next test starts clean.
    async with db_committing_pool.connect() as conn:
        await conn.execute(text("SELECT 1"))
    await _assert_committing_pool_clean(db_committing_pool, pool, baseline, db_schema)


async def test_committing_pool_guard_drops_a_connection_a_cancelled_query_broke(
    db_committing_pool: AsyncEngine, db_schema: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A driver left mid-protocol by a cancelled query is no leak, and no later test may get it."""
    pool = db_committing_pool.pool
    if not isinstance(pool, QueuePool):
        pytest.skip("DAIMON_TEST_NULLPOOL=1 closes every connection on checkin")
    baseline = pool.checkedout()
    _forget_touched_connections(pool)
    async with db_committing_pool.connect() as conn:
        raw = (await conn.get_raw_connection()).driver_connection
        assert raw is not None
        await conn.execute(text("SELECT 1"))
    fetchrow = asyncpg.Connection.fetchrow

    async def broken(connection: asyncpg.Connection, *args: Any, **kwargs: Any) -> Any:
        if connection is raw:
            raise asyncpg.InternalClientError("got result for unknown protocol state 3")
        return await fetchrow(connection, *args, **kwargs)

    monkeypatch.setattr(asyncpg.Connection, "fetchrow", broken)
    await _assert_committing_pool_clean(db_committing_pool, pool, baseline, db_schema)
    assert raw.is_closed()
    async with db_committing_pool.connect() as conn:
        assert (await conn.get_raw_connection()).driver_connection is not raw
    await _assert_committing_pool_clean(db_committing_pool, pool, baseline, db_schema)


async def test_committing_pool_guard_reports_a_query_still_running_on_a_pooled_connection(
    db_committing_pool: AsyncEngine, db_schema: str
) -> None:
    pool = db_committing_pool.pool
    if not isinstance(pool, QueuePool):
        pytest.skip("DAIMON_TEST_NULLPOOL=1 closes every connection on checkin")
    baseline = pool.checkedout()
    _forget_touched_connections(pool)
    async with db_committing_pool.connect() as conn:
        raw = (await conn.get_raw_connection()).driver_connection
        assert raw is not None
        await conn.execute(text("SELECT 1"))
    left_behind = asyncio.create_task(raw.fetchval("SELECT 1 FROM pg_sleep(0.3)"))
    await asyncio.sleep(0)
    with pytest.raises(asyncpg.InterfaceError, match="another operation is in progress"):
        await _assert_committing_pool_clean(db_committing_pool, pool, baseline, db_schema)
    assert await left_behind == 1
    await _assert_committing_pool_clean(db_committing_pool, pool, baseline, db_schema)


async def test_committing_pool_guard_rejects_a_transaction_left_open_on_a_pooled_connection(
    db_committing_pool: AsyncEngine, db_schema: str
) -> None:
    pool = db_committing_pool.pool
    if not isinstance(pool, QueuePool):
        pytest.skip("DAIMON_TEST_NULLPOOL=1 keeps no checkout count")
    baseline = pool.checkedout()
    session = AsyncSession(db_committing_pool)
    try:
        await session.execute(text("SELECT 1"))  # begins a transaction nobody ends
        await _drain_background_tasks()
        with pytest.raises(AssertionError) as error:
            await _assert_committing_pool_clean(db_committing_pool, pool, baseline, db_schema)
        assert str(error.value) == (
            "test left db_committing_engine dirty: 1 pooled connection(s) are still checked out; "
            "close its sessions and release its fences, or use db_nullpool_engine"
        )
    finally:
        await session.close()
    await _assert_committing_pool_clean(db_committing_pool, pool, baseline, db_schema)


class _LostPrePingPoolSlot(AssertionError):
    """The cancelled checkout failed to return the pool's one slot."""


# Before upgrading, put a limit on the wait for close and test it with a silent database.
@pytest.mark.xfail(
    strict=True,
    raises=_LostPrePingPoolSlot,
    reason=(
        "SQLAlchemy 2.0.55 fixes the lost slot. From that version on, leaving a session or "
        "connection context waits without limit for close, so asyncio.timeout limits can "
        "stop working when the database stops answering."
    ),
)
async def test_double_cancellation_during_pre_ping_returns_the_pool_slot(
    db_preflight: DatabasePreflight, monkeypatch: pytest.MonkeyPatch
) -> None:
    engine = create_async_engine(db_preflight.url, pool_pre_ping=True, pool_size=1, max_overflow=0)
    pool = engine.pool
    assert isinstance(pool, QueuePool)
    ping_started = asyncio.Event()
    close_started = asyncio.Event()
    release = asyncio.Event()
    execute = asyncpg.Connection.execute
    close = asyncpg.Connection.close
    closing: asyncio.Task[Any] | None = None
    record: ConnectionPoolEntry | None = None
    checked_out: int | None = None

    @event.listens_for(pool, "connect")
    def remember_entry(_dbapi_connection: object, entry: ConnectionPoolEntry) -> None:
        nonlocal record
        record = entry

    async def hold_ping(
        connection: asyncpg.Connection, query: str, *args: Any, **kwargs: Any
    ) -> Any:
        if connection is raw and query.startswith("BEGIN"):
            ping_started.set()
            await release.wait()
        return await execute(connection, query, *args, **kwargs)

    async def hold_close(connection: asyncpg.Connection, *args: Any, **kwargs: Any) -> None:
        nonlocal closing
        if connection is raw:
            closing = asyncio.current_task()
            close_started.set()
            await release.wait()
        await close(connection, *args, **kwargs)

    async def checkout() -> None:
        async with engine.connect():
            pytest.fail("the cancelled checkout unexpectedly completed")

    try:
        async with engine.connect() as warm:
            raw = (await warm.get_raw_connection()).driver_connection
            assert isinstance(raw, asyncpg.Connection)
        assert record is not None
        with monkeypatch.context() as patch:
            patch.setattr(asyncpg.Connection, "execute", hold_ping)
            patch.setattr(asyncpg.Connection, "close", hold_close)
            task = asyncio.create_task(checkout())
            try:
                # Bound a broken gate, but send each cancellation as soon as its driver call starts.
                with pytest.raises(asyncio.CancelledError):
                    async with asyncio.timeout(2):
                        await ping_started.wait()
                        task.cancel()
                        await close_started.wait()
                        task.cancel()
                        release.set()
                        await asyncio.shield(task)
                checked_out = pool.checkedout()
            finally:
                release.set()
                try:
                    async with asyncio.timeout(2):
                        if not task.done():
                            task.cancel()
                            await asyncio.gather(task, return_exceptions=True)
                        if closing is not None and closing is not task:
                            await closing
                finally:
                    if not raw.is_closed():
                        raw.terminate()
                    # A lost slot leaves a closed driver on the entry. A returned one is
                    # left as it is, so that the checkout below tests it.
                    if checked_out != 0:
                        record.invalidate()
        if checked_out == 0:
            async with engine.connect() as fresh:
                assert await fresh.scalar(text("SELECT 1")) == 1
    finally:
        await engine.dispose()
    if checked_out == 1:
        raise _LostPrePingPoolSlot("one connection is still checked out")
    assert checked_out == 0


@asynccontextmanager
async def _expire_during_context_exit(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, context: str
) -> AsyncIterator[tuple[asyncio.Task[Any], asyncio.Event]]:
    """Hold the real driver's transaction end and expire the context owner's deadline."""
    deadline = asyncio.timeout(None)
    release = asyncio.Event()
    closing: asyncio.Task[Any] | None = None
    ready = False
    command = "COMMIT;" if context == "sessionmaker.begin" else "ROLLBACK;"
    execute = asyncpg.Connection.execute

    async def hold(connection: asyncpg.Connection, query: str, *args: Any, **kwargs: Any) -> Any:
        nonlocal closing
        if ready and query == command and closing is None:
            closing = asyncio.current_task()
            deadline.reschedule(asyncio.get_running_loop().time())
            await release.wait()
        return await execute(connection, query, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(asyncpg.Connection, "execute", hold)
        try:
            sessions = async_sessionmaker(engine)
            manager = {
                "session": sessions(),
                "sessionmaker.begin": sessions.begin(),
                "connection": engine.connect(),
            }[context]
            with pytest.raises(TimeoutError):
                async with deadline, manager as db:
                    await db.execute(text("SELECT 1"))
                    ready = True
            assert closing is not None and not closing.done()
            yield closing, release
        finally:
            release.set()
            if closing is not None:
                await closing


@pytest.mark.parametrize("context", ["session", "sessionmaker.begin", "connection"])
async def test_committing_pool_guard_waits_for_a_context_exit_after_timeout(
    db_committing_pool: AsyncEngine, db_schema: str, monkeypatch: pytest.MonkeyPatch, context: str
) -> None:
    pool = db_committing_pool.pool
    if not isinstance(pool, QueuePool):
        pytest.skip("DAIMON_TEST_NULLPOOL=1 keeps no checkout count")
    baseline = pool.checkedout()
    async with _expire_during_context_exit(db_committing_pool, monkeypatch, context) as (
        _,
        release,
    ):
        assert pool.checkedout() == baseline + 1
        # Give the fixture a chance to see the connection while its exit task is still running.
        asyncio.get_running_loop().call_soon(release.set)
        await _drain_background_tasks()
        await _assert_committing_pool_clean(db_committing_pool, pool, baseline, db_schema)


async def test_db_teardown_reports_a_context_exit_that_does_not_finish(
    db_committing_pool: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(db_fixtures, "_SQLALCHEMY_EXIT_TIMEOUT_S", 0.01)
    async with _expire_during_context_exit(db_committing_pool, monkeypatch, "session") as (task, _):
        with pytest.raises(AssertionError, match="AsyncSession.close") as error:
            await _drain_background_tasks()
        assert task.get_name() in str(error.value)
        await _drain_background_tasks()  # reported once, so later tests don't fail for it
        assert not task.done()


@pytest.mark.parametrize("queue", [LATE_USAGE, HELPER_SESSIONS], ids=["usage", "helpers"])
async def test_db_teardown_ends_a_job_that_would_try_again_for_an_hour(
    db_committing_pool: AsyncEngine,
    db_schema: str,
    monkeypatch: pytest.MonkeyPatch,
    queue: LateUsage,
) -> None:
    pool = db_committing_pool.pool
    if not isinstance(pool, QueuePool):
        pytest.skip("DAIMON_TEST_NULLPOOL=1 keeps no checkout count")
    baseline, reading, release = pool.checkedout(), asyncio.Event(), asyncio.Event()

    async def job(_: datetime) -> bool:
        async with AsyncSession(db_committing_pool) as session:
            await session.execute(text("SELECT 1"))
            reading.set()
            await release.wait()
        return True

    monkeypatch.setattr(queue, "_delays", (0.0,))
    queue.defer("left-behind", job)
    try:
        await reading.wait()
        assert pool.checkedout() == baseline + 1
        await _drain_background_tasks()
        await _assert_committing_pool_clean(db_committing_pool, pool, baseline, db_schema)
    finally:
        release.set()
        await queue.wait()


async def test_committing_pool_guard_rejects_a_session_fence_permit_never_released(
    db_committing_pool: AsyncEngine, db_schema: str
) -> None:
    from daimon.core.session_preparation_gate import pool_headroom

    pool = db_committing_pool.pool
    if not isinstance(pool, QueuePool):
        pytest.skip("DAIMON_TEST_NULLPOOL=1 has no session fence")
    sessions = async_sessionmaker(db_committing_pool, expire_on_commit=False)
    async with pool_headroom(sessions):
        with pytest.raises(AssertionError, match="fence permit"):
            await _assert_committing_pool_clean(db_committing_pool, pool, 0, db_schema)
    await _assert_committing_pool_clean(db_committing_pool, pool, 0, db_schema)


@pytest.mark.fresh_schema
async def test_ddl_schema_is_rebuilt_after_a_test_commits_ddl_or_rows(
    db_session: AsyncSession,
    db_preflight: object,
    db_schema: str,
    request: pytest.FixtureRequest,
) -> None:
    """A fresh_schema test that commits leaves the next one a clean, ORM-shaped schema."""
    if os.environ.get("DAIMON_TEST_FRESH_SCHEMA") == "1":
        pytest.skip("DAIMON_TEST_FRESH_SCHEMA=1 gives every fresh_schema test a private schema")
    url = os.environ["DAIMON_DATABASE__TEST_URL"]
    worker = request.config.stash[_WORKER_ENGINES][(make_url(url), db_schema)]
    assert worker.ddl is not None
    ddl = worker.ddl
    async with ddl.engine.begin() as conn:  # committed behind the session's back
        await conn.execute(text("ALTER TABLE tenants ADD COLUMN leaked integer"))
        await conn.execute(
            text(
                "CREATE FUNCTION leaked_fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$"
            )
        )
        await conn.execute(
            text(
                "CREATE TRIGGER leaked_trg BEFORE INSERT ON tenants FOR EACH ROW EXECUTE FUNCTION leaked_fn()"
            )
        )
        # A deferred trigger runs at commit, after any check inside the wipe's transaction:
        # left in place, it would put a row back while the next test's reset commits.
        await conn.execute(
            text(
                "CREATE FUNCTION leaked_reborn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN"
                " INSERT INTO tenants (id, platform, external_id)"
                " VALUES (gen_random_uuid(), 'd', 'reborn'); RETURN NULL; END $$"
            )
        )
        await conn.execute(
            text(
                "CREATE CONSTRAINT TRIGGER leaked_deferred AFTER DELETE ON tenants"
                " DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION leaked_reborn()"
            )
        )
        await conn.execute(
            text(
                "INSERT INTO tenants (id, platform, external_id) VALUES (gen_random_uuid(), 'd', 'x')"
            )
        )
    await db_session.rollback()
    again = await _ready_ddl_schema(worker, url)
    assert again.name == ddl.name
    async with ddl.engine.connect() as conn:
        columns = (
            await conn.execute(
                text(
                    "SELECT count(*) FROM information_schema.columns "
                    "WHERE table_schema = :s AND table_name = 'tenants' AND column_name = 'leaked'"
                ),
                {"s": ddl.name},
            )
        ).scalar_one()
        rows = (await conn.execute(text("SELECT count(*) FROM tenants"))).scalar_one()
        functions = (
            await conn.execute(
                text(
                    "SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
                    "WHERE n.nspname = :s AND p.proname IN ('leaked_fn', 'leaked_reborn')"
                ),
                {"s": ddl.name},
            )
        ).scalar_one()
    assert (columns, rows, functions) == (0, 0, 0)


@pytest.mark.fresh_schema
async def test_ddl_schema_restarts_sequences_an_earlier_test_advanced(
    db_session: AsyncSession,
    db_preflight: object,
    db_schema: str,
    request: pytest.FixtureRequest,
) -> None:
    """A sequence a test moved starts the next test at its start value again: one advanced
    by a rolled-back insert, and one set back with ``setval(..., false)``, which
    ``pg_sequences`` shows as never used."""
    if os.environ.get("DAIMON_TEST_FRESH_SCHEMA") == "1":
        pytest.skip("DAIMON_TEST_FRESH_SCHEMA=1 gives every fresh_schema test a private schema")
    url = os.environ["DAIMON_DATABASE__TEST_URL"]
    worker = request.config.stash[_WORKER_ENGINES][(make_url(url), db_schema)]
    assert worker.ddl is not None
    ddl = worker.ddl
    async with ddl.engine.connect() as conn:
        advanced, positioned = (
            await conn.execute(
                text(
                    "SELECT format('%I.%I', schemaname, sequencename) FROM pg_sequences"
                    " WHERE schemaname = :s ORDER BY sequencename LIMIT 2"
                ),
                {"s": ddl.name},
            )
        ).scalars()
        await conn.execute(text("SELECT nextval(:q)"), {"q": advanced})
        await conn.execute(text("SELECT setval(:q, 42, false)"), {"q": positioned})
        await conn.rollback()  # neither is transactional: both sequences stay moved
    await db_session.rollback()
    await _ready_ddl_schema(worker, url)
    async with ddl.engine.connect() as conn:
        for sequence in (advanced, positioned):
            start = await conn.scalar(
                text(
                    "SELECT start_value FROM pg_sequences"
                    " WHERE format('%I.%I', schemaname, sequencename) = :q"
                ),
                {"q": sequence},
            )
            assert await conn.scalar(text("SELECT nextval(:q)"), {"q": sequence}) == start
        await conn.rollback()


_COMMITTED_DDL = [
    pytest.param("ALTER TABLE tenants ADD COLUMN leaked integer", id="column"),
    pytest.param(
        "ALTER TABLE tenants ADD COLUMN leaked integer GENERATED ALWAYS AS IDENTITY", id="identity"
    ),
    pytest.param("CREATE INDEX leaked_idx ON tenants (id)", id="index"),
    pytest.param("ALTER TABLE tenants ADD CONSTRAINT leaked_ck CHECK (true)", id="constraint"),
    pytest.param("CREATE VIEW leaked_view AS SELECT 1 AS x", id="view"),
    pytest.param("CREATE DOMAIN leaked_domain AS integer", id="domain"),
    pytest.param("CREATE TYPE leaked_enum AS ENUM ('a')", id="enum"),
    pytest.param(
        "CREATE FUNCTION leaked_fn() RETURNS integer LANGUAGE sql AS 'SELECT 1'", id="function"
    ),
    pytest.param("CREATE SEQUENCE leaked_seq", id="sequence"),
    pytest.param("CREATE RULE leaked_rule AS ON DELETE TO tenants DO INSTEAD NOTHING", id="rule"),
    pytest.param("ALTER TABLE tenants DISABLE TRIGGER ALL", id="trigger_off"),
    # Who may do what. A committed grant or policy would otherwise reach every later test.
    pytest.param("CREATE POLICY leaked_policy ON tenants USING (true)", id="row_security_policy"),
    pytest.param("ALTER TABLE tenants ENABLE ROW LEVEL SECURITY", id="row_security"),
    pytest.param("ALTER TABLE tenants FORCE ROW LEVEL SECURITY", id="forced_row_security"),
    pytest.param(
        'ALTER DEFAULT PRIVILEGES IN SCHEMA "{schema}" GRANT SELECT ON TABLES TO PUBLIC',
        id="default_privileges",
    ),
    pytest.param('GRANT USAGE ON SCHEMA "{schema}" TO PUBLIC', id="schema_grant"),
    pytest.param("GRANT SELECT ON tenants TO PUBLIC", id="table_grant"),
    pytest.param("GRANT SELECT (id) ON tenants TO PUBLIC", id="column_grant"),
    pytest.param("ALTER TABLE tenants OWNER TO daimon_sidecar", id="table_owner"),
    pytest.param(
        "REVOKE EXECUTE ON FUNCTION claim_watch_polls() FROM daimon_sidecar", id="function_grant"
    ),
    pytest.param(
        "ALTER FUNCTION prune_watch_evidence() OWNER TO CURRENT_USER", id="function_owner"
    ),
]


@pytest.mark.fresh_schema
@pytest.mark.parametrize("statement", _COMMITTED_DDL)
async def test_ddl_schema_fingerprint_notices_committed_ddl_of_every_kind(
    db_session: AsyncSession,
    db_preflight: object,
    db_schema: str,
    request: pytest.FixtureRequest,
    statement: str,
) -> None:
    """Every kind of committed DDL changes the fingerprint, so the next test gets a rebuild."""
    if os.environ.get("DAIMON_TEST_FRESH_SCHEMA") == "1":
        pytest.skip("DAIMON_TEST_FRESH_SCHEMA=1 gives every fresh_schema test a private schema")
    url = os.environ["DAIMON_DATABASE__TEST_URL"]
    worker = request.config.stash[_WORKER_ENGINES][(make_url(url), db_schema)]
    assert worker.ddl is not None
    ddl = worker.ddl
    assert await _schema_fingerprint(ddl.engine, ddl.name) == ddl.baseline
    async with ddl.engine.begin() as conn:
        await conn.execute(text(statement.format(schema=ddl.name)))
    assert await _schema_fingerprint(ddl.engine, ddl.name) != ddl.baseline
    await db_session.rollback()
    await _ready_ddl_schema(worker, url)
    assert await _schema_fingerprint(ddl.engine, ddl.name) == ddl.baseline


@pytest.mark.fresh_schema
async def test_ddl_schema_baseline_holds_the_watch_ports_so_installing_them_is_free(
    db_session: AsyncSession,
    db_preflight: object,
    db_schema: str,
    request: pytest.FixtureRequest,
) -> None:
    """Watch tests commit ``install_poll_ports``; that must not cost the next test a rebuild."""
    if os.environ.get("DAIMON_TEST_FRESH_SCHEMA") == "1":
        pytest.skip("DAIMON_TEST_FRESH_SCHEMA=1 gives every fresh_schema test a private schema")
    url = os.environ["DAIMON_DATABASE__TEST_URL"]
    worker = request.config.stash[_WORKER_ENGINES][(make_url(url), db_schema)]
    assert worker.ddl is not None
    ddl = worker.ddl
    owner = await db_session.scalar(
        text("SELECT pg_get_userbyid(proowner) FROM pg_proc WHERE oid = to_regprocedure(:claim)"),
        {"claim": f'"{ddl.name}".claim_watch_polls()'},
    )
    assert owner == "daimon_watch_ingress_owner"
    await db_session.rollback()
    async with AsyncSession(ddl.engine) as session, session.begin():  # committed, as watch tests do
        await install_poll_ports(session)
    assert await _schema_fingerprint(ddl.engine, ddl.name) == ddl.baseline


@pytest.mark.fresh_schema
async def test_db_session_uses_private_schema_when_marked_fresh_schema(
    db_session: AsyncSession, db_schema: str
) -> None:
    schema = (await db_session.execute(text("SELECT current_schema()"))).scalar_one()
    assert schema.startswith("test_f"), f"fresh_schema session must sit on test_f*, got {schema!r}"
    assert schema != db_schema, "fresh_schema must not reuse the shared worker schema"

    tables = (
        await db_session.execute(
            text("SELECT count(*) FROM pg_tables WHERE schemaname = :s"), {"s": schema}
        )
    ).scalar_one()
    assert tables == len(Base.metadata.tables), "fresh schema must carry every ORM table"


async def test_other_connections_see_worker_schema_and_committed_rows_when_pinned(
    db_engine: AsyncEngine, db_schema: str, db_session: AsyncSession
) -> None:
    """Covers `committing_sessionmaker` (second pool connection) and the CLI NullPool path."""
    tenant = await make_tenant(db_session)
    await db_session.commit()

    async with db_engine.connect() as pooled:
        assert (await pooled.execute(text("SELECT current_schema()"))).scalar_one() == db_schema
        seen = (
            await pooled.execute(
                text("SELECT count(*) FROM tenants WHERE id = :id"), {"id": tenant.id}
            )
        ).scalar_one()
        assert seen == 1, "a second pooled connection must see rows committed via db_session"

    nullpool = build_test_engine(
        os.environ["DAIMON_DATABASE__TEST_URL"], db_schema, poolclass=NullPool
    )
    try:
        async with nullpool.connect() as conn:
            assert (await conn.execute(text("SELECT current_schema()"))).scalar_one() == db_schema
            seen = (
                await conn.execute(
                    text("SELECT count(*) FROM tenants WHERE id = :id"), {"id": tenant.id}
                )
            ).scalar_one()
            assert seen == 1, "a NullPool connection pinned to the schema must see committed rows"
    finally:
        await nullpool.dispose()


def test_require_test_dsn_refuses_database_without_test_in_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(
        "DAIMON_DATABASE__TEST_URL", "postgresql+asyncpg://u:p@localhost:5432/daimon"
    )
    with pytest.raises(RuntimeError, match="must contain the substring 'test'"):
        _require_test_dsn()


def test_require_test_dsn_refuses_unset_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DAIMON_DATABASE__TEST_URL", raising=False)
    with pytest.raises(RuntimeError, match="must be set"):
        _require_test_dsn()


async def test_truncate_all_raises_when_another_connection_holds_a_row_lock(
    db_engine: AsyncEngine, db_schema: str, db_session: AsyncSession
) -> None:
    await make_tenant(db_session)
    await db_session.commit()
    # db_session's open transaction now holds a row lock the wipe must wait on.
    await db_session.execute(text("SELECT * FROM tenants FOR UPDATE"))

    try:
        with pytest.raises(RuntimeError, match="timed out"):
            async with db_engine.begin() as conn:
                await truncate_all(conn, db_schema, lock_timeout="200ms")
    finally:
        await db_session.rollback()


@pytest.mark.parametrize("attempts", [1, 3], ids=["no-retry", "retry"])
async def test_wipe_schema_retries_when_it_loses_a_deadlock_to_a_late_writer(
    db_engine: AsyncEngine,
    db_committing_engine: AsyncEngine,
    db_schema: str,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    attempts: int,
) -> None:
    """Make the wipe lose a real deadlock, then check whether it retries."""
    import daimon.testing.db as db_module
    from sqlalchemy.exc import DBAPIError
    from sqlalchemy.ext.asyncio import AsyncConnection

    first = await make_tenant(db_session)
    second = await make_tenant(db_session)
    await db_session.commit()
    tenants = f'"{db_schema}".tenants'
    started: asyncio.Future[int] = asyncio.get_running_loop().create_future()
    committed = asyncio.Event()
    outcomes: list[str] = []

    async def observed(conn: AsyncConnection, schema: str, *, lock_timeout: str) -> None:
        await conn.execute(text("SET LOCAL deadlock_timeout = '25ms'"))
        if not started.done():
            # Only the second row remains for the real DELETE on the first attempt.
            pid = await conn.scalar(
                text(f"DELETE FROM {tenants} WHERE id = :id RETURNING pg_backend_pid()"),
                {"id": first.id},
            )
            assert isinstance(pid, int), "the first tenant was missing"
            started.set_result(pid)
        else:
            await committed.wait()

        try:
            await truncate_all(conn, schema, lock_timeout=lock_timeout)
        except DBAPIError as exc:
            assert getattr(exc.orig, "sqlstate", None) == "40P01"
            outcomes.append("deadlock")
            raise
        outcomes.append("success")

    monkeypatch.setattr(db_module, "_WIPE_ATTEMPTS", attempts)
    monkeypatch.setattr(db_module, "truncate_all", observed)

    async def run_wipe() -> None:
        if attempts == 1:
            with pytest.raises(DBAPIError, match="deadlock") as caught:
                await wipe_schema(db_engine, db_schema, lock_timeout="10s")
            assert getattr(caught.value.orig, "sqlstate", None) == "40P01"
        else:
            await wipe_schema(db_engine, db_schema, lock_timeout="10s")

    async def blocker(pid: int, expected: set[int], row: uuid.UUID) -> int:
        try:
            async with asyncio.timeout(5):
                while True:
                    pids = await db_session.scalar(
                        text("SELECT pg_blocking_pids(:pid)"), {"pid": pid}
                    )
                    if pids:
                        assert len(pids) == 1 and pids[0] in expected, (pid, row, pids, expected)
                        return pids[0]
                    await asyncio.sleep(0)
        except TimeoutError:
            pytest.fail(f"PID {pid} never waited on {expected} for tenant {row}")

    async with db_committing_engine.connect() as a, db_committing_engine.connect() as b:
        holders: dict[int, AsyncConnection] = {}
        for conn in (a, b):
            pid = await conn.scalar(
                text(f"SELECT pg_backend_pid() FROM {tenants} WHERE id = :id FOR KEY SHARE"),
                {"id": second.id},
            )
            assert isinstance(pid, int), "the second tenant was missing"
            holders[pid] = conn
        assert len(holders) == 2

        async with asyncio.timeout(8), asyncio.TaskGroup() as group:
            group.create_task(run_wipe())
            wipe_pid = await started

            # PostgreSQL waits on one holder at a time. Let the other one write.
            gate_pid = await blocker(wipe_pid, set(holders), second.id)
            gate = holders.pop(gate_pid)
            writer_pid, writer = holders.popitem()
            await writer.execute(text("SET LOCAL deadlock_timeout = '10s'"))
            update = group.create_task(
                writer.execute(
                    text(f"UPDATE {tenants} SET id = id WHERE id = :id RETURNING id"),
                    {"id": first.id},
                )
            )
            await blocker(writer_pid, {wipe_pid}, first.id)

            # The wipe now starts a new wait on the writer with the cycle complete.
            await gate.rollback()
            assert (await update).scalar_one() == first.id
            await writer.commit()
            committed.set()

    assert outcomes == (["deadlock"] if attempts == 1 else ["deadlock", "success"])
    async with db_engine.connect() as fresh:
        count = await fresh.scalar(text(f"SELECT count(*) FROM {tenants}"))
    assert count == (2 if attempts == 1 else 0)


async def test_sweep_orphan_schemas_drops_dead_pid_and_keeps_live_pid(
    db_engine: AsyncEngine,
) -> None:
    live = f"test_w{os.getpid()}_deadbeef"
    dead = f"test_w{_DEAD_PID}_deadbeef"
    async with db_engine.begin() as conn:
        await conn.execute(text(f'CREATE SCHEMA "{live}"'))
        await conn.execute(text(f'CREATE SCHEMA "{dead}"'))

    async def _remaining() -> list[str]:
        async with db_engine.connect() as conn:
            rows = await conn.execute(
                text("SELECT nspname FROM pg_namespace WHERE nspname IN (:live, :dead)"),
                {"live": live, "dead": dead},
            )
            return list(rows.scalars().all())

    try:
        # Another worker's engine setup may hold the sweep lock (in which case
        # this call returns [] and we retry) or may itself sweep the dead schema
        # before this call sees it. Either way the observable outcome is the
        # same: the dead schema is gone and the live one survives.
        remaining = await _remaining()
        for _ in range(200):
            if dead not in remaining:
                break
            dropped = await sweep_orphan_schemas(db_engine, limit=10_000)
            assert live not in dropped, "schema of a live pid must survive the sweep"
            remaining = await _remaining()
            if dead in remaining:
                await asyncio.sleep(0.1)

        assert remaining == [live], (
            f"the dead-pid schema must be swept and the live one kept, got {remaining!r}"
        )
    finally:
        async with db_engine.begin() as conn:
            await conn.execute(text(f'DROP SCHEMA IF EXISTS "{live}" CASCADE'))
            await conn.execute(text(f'DROP SCHEMA IF EXISTS "{dead}" CASCADE'))


async def test_background_face_transaction_finishes_before_worker_schema_drop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A queued face must release its Postgres locks before schema teardown."""
    schema = f"test_f{os.getpid()}_{uuid.uuid4().hex[:8]}"
    engine = build_test_engine(os.environ["DAIMON_DATABASE__TEST_URL"], schema, poolclass=NullPool)
    started = asyncio.Event()
    rollback_started = asyncio.Event()
    release_rollback = asyncio.Event()
    drain_reached_faces = asyncio.Event()
    original_exit = AsyncSessionTransaction.__aexit__
    cancel_faces = agent_identity.cancel_pending_agent_faces

    async def delayed_exit(self: AsyncSessionTransaction, *args: object) -> None:
        rollback_started.set()
        await release_rollback.wait()
        await original_exit(self, *args)

    async def blocked_face(session: AsyncSession, **_kwargs: object) -> None:
        await session.execute(text("SELECT id FROM tenants FOR KEY SHARE"))
        started.set()
        await asyncio.Event().wait()

    def observe_drain_cancellation() -> None:
        cancel_faces()
        drain_reached_faces.set()

    monkeypatch.setattr(agent_identity, "get_or_create_avatar", blocked_face)
    task: asyncio.Task[None] | None = None
    drain: asyncio.Task[None] | None = None
    try:
        await _create_schema_with_tables(engine, schema)
        monkeypatch.setattr(AsyncSessionTransaction, "__aexit__", delayed_exit)
        task = agent_identity.queue_agent_face(
            async_sessionmaker(engine),
            tenant_id=uuid.uuid4(),
            agent_name="teardown-race",
            metadata=None,
            default_agent_name=None,
        )
        assert task is not None
        await started.wait()
        # Existing suite-local autouse fixtures may request cancellation first.
        # The shared DB cleanup must still see and await that task's rollback.
        cancel_faces()
        await rollback_started.wait()
        monkeypatch.setattr(
            agent_identity, "cancel_pending_agent_faces", observe_drain_cancellation
        )
        drain = asyncio.create_task(_drain_background_tasks())
        # Also wake if the drain exits before reaching face cancellation.
        drain.add_done_callback(lambda _: drain_reached_faces.set())
        await drain_reached_faces.wait()
        assert task.cancelling() == 1, "cleanup must not interrupt an in-flight rollback"
        assert not drain.done(), "cleanup must wait for the shielded SQLAlchemy rollback"
        release_rollback.set()
        await drain
        assert task.done(), "cleanup must await cancellation and transaction rollback"
        await _drop_schema(engine, schema)
    finally:
        release_rollback.set()
        if drain is not None and not drain.done():
            await asyncio.gather(drain, return_exceptions=True)
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        async with engine.begin() as conn:
            await conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await engine.dispose()


async def test_background_face_transaction_finishes_before_fresh_schema_drop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A fresh-schema test must drain its face before its private schema drops."""
    started = asyncio.Event()

    async def blocked_face(session: AsyncSession, **_kwargs: object) -> None:
        await session.execute(text("SELECT id FROM tenants FOR KEY SHARE"))
        started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(agent_identity, "get_or_create_avatar", blocked_face)
    task: asyncio.Task[None] | None = None
    schema: str | None = None
    schema_dropped = False

    async def drop_after_face(engine: AsyncEngine, name: str) -> None:
        nonlocal schema_dropped
        assert task is not None and task.done(), "the face must finish before schema drop"
        await _drop_schema(engine, name)
        schema_dropped = True

    try:
        async with _fresh_schema_session(os.environ["DAIMON_DATABASE__TEST_URL"]) as session:
            schema = (await session.execute(text("SELECT current_schema()"))).scalar_one()
            task = agent_identity.queue_agent_face(
                async_sessionmaker(session.bind),
                tenant_id=uuid.uuid4(),
                agent_name="fresh-teardown-race",
                metadata=None,
                default_agent_name=None,
            )
            assert task is not None
            await started.wait()
            monkeypatch.setattr(db_fixtures, "_drop_schema", drop_after_face)
        assert schema_dropped
    finally:
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if schema is not None and not schema_dropped:
            cleanup = build_test_engine(
                os.environ["DAIMON_DATABASE__TEST_URL"], schema, poolclass=NullPool
            )
            try:
                async with cleanup.begin() as conn:
                    await conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            finally:
                await cleanup.dispose()


@pytest.mark.asyncio
async def test_a_connection_returned_mid_transaction_is_closed_and_its_test_named(
    db_engine: AsyncEngine,
) -> None:
    """A pool taking a connection back inside a transaction fails the leaking test at once.

    ``BEGIN`` issued on the driver connection is a transaction SQLAlchemy does not
    track, so the pool's rollback-on-return skips it, as in a hung CI run where
    one pooled connection sat ``idle in transaction`` holding row locks until the
    sibling connection's wipe timed out. The guard terminates that backend and the
    teardown check names the test.
    """
    nodeid = "packages/example/tests/test_leaker.py::test_leaks"
    async with db_engine.connect() as conn:
        driver = (await conn.get_raw_connection()).driver_connection
        assert driver is not None
        leaked_pid: int = driver.get_server_pid()
        await driver.execute("BEGIN")

    with pytest.raises(AssertionError, match=re.escape(nodeid)) as caught:
        _raise_on_leaked_transactions(db_engine.pool, nodeid)
    assert f"backend pid {leaked_pid}" in str(caught.value), (
        "the failure must say which backend was returned inside a transaction"
    )
    # The report is delivered once, and the leaked backend is not handed out again.
    _raise_on_leaked_transactions(db_engine.pool, nodeid)
    async with db_engine.connect() as conn:
        next_driver = (await conn.get_raw_connection()).driver_connection
        assert next_driver is not None
        assert next_driver.get_server_pid() != leaked_pid, (
            "the pool must not hand the transaction-holding backend out again"
        )
        assert not next_driver.is_in_transaction()


@pytest.mark.asyncio
async def test_a_connection_returned_clean_is_not_reported(db_engine: AsyncEngine) -> None:
    async with db_engine.connect() as conn:
        await conn.execute(text("SELECT 1"))
    _raise_on_leaked_transactions(db_engine.pool, "packages/example/tests/test_clean.py::test_ok")


@pytest.mark.asyncio
async def test_rolling_back_a_shared_connection_waits_for_the_statement_running_on_it(
    db_engine: AsyncEngine,
) -> None:
    """A teardown ``rollback`` no longer races a background task's statement.

    Two tasks on one connection used to interleave their COMMIT / ROLLBACK with
    each other's statements until SQLAlchemy forgot a transaction asyncpg still
    held (see ``_end_transactions_under_the_statement_mutex``). Without the fix,
    the rollback below raises ``InterfaceError: another operation is in progress``
    and the connection goes back to the pool with its transaction open.
    """
    async with db_engine.connect() as conn:
        driver = (await conn.get_raw_connection()).driver_connection
        assert driver is not None
        await conn.execute(text("SELECT 1"))
        background = asyncio.create_task(conn.execute(text("SELECT pg_sleep(0.3)")))
        await asyncio.sleep(0.05)
        await conn.rollback()
        await background
        await conn.execute(text("SELECT 2"))
        await conn.rollback()
    assert not driver.is_in_transaction(), (
        "the pool must get the connection back outside a transaction"
    )
    assert driver._top_xact is None, "asyncpg must not still hold a transaction SQLAlchemy dropped"  # pyright: ignore[reportPrivateUsage]
    _raise_on_leaked_transactions(db_engine.pool, "packages/testing/tests/test_db.py")
