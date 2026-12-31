"""Role defaults and timeout behavior against PostgreSQL."""

import asyncio
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from secrets import randbits

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.core import db
from daimon.core.db_transient import sqlstate
from daimon.core.defaults._reconcile import _reconcile_core, reconcile_lock_key
from daimon.core.purge import sweep_privacy_session_deletes
from daimon.core.stores.gemini_retention import single_runner
from daimon.core.stores.privacy_session_deletes import ensure_work, get_work
from daimon.testing.db import DatabasePreflight
from sqlalchemy import Connection, event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncEngine,
    async_sessionmaker,
    create_async_engine,
)

from .test_github_tokens_follow_person import RENEWAL_STARTS, World, three_with_first_revoked

# Create the preflighted worker schema before adding independent role connections.
pytestmark = pytest.mark.usefixtures("db_engine")

_SETTINGS = (
    "idle_in_transaction_session_timeout",
    "lock_timeout",
    "statement_timeout",
    "tcp_keepalives_idle",
    "tcp_keepalives_interval",
    "tcp_keepalives_count",
)


@asynccontextmanager
async def _engine(
    database: DatabasePreflight, role: db.DatabaseRole | None = "app", *, enabled: bool = True
) -> AsyncIterator[AsyncEngine]:
    engine = (
        create_async_engine(database.url, hide_parameters=True)
        if role is None
        else db.build_engine(database.url, role=role, apply_role_timeouts=enabled)
    )

    @event.listens_for(engine.sync_engine, "do_connect")
    def pin_worker_schema(_dialect, _record, _args, params):
        # Keep the real role settings in asyncpg's startup packet. As with the
        # fixture engines, every connection uses this worker's own schema.
        server_settings = params.setdefault("server_settings", {})
        server_settings["search_path"] = f"{database.schema}, public"
        server_settings["application_name"] = database.schema

    try:
        yield engine
    finally:
        await engine.dispose()


async def _show(conn: AsyncConnection) -> list[str | None]:
    return [await conn.scalar(text(f"SHOW {name}")) for name in _SETTINGS]


@pytest.mark.parametrize(
    ("role", "timeouts"),
    [
        ("app", ["15min", None, "1min"]),
        ("advisory_lock", ["15min", "0", "0"]),
        ("migrate", ["0", "0", "0"]),
    ],
)
async def test_role_settings(
    db_preflight: DatabasePreflight, role: db.DatabaseRole, timeouts: list[str | None]
) -> None:
    async with (
        _engine(db_preflight, role=None) as baseline,
        baseline.connect() as control,
        _engine(db_preflight, role, enabled=False) as off,
        off.connect() as conn,
    ):
        defaults = await _show(control)
        assert await _show(conn) == defaults
    async with _engine(db_preflight, role) as enabled, enabled.connect() as conn:
        assert await conn.scalar(text("SELECT current_schema()")) == db_preflight.schema
        assert await _show(conn) == [
            timeouts[0],
            defaults[1] if timeouts[1] is None else timeouts[1],
            timeouts[2],
            "30",
            "10",
            "3",
        ]


@pytest.mark.parametrize("role", ["advisory_lock", "migrate"])
async def test_maintenance_roles_outlive_app_statement_budget(
    db_preflight: DatabasePreflight, role: db.DatabaseRole, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(db._ROLE_TIMEOUTS["app"], "statement_timeout", "20")
    async with _engine(db_preflight) as app, app.connect() as conn:
        with pytest.raises(DBAPIError) as timeout:
            await conn.execute(text("SELECT pg_sleep(0.06)"))
        assert sqlstate(timeout.value) == "57014"
    async with _engine(db_preflight, role) as maintenance, maintenance.connect() as conn:
        await conn.execute(text("SELECT pg_sleep(0.06)"))


async def test_idle_holder_releases_a_row_to_its_waiter(db_preflight: DatabasePreflight) -> None:
    table = f"timeout_row_{randbits(63)}"
    async with _engine(db_preflight) as engine:
        async with engine.begin() as conn:
            await conn.execute(text(f"CREATE TABLE {table} AS SELECT 1 AS n"))
        try:
            async with engine.connect() as holder, engine.connect() as waiter:
                pid = await holder.scalar(text("SELECT pg_backend_pid()"))
                await holder.execute(
                    text("SET LOCAL idle_in_transaction_session_timeout = '150ms'")
                )
                await holder.execute(text(f"SELECT n FROM {table} FOR UPDATE"))
                await waiter.execute(text("SET LOCAL lock_timeout = '20ms'"))
                with pytest.raises(DBAPIError) as timeout:
                    await waiter.execute(text(f"SELECT n FROM {table} FOR UPDATE"))
                assert sqlstate(timeout.value) == "55P03"
                await waiter.rollback()

                await waiter.execute(text("SET LOCAL statement_timeout = '2s'"))
                assert await waiter.scalar(text(f"UPDATE {table} SET n = 2 RETURNING n")) == 2
                assert not await waiter.scalar(
                    text("SELECT EXISTS (SELECT FROM pg_stat_activity WHERE pid = :pid)"),
                    {"pid": pid},
                )
                # PostgreSQL already closed this socket; avoid a rollback on it.
                await holder.invalidate()
        finally:
            async with engine.begin() as conn:
                await conn.execute(text(f"DROP TABLE {table}"))


async def test_provider_lock_wait_outlives_app_limit(
    db_preflight: DatabasePreflight, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(db._ROLE_TIMEOUTS["app"], "statement_timeout", "50")
    lock = text("SELECT pg_advisory_xact_lock(:key)")
    key = {"key": randbits(63)}
    async with _engine(db_preflight) as engine, _engine(db_preflight, enabled=False) as control:
        sessions = async_sessionmaker(engine)
        ready = asyncio.Event()
        pid = None

        async def wait_for_lock() -> None:
            nonlocal pid
            async with sessions.begin() as session:
                pid = await session.scalar(text("SELECT pg_backend_pid()"))
                await db.allow_provider_lock_wait(session)
                ready.set()
                await session.execute(lock, key)
            async with sessions() as session:
                assert await session.scalar(text("SHOW statement_timeout")) == "50ms"

        async with asyncio.timeout(3), asyncio.TaskGroup() as tasks, control.begin() as holder:
            await holder.execute(lock, key)
            tasks.create_task(wait_for_lock())
            await ready.wait()
            while not await holder.scalar(
                text("SELECT cardinality(pg_blocking_pids(:pid)) > 0"), {"pid": pid}
            ):
                await asyncio.sleep(0)
            await holder.execute(text("SELECT pg_sleep(0.1)"))


@pytest.mark.parametrize("enabled", [False, True])
async def test_provider_lock_respects_existing_timeout(
    db_preflight: DatabasePreflight, enabled: bool
) -> None:
    async with (
        _engine(db_preflight, enabled=enabled) as engine,
        async_sessionmaker(engine).begin() as session,
    ):
        if enabled:
            await session.execute(text("SET LOCAL statement_timeout = '25ms'"))
        else:
            await session.execute(text("SET statement_timeout = '25ms'"))
        await db.allow_provider_lock_wait(session)
        assert await session.scalar(text("SHOW statement_timeout")) == "25ms"


async def test_defaults_apply_holds_lock_past_app_idle_limit(
    db_preflight: DatabasePreflight, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setitem(db._ROLE_TIMEOUTS["app"], "idle_in_transaction_session_timeout", "100")
    tenant_id = uuid.uuid4()
    apply_key = {"key": reconcile_lock_key(tenant_id)}
    try_apply_lock = text("SELECT pg_try_advisory_xact_lock(hashtextextended(:key, 0))")
    timer_lock = text("SELECT pg_advisory_xact_lock(:key)")
    timer_key = {"key": randbits(63)}
    checked_lock = False

    async with _engine(db_preflight) as app, _engine(db_preflight, "migrate") as probe:

        async def provider(request: httpx.Request) -> httpx.Response:
            nonlocal checked_lock
            assert request.method == "GET"
            if not checked_lock:
                # Start a second idle transaction after the provider request starts.
                # PostgreSQL releasing its lock tells us the idle budget has elapsed.
                async with app.connect() as timer, probe.begin() as contender:
                    await timer.execute(timer_lock, timer_key)
                    await contender.execute(timer_lock, timer_key)
                    await timer.invalidate()
                    assert await contender.scalar(try_apply_lock, apply_key) is False
                checked_lock = True
            return httpx.Response(200, json={"data": [], "next_page": None})

        async with (
            asyncio.timeout(3),
            AsyncAnthropic(
                api_key="test",
                max_retries=0,
                http_client=httpx.AsyncClient(transport=httpx.MockTransport(provider)),
            ) as client,
        ):
            report = await _reconcile_core(
                client,
                async_sessionmaker(app, expire_on_commit=False),
                tmp_path,
                tenant_id=tenant_id,
                account_id=None,
                dry_run=False,
                run_preflight=False,
                public_url=None,
                settings=None,
            )
        assert checked_lock
        assert not report.is_failure()
        async with probe.begin() as contender:
            assert await contender.scalar(try_apply_lock, apply_key) is True


async def test_an_account_deletion_holds_its_lock_past_the_app_idle_limit(
    db_clean: None, db_preflight: DatabasePreflight, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Listing a workspace's conversations can take longer than the limit."""
    monkeypatch.setitem(db._ROLE_TIMEOUTS["app"], "idle_in_transaction_session_timeout", "100")
    account_id = uuid.uuid4()
    held: list[bool] = []
    async with _engine(db_preflight) as app, _engine(db_preflight, "migrate") as probe:
        sessions = async_sessionmaker(app, expire_on_commit=False)
        async with sessions.begin() as session:
            await ensure_work(session, account_id=account_id, tenant_ids={uuid.uuid4()})

        async def provider(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/agents":
                await asyncio.sleep(0.2)  # twice the limit
                async with probe.begin() as contender:
                    held.append(
                        not await contender.scalar(
                            text("SELECT pg_try_advisory_xact_lock(hashtextextended(:key, 0))"),
                            {"key": str(account_id)},
                        )
                    )
            return httpx.Response(200, json={"data": [], "next_page": None})

        async with (
            asyncio.timeout(3),
            AsyncAnthropic(
                api_key="test",
                max_retries=0,
                http_client=httpx.AsyncClient(transport=httpx.MockTransport(provider)),
            ) as client,
        ):
            await sweep_privacy_session_deletes(client, sessions)
        assert held and all(held)
        async with sessions() as session:
            assert await get_work(session, account_id=account_id) is None


@pytest.mark.parametrize("enabled", [False, True])
async def test_provider_transaction_idle_respects_caller_timeout(
    db_preflight: DatabasePreflight, enabled: bool
) -> None:
    async with (
        _engine(db_preflight, enabled=enabled) as engine,
        async_sessionmaker(engine).begin() as session,
    ):
        await session.execute(text("SET LOCAL idle_in_transaction_session_timeout = '2s'"))
        await db.allow_provider_transaction_idle(session)
        assert await session.scalar(text("SHOW idle_in_transaction_session_timeout")) == "2s"


async def test_retention_runner_disables_the_app_role_idle_timeout(
    db_preflight: DatabasePreflight,
) -> None:
    observed: list[str] = []
    async with _engine(db_preflight) as app:

        @event.listens_for(app.sync_engine, "before_cursor_execute")
        def capture(conn, _cursor, statement, _parameters, _context, _executemany):
            if "pg_try_advisory_xact_lock" in statement:
                observed.append(
                    conn.exec_driver_sql("SHOW idle_in_transaction_session_timeout").scalar_one()
                )

        async with single_runner(async_sessionmaker(app)) as mine:
            assert mine
    assert observed == ["0"]


async def test_a_turns_token_renewal_keeps_its_locks_past_the_app_idle_limit(
    db_clean: None, db_preflight: DatabasePreflight, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The renewal writes on other connections, so the one holding the locks sits idle."""
    locks: list[Connection] = []
    observed: list[str] = []
    async with _engine(db_preflight) as app:
        world = World(async_sessionmaker(app, expire_on_commit=False), monkeypatch)
        session_id = await three_with_first_revoked(world)

        @event.listens_for(app.sync_engine, "before_cursor_execute")
        def capture(conn, _cursor, statement, parameters, _context, _executemany):
            if "pg_try_advisory_xact_lock" in statement:
                locks.append(conn)
            elif RENEWAL_STARTS in statement and not observed:
                preparation, mutation = locks
                assert preparation is mutation is not conn
                observed.append(
                    mutation.exec_driver_sql(
                        "SHOW idle_in_transaction_session_timeout"
                    ).scalar_one()
                )

        assert (await world.turn()).ma_session_id == session_id
    assert observed == ["0"]
