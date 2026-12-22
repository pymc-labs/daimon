"""Role defaults and timeout behavior against PostgreSQL."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from secrets import randbits

import pytest
from daimon.core import db
from daimon.core.db_transient import sqlstate
from daimon.testing.db import preflight_test_database
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, async_sessionmaker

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
    role: db.DatabaseRole = "app", *, enabled: bool = True
) -> AsyncIterator[AsyncEngine]:
    engine = db.build_engine(
        preflight_test_database("public").url, role=role, apply_role_timeouts=enabled
    )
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
async def test_role_settings(role: db.DatabaseRole, timeouts: list[str | None]) -> None:
    baseline = db.build_engine(preflight_test_database("public").url)
    try:
        async with baseline.connect() as control, _engine(role, enabled=False) as off:
            defaults = await _show(control)
            async with off.connect() as conn:
                assert await _show(conn) == defaults
    finally:
        await baseline.dispose()
    async with _engine(role) as enabled, enabled.connect() as conn:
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
    role: db.DatabaseRole, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(db._ROLE_TIMEOUTS["app"], "statement_timeout", "20")
    async with _engine() as app, app.connect() as conn:
        with pytest.raises(DBAPIError) as timeout:
            await conn.execute(text("SELECT pg_sleep(0.06)"))
        assert sqlstate(timeout.value) == "57014"
    async with _engine(role) as maintenance, maintenance.connect() as conn:
        await conn.execute(text("SELECT pg_sleep(0.06)"))


async def test_idle_holder_releases_a_row_to_its_waiter() -> None:
    table = f"timeout_row_{randbits(63)}"
    async with _engine() as engine:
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


async def test_provider_lock_wait_outlives_app_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(db._ROLE_TIMEOUTS["app"], "statement_timeout", "50")
    lock = text("SELECT pg_advisory_xact_lock(:key)")
    key = {"key": randbits(63)}
    async with _engine() as engine, _engine(enabled=False) as control:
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
async def test_provider_lock_respects_existing_timeout(enabled: bool) -> None:
    async with (
        _engine(enabled=enabled) as engine,
        async_sessionmaker(engine).begin() as session,
    ):
        if enabled:
            await session.execute(text("SET LOCAL statement_timeout = '25ms'"))
        else:
            await session.execute(text("SET statement_timeout = '25ms'"))
        await db.allow_provider_lock_wait(session)
        assert await session.scalar(text("SHOW statement_timeout")) == "25ms"
