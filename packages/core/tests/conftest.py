"""Test fixtures for daimon-core.

DB fixtures and MA fakes are provided by daimon.testing. Strategy (see
`daimon.testing.db` for the full model):

- One external Postgres (the compose service) and one dedicated test database
  (`daimon_test`), guarded by a name check so misconfiguration fails loudly.
- Each pytest worker owns one schema (`test_w<pid>_<8hex>`) built once per
  session; every connection of `db_engine` has `search_path` pinned to it.
- `db_clean` wipes every ORM table in that schema before each test; `db_session`
  is one checked-out connection on top of it. `@pytest.mark.fresh_schema` gives
  a test a private throwaway schema instead (for tests that run DDL).
"""

from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import datetime
from typing import Any

import pytest
from daimon.testing.db import (  # noqa: F401
    committing_sessionmaker,
    db_committing_pool,
    db_engine,
    db_nullpool_engine,
    db_session,
    db_session_factory,
)
from daimon.testing.db import (
    db_clean as db_clean,
)
from daimon.testing.db import (
    db_committing_engine as db_committing_engine,
)
from daimon.testing.db import (
    db_schema as db_schema,
)
from daimon.testing.hang_limit import hang_limit
from sqlalchemy import DateTime, literal_column, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.sql.elements import ColumnElement

from .turn_io_support import headless_identity, turn_io_used  # noqa: F401


@pytest.fixture(autouse=True)
def isolate_skill_reads() -> Iterator[None]:
    """Skill sizes are measured in the background and latest versions are remembered
    process-wide; neither may carry one test's fakes into the next."""
    from daimon.core.skills.latest_versions import LATEST_VERSIONS
    from daimon.core.turn.session_skills import cancel_pending_measures

    LATEST_VERSIONS.clear()
    yield
    cancel_pending_measures()
    LATEST_VERSIONS.clear()


class OriginClock:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        table_sql: str,
        clock_sql: str,
        initial: datetime,
    ) -> None:
        self.sessions = sessions
        self.table_sql = table_sql
        self.clock_sql = clock_sql
        self.instant = initial

    def now(self) -> datetime:
        return self.instant

    async def set(self, instant: datetime) -> None:
        assert instant.utcoffset() is not None and instant >= self.instant
        async with self.sessions.begin() as db:
            returned = (
                await db.execute(
                    text(
                        f"UPDATE {self.table_sql} SET instant = :instant WHERE singleton RETURNING instant"
                    ),
                    {"instant": instant},
                )
            ).scalar_one()
            assert returned == instant
        self.instant = instant

    async def read(self, db: AsyncSession) -> datetime:
        instant = await db.scalar(text(f"SELECT {self.clock_sql}"))
        assert isinstance(instant, datetime) and instant.utcoffset() is not None
        return instant


OriginClockFactory = Callable[[datetime], AbstractAsyncContextManager[OriginClock]]


@pytest.fixture
def origin_clock(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    db_schema: str,
    monkeypatch: pytest.MonkeyPatch,
) -> OriginClockFactory:
    from daimon.core.stores import mux_state, turn_origins

    @asynccontextmanager
    async def install(initial: datetime) -> AsyncIterator[OriginClock]:
        assert initial.utcoffset() is not None
        suffix = uuid.uuid4().hex
        table_name = f"origin_clock_{suffix}"
        function_name = f"read_origin_clock_{suffix}"
        for name in (db_schema, table_name, function_name):
            assert re.fullmatch(r"[a-z_][a-z0-9_]*", name), name
        table_sql = f'"{db_schema}"."{table_name}"'
        clock_sql = f'"{db_schema}"."{function_name}"()'
        sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
        clock = OriginClock(sessions, table_sql, clock_sql, initial)
        real_func = turn_origins.func

        class OriginFunctions:
            def clock_timestamp(self, **_: object) -> ColumnElement[datetime]:
                return literal_column(clock_sql, type_=DateTime(timezone=True))

            def __getattr__(self, name: str) -> Any:
                return getattr(real_func, name)

        installed = False
        try:
            async with sessions.begin() as db:
                await db.execute(
                    text(f"""
                    CREATE TABLE {table_sql} (
                        singleton boolean PRIMARY KEY CHECK (singleton),
                        instant timestamptz NOT NULL
                    )
                """)
                )
                await db.execute(
                    text(f"INSERT INTO {table_sql} (singleton, instant) VALUES (TRUE, :instant)"),
                    {"instant": initial},
                )
                await db.execute(
                    text(f"""
                    CREATE FUNCTION {clock_sql}
                    RETURNS timestamptz
                    LANGUAGE plpgsql
                    VOLATILE
                    AS $origin_clock$
                    DECLARE
                        sampled timestamptz;
                    BEGIN
                        SELECT instant INTO STRICT sampled
                        FROM {table_sql}
                        WHERE singleton;
                        RETURN sampled;
                    END
                    $origin_clock$
                """)
                )
            installed = True
            with monkeypatch.context() as patch:
                patch.setattr(turn_origins, "func", OriginFunctions())
                patch.setattr(mux_state, "database_clock", clock.read)
                yield clock
        finally:
            if installed:
                async with sessions.begin() as db:
                    await db.execute(text(f"DROP FUNCTION IF EXISTS {clock_sql}"))
                    await db.execute(text(f"DROP TABLE IF EXISTS {table_sql}"))

    return install


async def wait_for_origin_lock(
    sessions: async_sessionmaker[AsyncSession], *, blocker: int, waiter: int
) -> None:
    # Without the waiter's pid the shared helper would accept any backend the blocker holds up.
    assert isinstance(waiter, int), "the waiting backend's pid is not known yet"
    await wait_for_pg_blocker(
        sessions,
        blocker=blocker,
        waiter=waiter,
        boundary=f"backend {waiter} to wait for backend {blocker}",
    )


async def wait_for_pg_blocker[T](
    sessions: async_sessionmaker[AsyncSession],
    *,
    blocker: int,
    work: asyncio.Future[T] | None = None,
    boundary: str,
    waiter: int | None = None,
    count: int = 1,
) -> None:
    """See distinct backends waiting on the holder, including its lock queue."""
    statement = (
        text("SELECT :blocker = ANY(pg_blocking_pids(:waiter))")
        if waiter is not None
        else text("""
            WITH RECURSIVE blocked(pid) AS (
                SELECT CAST(:blocker AS integer)
                UNION
                SELECT activity.pid
                FROM pg_stat_activity AS activity
                JOIN blocked ON blocked.pid = ANY(pg_blocking_pids(activity.pid))
                WHERE activity.wait_event_type = 'Lock'
            )
            SELECT count(*) - 1 FROM blocked
        """)
    )
    params = {"blocker": blocker, "waiter": waiter}
    async with hang_limit(boundary):
        while True:
            if work is not None and work.done():
                if work.cancelled():
                    raise AssertionError(f"{boundary}: worker was cancelled")
                raise AssertionError(f"{boundary}: worker ended without waiting: {work.result()!r}")
            # pg_stat_activity is fixed at a transaction's first read. Each poll must
            # close its transaction so a backend that connected later can appear.
            async with sessions() as watcher:
                blocked = await watcher.scalar(statement, params)
                if blocked is not None and blocked >= count:
                    return
            await asyncio.sleep(0.01)
