"""The connection that wakes loops ends with its process, whatever the network does."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, cast

import asyncpg  # pyright: ignore[reportMissingTypeStubs]
import pytest
from daimon.core import pg_listen
from daimon.core.pg_listen import listen
from daimon.testing.database_network import Network, through_a_network
from daimon.testing.eventually import eventually
from daimon.testing.hang_limit import hang_limit
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.pool import AsyncAdaptedQueuePool


@asynccontextmanager
async def _listening(
    direct: AsyncEngine,
) -> AsyncIterator[tuple[Network, AsyncEngine, asyncio.Task[None]]]:
    """A listener that hears its channel, on a pooled connection as in every service."""
    heard = asyncio.Event()
    async with through_a_network(direct, AsyncAdaptedQueuePool) as (path, engine):
        listener = asyncio.create_task(
            listen(async_sessionmaker(engine), {"wake_me": heard, "and_me": heard})
        )

        async def awake() -> bool:
            async with direct.begin() as connection:
                await connection.execute(text("NOTIFY wake_me"))
            return heard.is_set()

        try:
            assert await eventually(awake)
            yield path, engine, listener
        finally:
            path.let_go.set()  # so that a listener without a limit ends too
            listener.cancel()
            async with hang_limit("the listener to end"):
                await asyncio.wait({listener})


async def test_a_listener_ends_though_its_connection_went_silent(
    db_nullpool_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The server never answers what ends the listening, and the driver waits for it."""
    async with _listening(db_nullpool_engine) as (path, _, listener):
        path.stall(lambda sql: "UNLISTEN" in sql, "request", everywhere=True)
        with monkeypatch.context() as limits:
            limits.setattr(pg_listen, "CLOSE_S", 0.05)
            listener.cancel()
            await asyncio.wait({listener}, timeout=5)  # sleep-ok: a failure's wait
        assert listener.cancelled(), "it waited for the network, or listens again"
        assert path.held.is_set() and path.clients == 0, "its connection is closed"


@pytest.mark.parametrize(
    ("fails", "error"),
    [
        ((asyncpg.Connection, "remove_listener"), ConnectionResetError("reset")),
        ((asyncpg.Connection, "remove_listener"), asyncpg.InterfaceError("closed")),
        ((AsyncSession, "close"), OperationalError("ROLLBACK", None, OSError("reset"))),
        ((AsyncSession, "close"), RuntimeError("not a lost connection")),
    ],
)
async def test_a_listener_that_is_stopped_ends_though_its_cleanup_fails(
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    fails: tuple[type, str],
    error: Exception,
) -> None:
    """A retry would listen again, in a process that waits for this to end."""
    failed: list[object] = []
    opened: list[object] = []
    works = getattr(*fails)
    add_listener = asyncpg.Connection.add_listener  # pyright: ignore[reportUnknownMemberType]

    async def add(connection: object, *given: object) -> None:
        opened.append(connection)
        await cast(Any, add_listener)(connection, *given)

    async def fail(*given: object) -> None:
        await works(*given)
        failed.append(given)
        raise error

    async with _listening(db_nullpool_engine) as (_, _, listener):
        with monkeypatch.context() as limits:
            limits.setattr(pg_listen, "RETRY_S", 0.01)
            limits.setattr(asyncpg.Connection, "add_listener", add)
            limits.setattr(*fails, fail)
            listener.cancel()
            await asyncio.wait({listener}, timeout=1)  # sleep-ok: a failure's wait
        assert listener.done() and listener.cancelled()
        assert opened == [], "it listens again"
        assert len(failed) == (2 if fails[1] == "remove_listener" else 1), (
            "each channel has its turn"
        )


async def test_a_listener_does_not_hide_an_error_of_another_kind() -> None:
    def broken() -> AsyncSession:
        raise RuntimeError("not a lost connection")

    async with hang_limit("the listener to end"):
        with pytest.raises(RuntimeError, match="not a lost connection"):
            await listen(cast(Any, broken), {"wake_me": asyncio.Event()})


async def test_a_listener_that_is_stopped_gives_its_connection_back(
    db_nullpool_engine: AsyncEngine,
) -> None:
    async with _listening(db_nullpool_engine) as (path, engine, listener):
        listener.cancel()
        async with hang_limit("the listener to end"):
            await asyncio.wait({listener})
        assert listener.cancelled() and path.clients == 1
        async with engine.connect() as connection:
            channels = await connection.scalar(text("SELECT count(*) FROM pg_listening_channels()"))
        assert (channels, path.opened) == (0, 1), "the same one, and it hears nothing any more"
