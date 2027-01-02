"""One LISTEN connection that wakes loops: each NOTIFY on a channel sets that channel's event."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Mapping

import asyncpg  # pyright: ignore[reportMissingTypeStubs]
import structlog
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

RETRY_S = 5.0
# What ends the listening goes over the same connection. The driver waits for its answer without
# a limit, and a service's stop waits for the listener.
CLOSE_S = 2.0
_LOST = (OSError, SQLAlchemyError, asyncpg.PostgresError, asyncpg.InterfaceError)


async def listen(
    sessions: async_sessionmaker[AsyncSession], wake: Mapping[str, asyncio.Event]
) -> None:
    """Set `wake`'s events until cancelled, over one pooled connection held throughout. A lost
    connection is reopened; a caller keeps its own poll for what it missed meanwhile."""
    while True:
        try:
            await _listen_once(sessions, wake)
        except Exception as err:
            if (task := asyncio.current_task()) is not None and task.cancelling():
                # It was told to end, and its session or connection failed as it closed.
                raise asyncio.CancelledError from err
            if not isinstance(err, _LOST):
                raise
            log.warning("pg_listen.lost", channels=sorted(wake), err_type=type(err).__name__)
        await asyncio.sleep(RETRY_S)


async def _listen_once(
    sessions: async_sessionmaker[AsyncSession], wake: Mapping[str, asyncio.Event]
) -> None:
    def on_notify(_conn: object, _pid: int, channel: str, _payload: str) -> None:
        if (event := wake.get(channel)) is not None:
            event.set()

    async with sessions() as session:
        conn = await session.connection()
        raw = (await conn.get_raw_connection()).driver_connection
        if raw is None:
            return
        lost = asyncio.Event()

        def on_lost(_conn: object) -> None:
            lost.set()

        raw.add_termination_listener(on_lost)
        for channel in wake:
            await raw.add_listener(channel, on_notify)
        try:
            await lost.wait()
        finally:
            cut = asyncio.get_running_loop().call_later(CLOSE_S, raw.terminate)
            try:
                for channel in wake:  # does nothing once the connection is closed
                    with contextlib.suppress(*_LOST):
                        await raw.remove_listener(channel, on_notify)
            finally:
                cut.cancel()
