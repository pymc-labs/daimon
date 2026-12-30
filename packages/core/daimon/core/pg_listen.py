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


async def listen(
    sessions: async_sessionmaker[AsyncSession], wake: Mapping[str, asyncio.Event]
) -> None:
    """Set `wake`'s events until cancelled, over one pooled connection held throughout. A lost
    connection is reopened; a caller keeps its own poll for what it missed meanwhile."""
    while True:
        try:
            await _listen_once(sessions, wake)
        except (OSError, SQLAlchemyError, asyncpg.PostgresError, asyncpg.InterfaceError) as err:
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
            if not raw.is_closed():
                for channel in wake:
                    with contextlib.suppress(asyncpg.PostgresError):
                        await raw.remove_listener(channel, on_notify)
