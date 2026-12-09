"""The data store as the MCP server holds it: its engine, from `DAIMON_DATA_STORE__URL`, and the
check of its login before the server takes a call.

Unset, there is no store and the demo chat's tool is not registered. Set, the server refuses
to start with a store that `daimon.core.data_store.open.check_data_store` refuses: a login that
reaches another database than the one its own sessions reach, a server that cannot tell which
database those are, or a login that is not safe to read under. Every process opens the store
by that one check. It creates nothing, and logs whether a search is by meaning as well as by
words: only where the migrate step added it (pgvector is installed) and the server was given an
embedder, which the default server is not.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass

from daimon.core.config import Settings
from daimon.core.data_store.open import check_data_store, data_store_engine
from daimon.data.embed import Embedder
from daimon.data.store import has_vector_search
from sqlalchemy.exc import UnboundExecutionError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.stdlib import BoundLogger, get_logger

__all__ = ["DataStore", "data_store_from", "data_store_ready", "prepare_data_store"]

log: BoundLogger = get_logger(__name__)

type MainSessions = async_sessionmaker[AsyncSession]
type PrepareData = Callable[[MainSessions, AsyncEngine], Awaitable[bool]]


async def prepare_data_store(main: MainSessions, data_engine: AsyncEngine) -> bool:
    """The store's check, on a connection of main's own sessions; a ``main`` whose database
    cannot be told is refused, never a reason to skip the check. Says whether the database
    searches by meaning."""
    async with main() as session:
        try:
            conn = await session.connection()
        except UnboundExecutionError:
            conn = None
        await check_data_store(conn, data_engine)
    async with data_engine.connect() as store_conn:
        return await has_vector_search(store_conn)


@dataclass(frozen=True)
class DataStore:
    """The store's engine and the check the server runs on it at start (it says whether the
    database searches by meaning)."""

    engine: AsyncEngine
    prepare: PrepareData = prepare_data_store


def data_store_from(settings: Settings, given: DataStore | None) -> DataStore | None:
    """``given``, else the store the settings name; None when they name none."""
    if given is not None:
        return given
    engine = data_store_engine(settings)
    return None if engine is None else DataStore(engine)


@asynccontextmanager
async def data_store_ready(
    main: MainSessions, store: DataStore | None, embedder: Embedder | None = None
) -> AsyncIterator[None]:
    """The server's lifespan around the store: checked before the first call, with one line
    saying whether a search is by meaning as well as by words (the database has it and the
    server has an ``embedder``), its pool closed at the end."""
    if store is None:
        yield
        return
    in_database = await store.prepare(main, store.engine)
    log.info("data_store_ready", search_by_meaning=in_database and embedder is not None)
    try:
        yield
    finally:
        await store.engine.dispose()
