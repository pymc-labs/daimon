"""The data store as the MCP server holds it: its engine, from `DAIMON_DATA_STORE__URL`, and the
check of its login before the server takes a call.

Unset, there is no store and the demo chat's tool is not registered. Set, the server refuses
to start with a login that reaches another database than the one its own sessions reach
(`check_same_database`), when it cannot tell which database those are, or with a login that is
not safe to read under (`check_data_login`): a read binds main's per-room rules only when it
reads them in its own transaction. It creates nothing: where the migrate step did not add the
search by meaning (no pgvector), it logs that and searches by words only.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass

from daimon.core.config import DataStoreSettings
from daimon.core.db import build_engine
from daimon.data.store import (
    DataLoginError,
    check_data_login,
    check_same_database,
    has_vector_search,
    use_role_prefix,
)
from sqlalchemy.exc import UnboundExecutionError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.stdlib import BoundLogger, get_logger

__all__ = ["DataStore", "data_store_from", "data_store_ready", "prepare_data_store"]

log: BoundLogger = get_logger(__name__)

type MainSessions = async_sessionmaker[AsyncSession]
type PrepareData = Callable[[MainSessions, AsyncEngine], Awaitable[None]]

_UNKNOWN = (
    "DAIMON_DATA_STORE__URL is set, but this server cannot tell which database is Daimon's "
    "own, so it cannot check that the data store is in it. Set DAIMON_DATABASE__URL, or "
    "start the server with a database connection bound to Daimon's database."
)


async def prepare_data_store(main: MainSessions, data_engine: AsyncEngine) -> None:
    """Refuse a store that is not in the database ``main``'s sessions reach, a ``main`` whose
    database cannot be told (never a reason to skip the check), and a store login that is not
    safe to read under."""
    async with main() as session:
        try:
            conn = await session.connection()
        except UnboundExecutionError as exc:
            raise DataLoginError("unknown_database", _UNKNOWN) from exc
        await check_same_database(conn, data_engine)
    await check_data_login(data_engine)
    async with data_engine.connect() as conn:
        by_meaning = await has_vector_search(conn)
    log.info("data_store_ready", search_by_meaning=by_meaning)


@dataclass(frozen=True)
class DataStore:
    """The store's engine and the check the server runs on it at start."""

    engine: AsyncEngine
    prepare: PrepareData = prepare_data_store


def data_store_from(settings: DataStoreSettings, given: DataStore | None) -> DataStore | None:
    """``given``, else the store the settings name; None when they name none."""
    if given is not None or settings.url is None:
        return given
    use_role_prefix(settings.role_prefix)
    return DataStore(build_engine(settings.url.get_secret_value(), pool_size=2, max_overflow=2))


@asynccontextmanager
async def data_store_ready(main: MainSessions, store: DataStore | None) -> AsyncIterator[None]:
    """The server's lifespan around the store: checked before the first call, its pool closed
    at the end."""
    if store is None:
        yield
        return
    await store.prepare(main, store.engine)
    try:
        yield
    finally:
        await store.engine.dispose()
