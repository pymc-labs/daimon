"""The data store as every process opens it: its engine from the settings, and the check of
its login before the first use.

The store lives in Daimon's own database under its own login. ``open_data_store`` builds the
engine ``DAIMON_DATA_STORE__URL`` names and refuses to hand it out when the login reaches
another database than main's own (``check_same_database``), when main's database cannot be
told, or when the login is not safe to read or write under (``check_data_login``): a read binds
main's per-room rules only when it reads them in its own transaction. The MCP server, the copy
worker, the operator's commands and the Discord process open the store this one way.
"""

from __future__ import annotations

from daimon.core.config import Settings
from daimon.core.data_store.login import (
    DataLoginError,
    LoginProblem,
    all_rows,
    audit_read_role,
    check_data_login,
    check_same_database,
    first_row,
)
from daimon.core.data_store.roles import (
    BadRolePrefix,
    app_role,
    reader_role,
    use_role_prefix,
    view_owner_role,
    writer_role,
)
from daimon.core.db import build_engine
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

__all__ = [
    "BadRolePrefix",
    "DataLoginError",
    "LoginProblem",
    "all_rows",
    "app_role",
    "audit_read_role",
    "check_data_login",
    "check_data_store",
    "check_same_database",
    "data_store_engine",
    "first_row",
    "open_data_store",
    "reader_role",
    "use_role_prefix",
    "view_owner_role",
    "writer_role",
]

_UNKNOWN = (
    "DAIMON_DATA_STORE__URL is set, but this process cannot tell which database is Daimon's "
    "own, so it cannot check that the data store is in it. Set DAIMON_DATABASE__URL, or "
    "start it with a database connection bound to Daimon's database."
)


def data_store_engine(settings: Settings) -> AsyncEngine | None:
    """The store's engine, unchecked, with the role names its migration gave the roles; None
    when the settings name no store."""
    if settings.data_store.url is None:
        return None
    use_role_prefix(settings.data_store.role_prefix)
    return build_engine(settings.data_store.url.get_secret_value(), pool_size=2, max_overflow=2)


async def check_data_store(main: AsyncConnection | None, store: AsyncEngine) -> None:
    """Refuse a store that is not in the database ``main`` (a connection of main's own)
    reaches, a ``main`` that cannot be told (never a reason to skip the check), and a store
    login that is not safe to read under."""
    if main is None:
        raise DataLoginError("unknown_database", _UNKNOWN)
    await check_same_database(main, store)
    await check_data_login(store)


async def open_data_store(settings: Settings, main: AsyncEngine | None) -> AsyncEngine | None:
    """The store's engine, checked against main's database (``main``) before it is handed
    out; None when the settings name no store. A store that fails the check is closed and
    the error raised: the caller refuses to start."""
    store = data_store_engine(settings)
    if store is None:
        return None
    try:
        if main is None:
            await check_data_store(None, store)
        else:
            async with main.connect() as conn:
                await check_data_store(conn, store)
    except BaseException:
        await store.dispose()
        raise
    return store
