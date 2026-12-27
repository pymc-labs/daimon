from __future__ import annotations

import pytest
from daimon.core.db import (
    MIGRATE_HINT,
    build_engine,
    build_session_factory,
    ensure_database_migrated,
)
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)


def test_build_engine_hides_bound_parameters_in_errors() -> None:
    """SQL errors must not carry bound values (agent keys, tokens) into logs."""
    engine = build_engine("postgresql+asyncpg://u:p@localhost:1/d")

    assert engine.sync_engine.hide_parameters is True


async def test_ensure_database_migrated_when_no_tables_exist_then_exits_with_the_command(
    db_engine: AsyncEngine,
) -> None:
    empty = create_async_engine(
        db_engine.url, connect_args={"server_settings": {"search_path": "pg_catalog"}}
    )
    try:
        with pytest.raises(SystemExit) as stopped:
            await ensure_database_migrated(async_sessionmaker(empty))
    finally:
        await empty.dispose()
    assert stopped.value.code == MIGRATE_HINT, "the operator reads the command, not a traceback"


async def test_ensure_database_migrated_when_migrated_then_returns(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await ensure_database_migrated(db_session_factory)


async def test_ensure_database_migrated_when_unreachable_then_leaves_it_to_the_caller() -> None:
    engine = build_engine("postgresql+asyncpg://u:p@127.0.0.1:1/d")
    try:
        await ensure_database_migrated(build_session_factory(engine, allow_plaintext=True))
    finally:
        await engine.dispose()
