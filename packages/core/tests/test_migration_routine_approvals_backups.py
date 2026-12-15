"""The routine approval and rewording backup tables come and go with their migration."""

from collections.abc import Callable

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, text
from sqlalchemy.ext.asyncio import AsyncSession

TABLES = {"routine_tool_approvals", "prompt_rewrite_backups"}


def _run(step: str) -> Callable[[Connection], None]:
    migration = load_migration("routine_approvals_backups")

    def inner(sync: Connection) -> None:
        with Operations.context(MigrationContext.configure(sync)):
            getattr(migration, step)()

    return inner


async def _tables(session: AsyncSession) -> set[str]:
    rows = await session.execute(
        text(
            "SELECT table_name FROM information_schema.tables"
            " WHERE table_schema = current_schema() AND table_name = ANY(:names)"
        ),
        {"names": sorted(TABLES)},
    )
    return set(rows.scalars())


@pytest.mark.fresh_schema
async def test_the_tables_round_trip(db_session: AsyncSession) -> None:
    connection = await db_session.connection()
    assert await _tables(db_session) == TABLES, "the models have them"
    await connection.run_sync(_run("downgrade"))
    assert await _tables(db_session) == set()
    await connection.run_sync(_run("upgrade"))
    assert await _tables(db_session) == TABLES
