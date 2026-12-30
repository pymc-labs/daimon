"""The provider delete queue can be added and removed while empty."""

from collections.abc import Callable

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, text
from sqlalchemy.ext.asyncio import AsyncSession


def _run(step: str) -> Callable[[Connection], None]:
    migration = load_migration("gemini_pending_deletes")

    def inner(sync: Connection) -> None:
        with Operations.context(MigrationContext.configure(sync)):
            getattr(migration, step)()

    return inner


@pytest.mark.fresh_schema
async def test_pending_deletes_migration_up_and_down(db_session: AsyncSession) -> None:
    connection = await db_session.connection()
    exists = text(
        "SELECT EXISTS (SELECT 1 FROM pg_tables WHERE schemaname = current_schema() AND tablename = 'gemini_pending_deletes')"
    )
    await connection.run_sync(_run("downgrade"))
    assert not await db_session.scalar(exists)
    await connection.run_sync(_run("upgrade"))
    assert await db_session.scalar(exists)
