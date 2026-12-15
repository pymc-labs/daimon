"""The away statuses migration: down/up cycle, and its DDL matches the models."""

import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import Base
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, inspect, text
from sqlalchemy.ext.asyncio import AsyncSession

_TABLES = ("away_statuses", "away_returns")


@pytest.mark.fresh_schema
async def test_away_migration_down_up_matches_the_models(db_session: AsyncSession) -> None:
    connection = await db_session.connection()
    module = load_migration("away_statuses")

    def cycle(sync: Connection) -> None:
        here = sync.scalar(text("SELECT current_schema()"))
        with Operations.context(MigrationContext.configure(sync)):
            module.downgrade()
            assert not set(_TABLES) & set(inspect(sync).get_table_names(schema=here))
            module.upgrade()
            inspector = inspect(sync)
            for table in _TABLES:
                columns = [c["name"] for c in inspector.get_columns(table, schema=here)]
                assert columns == list(Base.metadata.tables[table].columns.keys()), table
            differences = compare_metadata(MigrationContext.configure(sync), Base.metadata)
            assert not [d for d in differences if any(name in str(d) for name in _TABLES)], (
                differences
            )

    await connection.run_sync(cycle)
