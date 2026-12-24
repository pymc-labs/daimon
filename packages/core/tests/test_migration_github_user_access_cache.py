"""The per-person GitHub access cache: its tables come and go with the migration, and its DDL
matches the models."""

import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import Base
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, inspect, text
from sqlalchemy.ext.asyncio import AsyncSession

TABLES = ("github_repo_facts", "github_account_access", "github_access_queue")


@pytest.mark.fresh_schema
async def test_the_cache_tables_round_trip_and_match_the_models(db_session: AsyncSession) -> None:
    connection = await db_session.connection()
    migration = load_migration("github_user_access_cache")

    def cycle(sync: Connection) -> None:
        here = sync.scalar(text("SELECT current_schema()"))
        with Operations.context(MigrationContext.configure(sync)):
            migration.downgrade()
            assert not set(TABLES) & set(inspect(sync).get_table_names(schema=here))
            migration.upgrade()
        for table in TABLES:
            columns = [c["name"] for c in inspect(sync).get_columns(table, schema=here)]
            assert columns == list(Base.metadata.tables[table].columns.keys()), table
        differences = compare_metadata(MigrationContext.configure(sync), Base.metadata)
        assert not [d for d in differences if any(t in str(d) for t in TABLES)], differences

    await connection.run_sync(cycle)
