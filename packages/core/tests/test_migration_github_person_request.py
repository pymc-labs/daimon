"""The saved personal wait is nullable for requests made before this migration."""

from __future__ import annotations

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, inspect, text
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.fresh_schema
async def test_personal_request_wait_column_round_trip(db_session: AsyncSession) -> None:
    connection = await db_session.connection()
    migration = load_migration("github_person_request")

    def cycle(sync: Connection) -> None:
        schema = sync.scalar(text("SELECT current_schema()"))
        with Operations.context(MigrationContext.configure(sync)):
            migration.downgrade()
            assert "waits_for" not in {
                column["name"]
                for column in inspect(sync).get_columns("github_access_requests", schema=schema)
            }
            migration.upgrade()
        columns = {
            column["name"]: column
            for column in inspect(sync).get_columns("github_access_requests", schema=schema)
        }
        assert columns["waits_for"]["nullable"]

    await connection.run_sync(cycle)
