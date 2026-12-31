"""The message workers migration: down and up again, and its DDL matches the mapped table."""

import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import Base
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, inspect, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

TABLE = "message_workers"


def _refused_modes(sync: Connection) -> list[str]:
    """Register one process per mode, naming no start; the modes the table refused."""
    refused: list[str] = []
    for key, mode in enumerate(("reader", "writer", "both")):
        try:
            with sync.begin_nested():
                sync.execute(
                    text(
                        "INSERT INTO message_workers (owner_key, platform, mode) "
                        "VALUES (:key, 'x', :mode)"
                    ),
                    {"key": key, "mode": mode},
                )
        except IntegrityError:
            refused.append(mode)
    return refused


@pytest.mark.fresh_schema
async def test_message_workers_migration_matches_the_model(db_session: AsyncSession) -> None:
    connection = await db_session.connection()
    migration = load_migration("message_workers")

    def cycle(sync: Connection) -> None:
        here = sync.scalar(text("SELECT current_schema()"))
        with Operations.context(MigrationContext.configure(sync)):
            migration.downgrade()
            assert TABLE not in inspect(sync).get_table_names(schema=here), "downgrade drops it"
            migration.upgrade()
            columns = {c["name"]: c for c in inspect(sync).get_columns(TABLE, schema=here)}
            assert list(columns) == list(Base.metadata.tables[TABLE].columns.keys())
            assert columns["owner_key"]["default"] is None, "a process brings its own key"
            [check] = inspect(sync).get_check_constraints(TABLE, schema=here)
            assert check["name"] == "ck_message_workers_mode"
            assert _refused_modes(sync) == ["both"]
            stamped = sync.scalars(
                text("SELECT count(*) FROM message_workers WHERE started_at = now()")
            )
            assert stamped.one() == 2, "a process that names no start gets the database's time"
            differences = compare_metadata(MigrationContext.configure(sync), Base.metadata)
            assert not [diff for diff in differences if TABLE in str(diff)], differences

    await connection.run_sync(cycle)
