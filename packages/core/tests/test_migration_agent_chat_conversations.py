"""The agent chat conversations migration: down/up cycle, and its DDL matches the model."""

import importlib.util
from pathlib import Path

import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import Base
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, inspect, text
from sqlalchemy.ext.asyncio import AsyncSession

TABLES = ("agent_chat_conversation", "agent_chat_bundle")


@pytest.mark.fresh_schema
async def test_agent_chat_migration_down_up_matches_the_model(db_session: AsyncSession) -> None:
    path = Path(__file__).parents[1] / "alembic/versions/0285_agent_chat_conversations.py"
    spec = importlib.util.spec_from_file_location("agent_chat_conversations_migration", path)
    assert spec is not None and spec.loader is not None, "the migration loads"
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    offers = load_migration("agent_chat_offers")
    processed = load_migration("agent_chat_processed_offers")
    connection = await db_session.connection()

    def cycle(sync: Connection) -> None:
        here = sync.scalar(text("SELECT current_schema()"))
        with Operations.context(MigrationContext.configure(sync)):
            module.downgrade()
            names = inspect(sync).get_table_names(schema=here)
            assert not set(TABLES) & set(names), "the downgrade drops both tables"
            module.upgrade()
            offers.upgrade()
            processed.upgrade()
            for table in TABLES:
                columns = [c["name"] for c in inspect(sync).get_columns(table, schema=here)]
                assert columns == list(Base.metadata.tables[table].columns.keys()), table
            differences = compare_metadata(MigrationContext.configure(sync), Base.metadata)
            assert not [d for d in differences if any(t in str(d) for t in TABLES)], differences

    await connection.run_sync(cycle)
