"""The workspace members migration: down/up cycle, and its DDL matches the model."""

import importlib.util
from pathlib import Path
from types import ModuleType

import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import Base
from sqlalchemy import Connection, inspect, text
from sqlalchemy.ext.asyncio import AsyncSession

_TABLES = ("workspace_members", "workspace_member_syncs")


def migration(name: str = "0156_workspace_members") -> ModuleType:
    path = Path(__file__).parents[1] / f"alembic/versions/{name}.py"
    spec = importlib.util.spec_from_file_location(f"migration_{name}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_migration_follows_the_web_oidc_tokens_migration() -> None:
    assert migration().down_revision == "0155_web_oidc_tokens"


@pytest.mark.fresh_schema
async def test_workspace_members_migration_down_up_matches_the_model(
    db_session: AsyncSession,
) -> None:
    engine = db_session.bind.engine  # the session's schema, on a connection outside its transaction
    module = migration()
    # It adds a column to workspace_members after this one, so it is cycled too.
    later_one = migration("0298_connections")
    newest = migration("0301_connections_first_use")  # what it leaves behind 0298 takes away
    openings = migration("0302_connection_openings")

    def cycle(sync: Connection) -> None:
        # The index is built concurrently, which needs alembic to own each transaction.
        context = MigrationContext.configure(sync, opts={"transaction_per_migration": True})
        with Operations.context(context):
            with context.begin_transaction(_per_migration=True):
                openings.downgrade()
                newest.downgrade()
                later_one.downgrade()
                module.downgrade()
            here = sync.scalar(text("SELECT current_schema()"))
            assert not set(_TABLES) & set(inspect(sync).get_table_names(schema=here))
            sync.commit()
            with context.begin_transaction(_per_migration=True):
                module.upgrade()
                later_one.upgrade()
                newest.upgrade()
                openings.upgrade()
            inspector = inspect(sync)
            for table in _TABLES:
                columns = [c["name"] for c in inspector.get_columns(table, schema=here)]
                # `role_ids` arrives with 0220, after this migration.
                expected = [
                    name
                    for name in (c.name for c in Base.metadata.tables[table].columns)
                    if name != "role_ids"
                ]
                assert columns == expected, table
            indexes = {i["name"] for i in inspector.get_indexes("platform_principals", schema=here)}
            assert "ix_platform_principals_account_id" in indexes, "the account lookup is indexed"
            differences = compare_metadata(MigrationContext.configure(sync), Base.metadata)
            touched = (*_TABLES, "ix_platform_principals_account_id")
            later = [d for d in differences if "role_ids" not in str(d)]
            assert not [d for d in later if any(t in str(d) for t in touched)], differences
            sync.commit()

    async with engine.connect() as connection:
        await connection.run_sync(cycle)
