"""The Teams admissions migration: up/down/up, and its DDL matches the mapped table."""

import importlib.util
from pathlib import Path
from types import ModuleType

import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import Base
from sqlalchemy import Connection, inspect, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

TABLE = "teams_message_admissions"


def migration(slug: str) -> ModuleType:
    [path] = (Path(__file__).parents[1] / "alembic/versions").glob(f"*_{slug}.py")
    spec = importlib.util.spec_from_file_location(f"{slug}_migration", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.fresh_schema
async def test_teams_admissions_migration_upgrade_downgrade_upgrade_matches_the_model(
    db_session: AsyncSession,
) -> None:
    connection = await db_session.connection()
    created, extended = migration(TABLE), migration("teams_message_lifecycle")
    indexed = migration("teams_message_open_idx")

    def cycle(sync: Connection) -> None:
        here = sync.scalar(text("SELECT current_schema()"))
        with Operations.context(MigrationContext.configure(sync)):
            extended.downgrade()
            created.downgrade()
            assert TABLE not in inspect(sync).get_table_names(schema=here), "downgrade drops it"
            created.upgrade()
            extended.upgrade()
            # As its migration does, but that one cannot run inside this transaction.
            sync.execute(text(f"CREATE INDEX {indexed.INDEX} ON {indexed.DEFINITION}"))
            columns = [c["name"] for c in inspect(sync).get_columns(TABLE, schema=here)]
            assert columns == list(Base.metadata.tables[TABLE].columns.keys()), "column order"
            differences = compare_metadata(MigrationContext.configure(sync), Base.metadata)
            assert not [diff for diff in differences if TABLE in str(diff)], differences

    await connection.run_sync(cycle)


async def test_a_cut_off_build_of_the_open_index_is_built_again(db_session: AsyncSession) -> None:
    """A failed concurrent build leaves an invalid index of that name. It commits DDL, so the
    worker's schema is rebuilt once after it. The index is looked up in that schema alone:
    `public`, next on the search path, can hold a migrated copy."""
    connection = await db_session.connection()
    indexed = migration("teams_message_open_idx")
    valid = text(
        "SELECT indisvalid FROM pg_index"
        " WHERE indexrelid = to_regclass(quote_ident(current_schema()) || '.' || :name)"
    )
    name = {"name": indexed.INDEX}

    def cut_off_then_retried(sync: Connection) -> None:
        sync.commit()
        context = MigrationContext.configure(sync)
        with context.begin_transaction(), Operations.context(context):
            assert sync.scalar(valid, name) is True, "or the downgrade drops the one in public"
            indexed.downgrade()
            with context.autocommit_block():
                assert sync.scalar(valid, name) is None
                sync.execute(
                    text(
                        "INSERT INTO tenants (id, platform, external_id)"
                        " SELECT gen_random_uuid(), 'teams', n::text FROM generate_series(1, 2) n"
                    )
                )
                with pytest.raises(IntegrityError):
                    sync.execute(
                        text(
                            f"CREATE UNIQUE INDEX CONCURRENTLY {indexed.INDEX}"
                            " ON tenants (platform)"
                        )
                    )
                sync.execute(text("DELETE FROM tenants"))
                assert sync.scalar(valid, name) is False
            for _ in range(2):  # a finished migration run again changes nothing
                indexed.upgrade()
                assert sync.scalar(valid, name) is True
            differences = compare_metadata(MigrationContext.configure(sync), Base.metadata)
            assert not [diff for diff in differences if TABLE in str(diff)], differences
        sync.commit()

    await connection.run_sync(cut_off_then_retried)
