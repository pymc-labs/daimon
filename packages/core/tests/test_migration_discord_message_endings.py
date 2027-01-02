"""The migration that records how a Discord message ended: a cut-off run."""

from __future__ import annotations

import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import Base
from daimon.testing.factories import make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.fresh_schema
async def test_a_retry_after_a_cut_off_run_finishes_the_migration(
    db_session: AsyncSession,
) -> None:
    migration = load_migration("discord_message_endings")

    def index(sync: Connection) -> tuple[str, bool] | None:
        found = sync.execute(
            text(
                "SELECT indexdef, indisvalid FROM pg_indexes"
                " JOIN pg_index ON indexrelid = to_regclass(indexname)"
                " WHERE schemaname = current_schema() AND indexname = :name"
            ),
            {"name": migration.INDEX},
        ).one_or_none()
        return None if found is None else (found[0], found[1])

    def cut_off_then_retried(sync: Connection) -> None:
        model = index(sync)
        assert model is not None and model[1]
        sync.commit()
        context = MigrationContext.configure(sync)
        for left in ("no index", "an invalid index"):
            with context.begin_transaction(), Operations.context(context):
                migration.downgrade()
                assert index(sync) is None
                migration.add_columns()
                if left == "an invalid index":
                    with context.autocommit_block():
                        sync.execute(
                            text(
                                f"INSERT INTO {migration.TABLE}"
                                " (tenant_id, channel_id, message_id, owner_key)"
                                " SELECT id, '1', 'x', 1 FROM tenants"
                            )
                        )
                        with pytest.raises(DBAPIError, match="invalid input syntax"):
                            sync.execute(
                                text(
                                    f"CREATE INDEX CONCURRENTLY {migration.INDEX}"
                                    f" ON {migration.TABLE} ((message_id::bigint))"
                                )
                            )
                    broken = index(sync)
                    assert broken is not None and not broken[1]
                migration.upgrade()
                assert index(sync) == model, left
                differences = compare_metadata(MigrationContext.configure(sync), Base.metadata)
                assert not [d for d in differences if migration.TABLE in str(d)], differences

    await make_tenant(db_session, platform="discord", workspace_id="1")
    await db_session.commit()
    connection = await db_session.connection()
    await connection.run_sync(cut_off_then_retried)
