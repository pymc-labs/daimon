"""Verify the slow lookup indexes against the ORM schema and exercise retries."""

from __future__ import annotations

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.testing.factories import make_thread_session
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.fresh_schema
async def test_slow_lookup_indexes_roundtrip_and_retry(db_session: AsyncSession) -> None:
    migration = load_migration("slow_lookup_indexes")
    session_id = "shared-session"
    await make_thread_session(db_session, ma_session_id=session_id)
    await make_thread_session(db_session, ma_session_id=session_id)
    await db_session.commit()
    connection = await db_session.connection()

    def cycle(sync: Connection) -> None:
        def indexes() -> dict[str, tuple[str, bool]]:
            with sync.begin():
                rows = sync.execute(
                    text(
                        "SELECT indexname, indexdef, indisvalid FROM pg_indexes "
                        "JOIN pg_index ON indexrelid = to_regclass(indexname) "
                        "WHERE schemaname = current_schema() AND indexname = ANY(:names)"
                    ),
                    {"names": list(migration.INDEXES)},
                )
                return {name: (definition, valid) for name, definition, valid in rows}

        sync.commit()
        context = MigrationContext.configure(sync)
        with Operations.context(context):
            model = indexes()
            assert len(model) == 5
            assert "(account_id, tenant_id) WHERE" in model["ix_security_audit_account"][0]
            migration.downgrade()
            assert not indexes()
            migration.upgrade()
            assert indexes() == model
            migration.upgrade()
            assert indexes() == model

            index = "ix_thread_sessions_ma_session"
            with context.autocommit_block():
                sync.execute(text("DROP INDEX CONCURRENTLY ix_thread_sessions_ma_session"))
                with pytest.raises(IntegrityError, match="could not create unique index"):
                    sync.execute(
                        text(
                            "CREATE UNIQUE INDEX CONCURRENTLY ix_thread_sessions_ma_session "
                            "ON thread_sessions (ma_session_id)"
                        )
                    )
            assert not indexes()[index][1]
            migration.upgrade()
            assert indexes() == model

    await connection.run_sync(cycle)
