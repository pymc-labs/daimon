"""Retries leave a concurrent GitHub token index build alone."""

import asyncio

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, text
from sqlalchemy.ext.asyncio import AsyncEngine

_INDEX = "ix_github_issued_tokens_live_expiry"


@pytest.mark.fresh_schema
async def test_retry_leaves_an_active_index_build_alone(db_nullpool_engine: AsyncEngine) -> None:
    migration = load_migration("github_token_expiry_idx")

    def upgrade(connection: Connection) -> None:
        context = MigrationContext.configure(connection)
        with Operations.context(context):
            migration.upgrade()

    async with (
        db_nullpool_engine.connect() as writer,
        db_nullpool_engine.connect() as build,
        db_nullpool_engine.connect() as retry,
    ):
        await retry.execute(text(f"DROP INDEX {_INDEX}"))
        await retry.execute(text("SET lock_timeout = '100ms'"))
        await retry.commit()
        await writer.execute(text("LOCK TABLE github_issued_tokens IN ROW EXCLUSIVE MODE"))
        build = await build.execution_options(isolation_level="AUTOCOMMIT")
        task = asyncio.create_task(
            build.execute(
                text(
                    f"CREATE INDEX CONCURRENTLY {_INDEX} ON github_issued_tokens "
                    "(expires_at) WHERE status IN ('stored', 'delivered')"
                )
            )
        )
        try:
            async with asyncio.timeout(2):
                while not await retry.scalar(
                    text(
                        "SELECT EXISTS (SELECT 1 FROM pg_stat_progress_create_index "
                        "WHERE index_relid = to_regclass(:name))"
                    ),
                    {"name": _INDEX},
                ):
                    if task.done():
                        task.result()
                        pytest.fail("the index built without waiting for the writer")
                    await retry.rollback()
                    await asyncio.sleep(0.01)
            await retry.rollback()
            with pytest.raises(RuntimeError, match="Index build .* is still running"):
                await retry.run_sync(upgrade)
        finally:
            await writer.rollback()
            await asyncio.wait_for(task, timeout=2)

        await retry.rollback()
        await retry.run_sync(upgrade)
        assert await retry.scalar(
            text("SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass(:name)"),
            {"name": _INDEX},
        )
