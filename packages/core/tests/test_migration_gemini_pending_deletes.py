"""The provider delete queue can be removed only while empty."""

from collections.abc import Callable
from uuid import uuid4

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.testing.factories import make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, text
from sqlalchemy.ext.asyncio import AsyncSession


def _run(step: str, *, slug: str = "gemini_pending_deletes") -> Callable[[Connection], None]:
    migration = load_migration(slug)

    def inner(sync: Connection) -> None:
        with Operations.context(MigrationContext.configure(sync)):
            getattr(migration, step)()

    return inner


@pytest.mark.fresh_schema
async def test_pending_deletes_migration_up_and_down(db_session: AsyncSession) -> None:
    connection = await db_session.connection()
    exists = text(
        "SELECT EXISTS (SELECT 1 FROM pg_tables WHERE schemaname = current_schema() AND tablename = 'gemini_pending_deletes')"
    )
    await connection.run_sync(_run("downgrade"))
    assert not await db_session.scalar(exists)
    await connection.run_sync(_run("upgrade"))
    assert await db_session.scalar(exists)
    tenant = await make_tenant(db_session)
    await db_session.execute(
        text(
            "INSERT INTO gemini_pending_deletes "
            "(tenant_id, account_id, project, kind, provider_id, key_digest) "
            "VALUES (:tenant, :account, 'project', 'interaction', 'run', 'saved-digest')"
        ),
        {"tenant": tenant.id, "account": uuid4()},
    )
    row = (
        await db_session.execute(
            text("SELECT key_digest, created_at, left_to_retention_at FROM gemini_pending_deletes")
        )
    ).one()
    assert row.key_digest == "saved-digest"
    assert row.created_at is not None and row.left_to_retention_at is None
    with pytest.raises(RuntimeError, match="must not be discarded"):
        await connection.run_sync(_run("downgrade"))
    assert await db_session.scalar(exists)
    await db_session.execute(text("DELETE FROM gemini_pending_deletes"))
    await connection.run_sync(_run("downgrade"))
    assert not await db_session.scalar(exists)
    await connection.run_sync(_run("upgrade"))


@pytest.mark.fresh_schema
async def test_delete_session_migration_up_and_down(db_session: AsyncSession) -> None:
    connection = await db_session.connection()
    column = text(
        "SELECT is_nullable FROM information_schema.columns "
        "WHERE table_schema = current_schema() AND table_name = 'gemini_pending_deletes' "
        "AND column_name = 'session_id'"
    )
    downgrade = _run("downgrade", slug="gemini_delete_session")
    upgrade = _run("upgrade", slug="gemini_delete_session")
    await connection.run_sync(downgrade)
    assert await db_session.scalar(column) is None
    await connection.run_sync(upgrade)
    assert await db_session.scalar(column) == "YES"
    await connection.run_sync(downgrade)
    assert await db_session.scalar(column) is None
    await connection.run_sync(upgrade)
    assert await db_session.scalar(column) == "YES"
