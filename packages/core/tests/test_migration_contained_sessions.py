"""The table of contained sessions goes up and down."""

from collections.abc import Callable

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import Account, Tenant
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, delete, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession


def _run(step: str) -> Callable[[Connection], None]:
    migration = load_migration("contained_sessions")

    def inner(sync: Connection) -> None:
        with Operations.context(MigrationContext.configure(sync)):
            getattr(migration, step)()

    return inner


@pytest.mark.fresh_schema
async def test_contained_sessions_migration_up_and_down(db_session: AsyncSession) -> None:
    connection = await db_session.connection()
    indexes = text(
        "SELECT indexname FROM pg_indexes WHERE schemaname = current_schema() "
        "AND tablename = 'contained_sessions' ORDER BY indexname"
    )
    made = [
        "contained_sessions_pkey",
        "ix_contained_sessions_account_id",
        "uq_contained_sessions_run",
    ]
    assert (await db_session.scalars(indexes)).all() == made
    await connection.run_sync(_run("downgrade"))
    assert (await db_session.scalars(indexes)).all() == []
    await connection.run_sync(_run("upgrade"))
    assert (await db_session.scalars(indexes)).all() == made
    tenant, other = await make_tenant(db_session), await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    add = text(
        "INSERT INTO contained_sessions (tenant_id, session_id, account_id, kind, run_id) "
        "VALUES (:tenant, :session, :account, 'private_job', "
        "'00000000-0000-0000-0000-000000000001')"
    )
    ids = text("SELECT session_id FROM contained_sessions ORDER BY session_id")
    await db_session.execute(add, {"tenant": tenant.id, "session": "a", "account": account.id})
    row = (
        await db_session.execute(
            text("SELECT replaces, created_at, request_posted_at, surface FROM contained_sessions")
        )
    ).one()
    assert row.created_at is not None
    assert (row.replaces, row.request_posted_at, row.surface) == (None, None, None)
    with pytest.raises(IntegrityError, match="uq_contained_sessions_run"):
        async with db_session.begin_nested():
            await db_session.execute(
                add, {"tenant": tenant.id, "session": "second first", "account": account.id}
            )
    # Its account is another workspace's, so that only its workspace takes this row with it.
    await db_session.execute(add, {"tenant": other.id, "session": "b", "account": account.id})
    assert (await db_session.scalars(ids)).all() == ["a", "b"]
    await db_session.execute(delete(Tenant).where(Tenant.id == other.id))
    assert (await db_session.scalars(ids)).all() == ["a"]
    await db_session.execute(delete(Account).where(Account.id == account.id))
    assert (await db_session.scalars(ids)).all() == []
    await connection.run_sync(_run("downgrade"))
    assert (await db_session.scalars(indexes)).all() == []
    await connection.run_sync(_run("upgrade"))
