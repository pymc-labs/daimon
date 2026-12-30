"""The grant column and its surface constraint survive a downgrade and upgrade."""

import uuid
from datetime import UTC, datetime

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core.stores.mcp_tokens import create_mcp_token_row
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, inspect, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.fresh_schema
async def test_contained_grant_migration_round_trip_and_null_surface(
    db_session: AsyncSession,
) -> None:
    migration = load_migration("contained_mcp_grant")
    connection = await db_session.connection()

    def run(sync: Connection, step: str) -> None:
        with Operations.context(MigrationContext.configure(sync)):
            getattr(migration, step)()

    await connection.run_sync(run, "downgrade")
    assert "contained" not in {
        column["name"]
        for column in await connection.run_sync(lambda c: inspect(c).get_columns("mcp_tokens"))
    }
    await connection.run_sync(run, "upgrade")
    assert "contained" in {
        column["name"]
        for column in await connection.run_sync(lambda c: inspect(c).get_columns("mcp_tokens"))
    }

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    token_id = uuid.uuid4()
    await create_mcp_token_row(
        db_session,
        jti=token_id,
        tenant_id=tenant.id,
        account_id=account.id,
        agent_id=str(uuid.uuid4()),
        label="turn",
        created_at=datetime.now(UTC),
    )
    with pytest.raises(IntegrityError):
        async with db_session.begin_nested():
            await db_session.execute(
                text("UPDATE mcp_tokens SET contained = '{}'::jsonb WHERE jti = :jti"),
                {"jti": token_id},
            )
