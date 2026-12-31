"""The DM memory flag can be omitted from an insert after upgrade."""

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.testing.factories import make_account, make_dm_conversation, make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.fresh_schema
async def test_dm_memory_default_upgrade_and_downgrade(db_session: AsyncSession) -> None:
    migration = load_migration("dm_memory_default")

    def upgrade(connection: Connection) -> None:
        with Operations.context(MigrationContext.configure(connection)):
            migration.upgrade()

    def downgrade(connection: Connection) -> None:
        with Operations.context(MigrationContext.configure(connection)):
            migration.downgrade()

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_dm_conversation(
        db_session, tenant=tenant, account_id=account.id, route_key="old-off"
    )
    await make_dm_conversation(db_session, tenant=tenant, account_id=account.id, route_key="old-on")
    await db_session.execute(
        text(
            "UPDATE direct_message_conversations SET memory_read_only = true"
            " WHERE route_key = 'old-on'"
        )
    )
    existing = text(
        "SELECT route_key, memory_read_only FROM direct_message_conversations "
        "WHERE route_key IN ('old-off', 'old-on') ORDER BY route_key"
    )
    insert = text(
        "INSERT INTO direct_message_conversations "
        "(platform, route_key, external_user_id, tenant_id, account_id, workspace_id,"
        " channel_id, scope_id, source_url, context, history, recent_message_ids) "
        "VALUES ('discord', :route, 'user', :tenant, :account, 'workspace',"
        " 'dm', 'dm:1', 'https://example.com/source', '', '[]', '{}') "
        "RETURNING memory_read_only"
    )

    connection = await db_session.connection()
    await connection.run_sync(downgrade)
    await connection.run_sync(upgrade)
    assert (
        await db_session.scalar(
            insert, {"route": "upgraded", "tenant": tenant.id, "account": account.id}
        )
        is False
    )
    assert (await db_session.execute(existing)).all() == [("old-off", False), ("old-on", True)]

    await connection.run_sync(downgrade)
    with pytest.raises(IntegrityError, match="memory_read_only"):
        async with db_session.begin_nested():
            await db_session.execute(
                insert, {"route": "downgraded", "tenant": tenant.id, "account": account.id}
            )
    assert (await db_session.execute(existing)).all() == [("old-off", False), ("old-on", True)]
