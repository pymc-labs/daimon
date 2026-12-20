from datetime import UTC, datetime, timedelta

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core.stores.domain import Role
from daimon.core.stores.turn_origins import create_origin, get_live_origin
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, Integer, inspect, text
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.fresh_schema
async def test_existing_origin_keeps_its_message_without_gaining_read_evidence(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    now = datetime.now(UTC)
    origin = await create_origin(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="discord",
        parent_channel_id="parent",
        thread_id="thread",
        responder_ma_agent_id="agent_1",
        responder_name="example",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        role=Role.USER,
        expires_at=now + timedelta(hours=2),
        now=now,
        sender_foreign=False,
        shared_channel=False,
        platform_message_id="message-1",
        chat_session_id="ordinary-grant",
        public_thread=True,
    )
    migration = load_migration("turn_origin_door_reads")

    def cycle(connection: Connection) -> None:
        with Operations.context(MigrationContext.configure(connection)):
            migration.downgrade()
            connection.execute(
                text("UPDATE turn_origins SET platform_message_id = 'message-2' WHERE id = :id"),
                {"id": origin.id},
            )
            previous_columns = {
                column["name"] for column in inspect(connection).get_columns("turn_origins")
            }
            migration.upgrade()
        columns = {
            column["name"]: column for column in inspect(connection).get_columns("turn_origins")
        }
        evidence_columns = {
            "direct_mention_message_id",
            "lease_holder",
            "lease_fence",
            "door_release_revision",
        }
        assert columns.keys() - previous_columns == evidence_columns
        for field in evidence_columns:
            assert columns[field]["nullable"] and columns[field]["default"] is None, field
        assert isinstance(columns["lease_fence"]["type"], Integer), "match the lease counter column"

    connection = await db_session.connection()
    await connection.run_sync(cycle)
    row = await get_live_origin(
        db_session, origin_id=origin.id, tenant_id=tenant.id, platform="discord", now=now
    )
    assert row is not None, "the existing origin survives the migration"
    assert (
        row.platform_message_id,
        row.chat_session_id,
        row.direct_mention_message_id,
        row.lease_holder,
        row.lease_fence,
        row.door_release_revision,
    ) == ("message-2", "ordinary-grant", None, None, None, None), (
        "an existing message never supplies read evidence"
    )
