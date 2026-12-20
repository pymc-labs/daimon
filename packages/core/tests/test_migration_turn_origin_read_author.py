from datetime import UTC, datetime, timedelta
from io import StringIO

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import TurnOrigin
from daimon.core.stores import mux_state
from daimon.core.stores.domain import Role
from daimon.core.stores.turn_origins import create_origin, read_stamp_in, revoke_origin_read_stamp
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.migrations import load_migration
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.state.lease import Slot
from sqlalchemy import Connection, Text, inspect, text, update
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.fresh_schema
async def test_turn_origin_read_author_roundtrip(db_session: AsyncSession) -> None:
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
        responder_ma_agent_id="agent-1",
        responder_name="example",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        role=Role.USER,
        expires_at=now + timedelta(hours=2),
        now=now,
        sender_foreign=False,
        shared_channel=False,
        platform_message_id="501",
        direct_mention_message_id="501",
        mention_check=lambda: True,
        chat_session_id="grant",
        public_thread=True,
    )
    fields = {"direct_mention_user_id": Text, "door_release_evidence": JSONB}
    migration = None
    read_origin = text("SELECT * FROM turn_origins WHERE id = :id")
    params = {"id": origin.id}

    def old_row_roundtrip(connection: Connection) -> dict[str, object]:
        nonlocal migration
        columns = {col["name"]: col for col in inspect(connection).get_columns("turn_origins")}
        assert fields.keys() <= columns.keys(), "model-created schema includes both additions"
        for name, kind in fields.items():
            assert isinstance(columns[name]["type"], kind)
            assert columns[name]["nullable"] and columns[name]["default"] is None
        migration = load_migration("turn_origin_read_author")
        with Operations.context(MigrationContext.configure(connection)):
            migration.downgrade()
            old_schema = inspect(connection)
            old_columns = {col["name"] for col in old_schema.get_columns("turn_origins")}
            assert columns.keys() - old_columns == fields.keys()
            old_indexes = old_schema.get_indexes("turn_origins")
            old_checks = old_schema.get_check_constraints("turn_origins")
            old_foreign_keys = old_schema.get_foreign_keys("turn_origins")
            connection.execute(
                text("""
                    UPDATE turn_origins
                    SET lease_holder = 'worker', lease_fence = 1,
                        human_invocation = TRUE, door_release_revision = 7
                    WHERE id = :id
                """),
                params,
            )
            previous = dict(connection.execute(read_origin, params).mappings().one())
            migration.upgrade()
        new_schema = inspect(connection)
        assert {col["name"] for col in new_schema.get_columns("turn_origins")} == columns.keys()
        assert new_schema.get_indexes("turn_origins") == old_indexes
        assert new_schema.get_check_constraints("turn_origins") == old_checks
        assert new_schema.get_foreign_keys("turn_origins") == old_foreign_keys
        assert dict(connection.execute(read_origin, params).mappings().one()) == {
            **previous,
            "direct_mention_user_id": None,
            "door_release_evidence": None,
        }
        return previous

    connection = await db_session.connection()
    previous = await connection.run_sync(old_row_roundtrip)
    await make_platform_principal(
        db_session, tenant=tenant, account=account, platform="discord", external_id="101"
    )
    lease = await mux_state.acquire_lease(
        db_session,
        Slot(
            thread=ThreadRef(
                channel=ChannelRef(
                    tenant_id=str(tenant.id), platform="discord", channel_id="parent"
                ),
                thread_id="thread",
            ),
            account_id=str(account.id),
        ),
        holder="worker",
        turn_id="turn",
        clock=mux_state.fixed_clock(now),
        ttl=timedelta(minutes=1),
    )
    assert await read_stamp_in(db_session, origin_id=origin.id, grant="grant", lease=lease) is None
    release = {
        "v": 1,
        "thread_type": 11,
        "category_id": "601",
        "viewer_ids": ["101"],
        "policy_digest": "example",
        "receivers": [],
    }
    await db_session.execute(
        update(TurnOrigin)
        .where(TurnOrigin.id == origin.id)
        .values(direct_mention_user_id="101", door_release_evidence=release)
    )
    await revoke_origin_read_stamp(
        db_session, origin_id=origin.id, expected_binding=("grant", "worker", 1)
    )
    revoked = {**previous, "direct_mention_message_id": None}
    assert dict((await db_session.execute(read_origin, params)).mappings().one()) == {
        **revoked,
        "direct_mention_user_id": "101",
        "door_release_evidence": release,
    }

    def drop_and_readd(connection: Connection) -> None:
        assert migration is not None
        with Operations.context(MigrationContext.configure(connection)):
            migration.downgrade()
            assert dict(connection.execute(read_origin, params).mappings().one()) == revoked
            migration.upgrade()
        assert dict(connection.execute(read_origin, params).mappings().one()) == {
            **revoked,
            "direct_mention_user_id": None,
            "door_release_evidence": None,
        }

    await connection.run_sync(drop_and_readd)


async def test_turn_origin_evidence_none_is_sql_null(db_session: AsyncSession) -> None:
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
        responder_ma_agent_id="agent-1",
        responder_name="example",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        role=Role.USER,
        expires_at=now + timedelta(hours=2),
        now=now,
        sender_foreign=False,
        shared_channel=False,
    )
    params = {"id": origin.id}
    is_null = text("SELECT door_release_evidence IS NULL FROM turn_origins WHERE id = :id")
    await db_session.execute(
        text("UPDATE turn_origins SET door_release_evidence = 'null'::jsonb WHERE id = :id"), params
    )
    assert await db_session.scalar(is_null, params) is False
    await db_session.execute(
        update(TurnOrigin).where(TurnOrigin.id == origin.id).values(door_release_evidence=None)
    )
    assert await db_session.scalar(is_null, params) is True


@pytest.mark.parametrize(
    ("direction", "changes"),
    [
        (
            "upgrade",
            ["ADD COLUMN direct_mention_user_id TEXT", "ADD COLUMN door_release_evidence JSONB"],
        ),
        ("downgrade", ["DROP COLUMN door_release_evidence", "DROP COLUMN direct_mention_user_id"]),
    ],
)
def test_turn_origin_read_author_lock_timeout_is_first(direction: str, changes: list[str]) -> None:
    migration = load_migration("turn_origin_read_author")
    output = StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql", opts={"as_sql": True, "output_buffer": output}
    )
    with Operations.context(context):
        getattr(migration, direction)()
    assert output.getvalue().split()[:5] == ["SET", "LOCAL", "lock_timeout", "=", "'5s';"]
    assert output.getvalue().split(";\n\n")[1:-1] == [
        f"ALTER TABLE turn_origins {change}" for change in changes
    ]
