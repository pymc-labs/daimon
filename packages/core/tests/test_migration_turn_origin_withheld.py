from io import StringIO
from uuid import uuid4

import pytest
from alembic import command
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import TurnOrigin
from daimon.testing.migrations import load_migration
from sqlalchemy import Boolean, Connection, inspect, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from .test_migration_chain import SCRIPTS, _config
from .test_migration_chain import migration_database as migration_database

TABLE = "turn_origins"
COLUMN = "private_answer_withheld"


def _catalog(connection: Connection) -> tuple[dict, tuple]:
    schema = inspect(connection)
    columns = {
        column["name"]: {**column, "type": column["type"].compile(connection.dialect)}
        for column in schema.get_columns(TABLE)
    }
    constraints = (
        schema.get_indexes(TABLE),
        schema.get_foreign_keys(TABLE),
        schema.get_pk_constraint(TABLE),
        schema.get_unique_constraints(TABLE),
        schema.get_check_constraints(TABLE),
    )
    return columns, constraints


async def test_turn_origin_withheld_preserves_existing_origins(
    migration_database: AsyncEngine,
) -> None:
    migration = load_migration("turn_origin_withheld")

    def exercise(connection: Connection) -> None:
        config = _config(SCRIPTS, connection)
        command.upgrade(config, migration.down_revision)
        ids = {"tenant": uuid4(), "account": uuid4(), "origin": uuid4(), "work": uuid4()}
        connection.execute(
            text("INSERT INTO tenants (id, platform, external_id) VALUES (:tenant, 'cli', 'home')"),
            ids,
        )
        connection.execute(
            text("INSERT INTO accounts (id, tenant_id, role) VALUES (:account, :tenant, 'admin')"),
            ids,
        )
        connection.execute(
            text("""
                INSERT INTO turn_origins (
                    id, tenant_id, account_id, platform, parent_channel_id, thread_id,
                    responder_ma_agent_id, responder_name, role, expires_at, platform_message_id,
                    direct_mention_message_id, direct_mention_user_id, chat_session_id,
                    lease_holder, lease_fence, door_release_revision, door_release_evidence
                ) VALUES (
                    :origin, :tenant, :account, 'discord', 'parent', 'thread',
                    'agent-1', 'example', 'user', '2026-12-01T01:00:00Z', 'message-1',
                    'message-1', 'user-1', 'grant-1', 'worker-1', 1, 7, '{"revision": 7}'
                )
            """),
            ids,
        )
        connection.execute(
            text("""
                INSERT INTO erasure_work (request_id, account_id, workspace, server, issuer, origin, op)
                VALUES (:work, :account, 'chat:workspace-1', 'records', 'example-issuer',
                        'https://records.example:443', 'erase')
            """),
            ids,
        )
        read_origin = text("SELECT * FROM turn_origins WHERE id = :origin")
        read_work = text("SELECT * FROM erasure_work WHERE request_id = :work")
        original_origin = dict(connection.execute(read_origin, ids).mappings().one())
        original_work = dict(connection.execute(read_work, ids).mappings().one())
        original_columns, original_constraints = _catalog(connection)
        connection.commit()

        command.upgrade(config, migration.revision)
        columns, constraints = _catalog(connection)
        assert columns.keys() - original_columns.keys() == {COLUMN}, "add just the mark"
        mark = columns.pop(COLUMN)
        assert (mark["type"], mark["nullable"], mark["default"]) == ("BOOLEAN", True, None)
        assert columns == original_columns, "existing columns must keep their definitions"
        assert constraints == original_constraints, "the mark needs no index or constraint"
        assert connection.execute(read_origin, ids).mappings().one() == {
            **original_origin,
            COLUMN: None,
        }
        assert connection.execute(read_work, ids).mappings().one() == original_work

        def test_turn_origin_withheld_downgrade_discards_only_the_mark() -> None:
            connection.execute(
                text("UPDATE turn_origins SET private_answer_withheld = TRUE WHERE id = :origin"),
                ids,
            )
            connection.commit()
            command.upgrade(config, migration.revision)
            assert connection.execute(read_origin, ids).mappings().one() == {
                **original_origin,
                COLUMN: True,
            }
            connection.commit()

            command.downgrade(config, migration.down_revision)
            assert _catalog(connection) == (original_columns, original_constraints)
            assert connection.execute(read_origin, ids).mappings().one() == original_origin
            assert connection.execute(read_work, ids).mappings().one() == original_work
            connection.commit()

            command.upgrade(config, migration.revision)
            assert connection.execute(read_origin, ids).mappings().one() == {
                **original_origin,
                COLUMN: None,
            }
            assert connection.execute(read_work, ids).mappings().one() == original_work

        test_turn_origin_withheld_downgrade_discards_only_the_mark()

    async with migration_database.connect() as connection:
        await connection.run_sync(exercise)


async def test_turn_origin_withheld_matches_the_model(db_session: AsyncSession) -> None:
    attribute = inspect(TurnOrigin).column_attrs[COLUMN]
    (mapped,) = attribute.columns
    assert isinstance(mapped.type, Boolean), "the mark maps to a Boolean"
    assert mapped.nullable and mapped.default is None and mapped.server_default is None
    assert attribute.deferred, "ordinary ORM reads must omit the mark"
    assert attribute.raiseload, "ordinary attribute access must raise without reading the mark"

    def check_column(connection: Connection) -> None:
        (column,) = [
            column for column in inspect(connection).get_columns(TABLE) if column["name"] == COLUMN
        ]
        assert isinstance(column["type"], Boolean), "PostgreSQL must store a Boolean"
        assert column["nullable"] == mapped.nullable
        assert column["default"] is None

    await (await db_session.connection()).run_sync(check_column)


@pytest.mark.parametrize(
    ("direction", "change"),
    [
        pytest.param("upgrade", "ADD COLUMN private_answer_withheld BOOLEAN", id="upgrade"),
        pytest.param("downgrade", "DROP COLUMN private_answer_withheld", id="downgrade"),
    ],
)
def test_turn_origin_withheld_lock_timeout_is_first(direction: str, change: str) -> None:
    migration = load_migration("turn_origin_withheld")
    output = StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql", opts={"as_sql": True, "output_buffer": output}
    )
    with Operations.context(context):
        getattr(migration, direction)()

    assert output.getvalue().split(";\n\n") == [
        "SET LOCAL lock_timeout = '5s'",
        f"ALTER TABLE turn_origins {change}",
        "",
    ], "set the transaction's lock timeout before the only schema change"
