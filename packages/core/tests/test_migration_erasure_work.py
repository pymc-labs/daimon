from datetime import UTC, datetime
from uuid import UUID

import pytest
from alembic import command
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import ErasureWork
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, insert, inspect, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from .test_migration_chain import SCRIPTS, _config
from .test_migration_chain import migration_database as migration_database

TABLE = ErasureWork.__table__
ROUTE = {
    "workspace": "chat:workspace-1",
    "server": "records",
    "issuer": "example-issuer",
    "origin": "https://records.example:443",
}
ACCOUNT = UUID(int=1)
AUDIT = {
    "account_id": None,
    "acknowledged_by": '["db-user", "operator"]',
    "acknowledged_at": datetime(2026, 1, 1, tzinfo=UTC),
}


def _catalog(connection: Connection, schema: str) -> tuple[object, ...]:
    inspector = inspect(connection)
    columns = [
        (
            column["name"],
            column["type"].compile(connection.dialect),
            getattr(column["type"], "timezone", None),
            column["nullable"],
            column["default"],
        )
        for column in inspector.get_columns(TABLE.name, schema=schema)
    ]
    primary_key = inspector.get_pk_constraint(TABLE.name, schema=schema)
    checks = inspector.get_check_constraints(TABLE.name, schema=schema)
    foreign_keys = inspector.get_foreign_keys(TABLE.name, schema=schema)
    unique = inspector.get_unique_constraints(TABLE.name, schema=schema)
    indexes = inspector.get_indexes(TABLE.name, schema=schema)

    assert columns == [
        ("request_id", "UUID", None, False, None),
        ("account_id", "UUID", None, True, None),
        ("workspace", "TEXT", None, False, None),
        ("server", "TEXT", None, False, None),
        ("issuer", "TEXT", None, False, None),
        ("origin", "TEXT", None, False, None),
        ("op", "TEXT", None, False, None),
        ("acknowledged_by", "TEXT", None, True, None),
        ("acknowledged_at", "TIMESTAMP WITH TIME ZONE", True, True, None),
    ]
    assert primary_key["constrained_columns"] == ["request_id"]
    assert {check["name"] for check in checks} == {
        "ck_erasure_work_op",
        "ck_erasure_work_acknowledgement",
    }
    assert foreign_keys == [] and unique == [] and indexes == []
    return columns, primary_key, checks, foreign_keys, unique, indexes


@pytest.mark.fresh_schema
async def test_migration_matches_model_after_each_ddl_cycle(db_session: AsyncSession) -> None:
    migration = load_migration("erasure_work")

    def cycle(connection: Connection) -> None:
        schema = connection.scalar(text("SELECT current_schema()"))
        model = _catalog(connection, schema)
        with Operations.context(MigrationContext.configure(connection)):
            for _ in range(2):
                migration.downgrade()
                assert not inspect(connection).has_table(TABLE.name, schema=schema)
                migration.upgrade()
                assert _catalog(connection, schema) == model

    await (await db_session.connection()).run_sync(cycle)


@pytest.mark.fresh_schema
async def test_migration_enforces_work_and_acknowledgement_shapes(db_session: AsyncSession) -> None:
    migration = load_migration("erasure_work")

    def check(connection: Connection) -> None:
        with Operations.context(MigrationContext.configure(connection)):
            migration.downgrade()
            migration.upgrade()

        live = {"account_id": ACCOUNT}
        for offset, op in enumerate(("preview", "erase")):
            for index, shape in enumerate((live, AUDIT), start=1):
                connection.execute(
                    insert(TABLE).values(
                        request_id=UUID(int=2 * offset + index), **ROUTE, op=op, **shape
                    )
                )
        assert len(connection.execute(select(TABLE)).all()) == 4, (
            "both operations accept either legal shape"
        )

        base = {"request_id": UUID(int=5), **ROUTE, "op": "preview", **live}
        for name, changes in (
            ("ck_erasure_work_op", {"op": "done"}),
            ("ck_erasure_work_acknowledgement", {"account_id": None}),
            ("ck_erasure_work_acknowledgement", {**AUDIT, "acknowledged_at": None}),
            ("ck_erasure_work_acknowledgement", {**AUDIT, "acknowledged_by": None}),
            ("ck_erasure_work_acknowledgement", {**AUDIT, **live}),
            ("ck_erasure_work_acknowledgement", {**AUDIT, "acknowledged_by": ""}),
            ("ck_erasure_work_acknowledgement", {**AUDIT, "acknowledged_by": "   "}),
            ("erasure_work_pkey", {"request_id": UUID(int=1)}),
        ):
            with pytest.raises(IntegrityError, match=name), connection.begin_nested():
                connection.execute(insert(TABLE).values({**base, **changes}))

        for column in ("request_id", *ROUTE):
            values = {key: value for key, value in base.items() if key != column}
            # Omit the field from the actual INSERT, including the primary key.
            names = ", ".join(values)
            parameters = ", ".join(f":{key}" for key in values)
            with (
                pytest.raises(IntegrityError, match=rf'null value in column "{column}"'),
                connection.begin_nested(),
            ):
                connection.execute(
                    text(f"INSERT INTO erasure_work ({names}) VALUES ({parameters})"), values
                )

    await (await db_session.connection()).run_sync(check)


async def test_upgrade_preserves_predecessor_rows_across_downgrade(
    migration_database: AsyncEngine,
) -> None:
    migration = load_migration("erasure_work")
    tenant = UUID(int=11)
    work = {"request_id": UUID(int=5), **ROUTE, "op": "preview", "account_id": ACCOUNT}

    def exercise(connection: Connection) -> None:
        config = _config(SCRIPTS, connection)
        command.upgrade(config, migration.down_revision)
        connection.execute(
            text("INSERT INTO tenants (id, platform, external_id) VALUES (:id, 'cli', 'home')"),
            {"id": tenant},
        )
        connection.execute(
            text("INSERT INTO accounts (id, tenant_id, role) VALUES (:id, :tenant, 'admin')"),
            {"id": ACCOUNT, "tenant": tenant},
        )
        connection.commit()
        predecessor_tables = set(inspect(connection).get_table_names())
        connection.commit()

        def assert_original_rows() -> None:
            assert (
                connection.scalar(
                    text("SELECT external_id FROM tenants WHERE id = :id"), {"id": tenant}
                )
                == "home"
            )
            assert (
                connection.scalar(
                    text("SELECT tenant_id FROM accounts WHERE id = :id"), {"id": ACCOUNT}
                )
                == tenant
            )

        command.upgrade(config, migration.revision)
        assert_original_rows()
        assert connection.execute(select(TABLE)).all() == []
        connection.execute(insert(TABLE).values(work))
        connection.commit()
        command.upgrade(config, migration.revision)
        assert connection.execute(select(TABLE)).mappings().one() == {
            **work,
            "acknowledged_by": None,
            "acknowledged_at": None,
        }
        connection.commit()
        command.downgrade(config, migration.down_revision)
        assert set(inspect(connection).get_table_names()) == predecessor_tables
        assert_original_rows()
        connection.commit()
        command.upgrade(config, migration.revision)
        assert connection.execute(select(TABLE)).all() == []
        assert_original_rows()

    async with migration_database.connect() as connection:
        await connection.run_sync(exercise)
