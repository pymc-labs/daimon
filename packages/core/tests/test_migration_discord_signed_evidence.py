from uuid import uuid4

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import DiscordSignedEvidence
from daimon.testing.factories import make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, insert, inspect, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

_TABLE = "discord_signed_evidence"
_SEQUENCE = "pg_get_serial_sequence('discord_signed_evidence', 'certification')"


@pytest.mark.fresh_schema
async def test_migration_creates_and_drops_the_owned_sequence_and_both_row_shapes(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    withdrawal = await make_tenant(db_session, workspace_id="2")
    migration = load_migration(_TABLE)

    def cycle(connection: Connection) -> None:
        schema = connection.scalar(text("SELECT current_schema()"))
        model_checks = inspect(connection).get_check_constraints(_TABLE, schema=schema)
        assert {check["name"] for check in model_checks} == {
            "ck_discord_signed_evidence_positive",
            "ck_discord_signed_evidence_tombstone",
        }, "the model enforces both row shapes"
        with Operations.context(MigrationContext.configure(connection)):
            migration.downgrade()
            migration.upgrade()

        inspector = inspect(connection)
        assert inspector.get_check_constraints(_TABLE, schema=schema) == model_checks, (
            "the migration and ORM install the same checks"
        )
        columns = {
            column["name"]: column for column in inspector.get_columns(_TABLE, schema=schema)
        }
        identity = columns["certification"]["identity"]
        assert (identity["always"], identity["cache"], identity["cycle"]) == (False, 1, False), (
            "explicit preallocation needs a noncycling, single-value identity"
        )
        certification = connection.scalar(text(f"SELECT nextval({_SEQUENCE})"))
        assert certification == 1, "migration starts the owned sequence at one"
        connection.execute(
            text("""
                INSERT INTO discord_signed_evidence
                    (tenant_id, certification, generation, holder_owner_key, bot_user_id,
                     contents_sha256, categories, scan_started_at, confirmed_at)
                VALUES (:tenant, :certification, 1, 7, '12', decode(repeat('00', 32), 'hex'),
                        '{}', '2026-01-01T00:00:00Z', '2026-01-01T00:00:01Z')
            """),
            {"tenant": tenant.id, "certification": certification},
        )
        assert (
            connection.scalar(
                insert(DiscordSignedEvidence)
                .values(tenant_id=withdrawal.id, categories=None)
                .returning(DiscordSignedEvidence.certification)
            )
            == 2
        ), "a withdrawal through the model stores SQL NULL and uses the same identity"
        assert connection.scalar(text(f"SELECT {_SEQUENCE}")) is not None, (
            "the identity sequence belongs to certification"
        )
        with pytest.raises(IntegrityError), connection.begin_nested():
            connection.execute(
                text("INSERT INTO discord_signed_evidence (tenant_id) VALUES (:tenant)"),
                {"tenant": uuid4()},
            )
        connection.execute(text("DELETE FROM tenants WHERE id = :id"), {"id": tenant.id})
        assert connection.scalar(text("SELECT count(*) FROM discord_signed_evidence")) == 1, (
            "deleting a tenant deletes its evidence"
        )
        with Operations.context(MigrationContext.configure(connection)):
            migration.downgrade()
        assert not inspect(connection).has_table(_TABLE, schema=schema), "downgrade drops the table"
        assert not inspect(connection).has_sequence(f"{_TABLE}_certification_seq", schema=schema), (
            "downgrade drops the owned sequence too"
        )

    await (await db_session.connection()).run_sync(cycle)


@pytest.mark.fresh_schema
async def test_migration_refuses_partial_or_malformed_rows(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    migration = load_migration(_TABLE)

    def rejects(connection: Connection) -> None:
        with Operations.context(MigrationContext.configure(connection)):
            migration.downgrade()
            migration.upgrade()
        connection.execute(
            text("""
                INSERT INTO discord_signed_evidence
                    (tenant_id, generation, holder_owner_key, bot_user_id,
                     contents_sha256, categories, scan_started_at, confirmed_at)
                VALUES (:tenant, 1, 7, '12', decode(repeat('00', 32), 'hex'),
                        '{}', '2026-01-01T00:00:00Z', '2026-01-01T00:00:01Z')
            """),
            {"tenant": tenant.id},
        )
        for field in (
            "generation",
            "holder_owner_key",
            "bot_user_id",
            "contents_sha256",
            "categories",
            "scan_started_at",
            "confirmed_at",
        ):
            with pytest.raises(IntegrityError), connection.begin_nested():
                connection.execute(text(f"UPDATE discord_signed_evidence SET {field} = NULL"))
        for assignment in (
            "generation = 0",
            "bot_user_id = '02'",
            "bot_user_id = '0'",
            "bot_user_id = '2' || chr(10)",
            "contents_sha256 = decode('ff', 'hex')",
            "categories = '[]'",
            "categories = 'null'",
            "scan_started_at = confirmed_at + interval '1 second'",
        ):
            with pytest.raises(IntegrityError), connection.begin_nested():
                connection.execute(text(f"UPDATE discord_signed_evidence SET {assignment}"))

    await (await db_session.connection()).run_sync(rejects)
