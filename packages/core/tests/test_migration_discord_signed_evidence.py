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


def _columns(connection: Connection, schema: str) -> dict:
    return {
        column["name"]: (
            str(column["type"]),
            column["nullable"],
            column["default"],
            column.get("identity"),
        )
        for column in inspect(connection).get_columns(_TABLE, schema=schema)
    }


def _rows(connection: Connection, evidence_column: str) -> list:
    return connection.execute(
        text(f"""
        SELECT *, {evidence_column} IS NULL AS evidence_is_sql_null
        FROM discord_signed_evidence ORDER BY certification
    """)
    ).all()


def _sequence_state(connection: Connection) -> tuple:
    owned_by_certification = connection.scalar(text(f"SELECT {_SEQUENCE}"))
    last_value, is_called = connection.execute(
        text("SELECT last_value, is_called FROM discord_signed_evidence_certification_seq")
    ).one()
    return owned_by_certification, last_value, is_called


@pytest.mark.fresh_schema
async def test_migration_creates_and_drops_the_owned_sequence_and_both_row_shapes(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    withdrawal = await make_tenant(db_session, workspace_id="2")
    current = await make_tenant(db_session, workspace_id="3")
    current_withdrawal = await make_tenant(db_session, workspace_id="4")
    creation = load_migration(_TABLE)
    rename = load_migration("discord_scan_facts")

    def cycle(connection: Connection) -> None:
        schema = connection.scalar(text("SELECT current_schema()"))
        model_columns = _columns(connection, schema)
        model_checks = inspect(connection).get_check_constraints(_TABLE, schema=schema)
        assert {check["name"] for check in model_checks} == {
            "ck_discord_signed_evidence_positive",
            "ck_discord_signed_evidence_tombstone",
        }, "the model enforces both row shapes"
        with Operations.context(MigrationContext.configure(connection)):
            rename.downgrade()
            creation.downgrade()
            creation.upgrade()
        assert _columns(connection, schema).keys() == (model_columns.keys() - {"scan_facts"}) | {
            "categories"
        }, "original creation exposes the original column"

        certification = connection.scalar(text(f"SELECT nextval({_SEQUENCE})"))
        assert certification == 1, "migration starts the owned sequence at one"
        connection.execute(
            text("""
                INSERT INTO discord_signed_evidence
                    (tenant_id, certification, generation, holder_owner_key, bot_user_id,
                     contents_sha256, categories, scan_started_at, confirmed_at)
                VALUES (:tenant, :certification, 1, 7, '12', decode(repeat('00', 32), 'hex'),
                        '{"20":"100"}', '2026-01-01T00:00:00Z', '2026-01-01T00:00:01Z')
            """),
            {"tenant": tenant.id, "certification": certification},
        )
        connection.execute(
            text("INSERT INTO discord_signed_evidence (tenant_id) VALUES (:tenant)"),
            {"tenant": withdrawal.id},
        )
        original_rows = _rows(connection, "categories")
        original_sequence = _sequence_state(connection)
        assert original_sequence[0] is not None and original_sequence[1:] == (2, True), (
            "the certification identity owns the sequence used by both rows"
        )
        with Operations.context(MigrationContext.configure(connection)):
            rename.upgrade()
        assert _columns(connection, schema) == model_columns, "the renamed columns match the ORM"
        assert inspect(connection).get_check_constraints(_TABLE, schema=schema) == model_checks, (
            "the rename preserves both named check expressions"
        )
        assert _rows(connection, "scan_facts") == original_rows, "every value survives the rename"
        assert _sequence_state(connection) == original_sequence, "the identity sequence survives"

        copied_fields = {
            "generation": original_rows[0].generation,
            "holder_owner_key": original_rows[0].holder_owner_key,
            "bot_user_id": original_rows[0].bot_user_id,
            "contents_sha256": original_rows[0].contents_sha256,
            "scan_started_at": original_rows[0].scan_started_at,
            "confirmed_at": original_rows[0].confirmed_at,
        }
        current_object = {
            "v": 2,
            "categories": {"20": "100"},
            "category_nsfw": {"100": False},
            "room_nsfw": {"20": False},
            "unknown_threads": [],
            "nsfw_level": 0,
            "preview_features": [],
        }
        assert (
            connection.scalar(
                insert(DiscordSignedEvidence)
                .values(tenant_id=current.id, scan_facts=current_object, **copied_fields)
                .returning(DiscordSignedEvidence.certification)
            )
            == 3
        ), "the current positive row uses the same identity"
        assert (
            connection.scalar(
                insert(DiscordSignedEvidence)
                .values(tenant_id=current_withdrawal.id, scan_facts=None)
                .returning(DiscordSignedEvidence.certification)
            )
            == 4
        ), "the current withdrawal uses the same identity"

        populated = _rows(connection, "scan_facts")
        assert [row.evidence_is_sql_null for row in populated] == [False, True, False, True], (
            "both withdrawals carry SQL null"
        )
        assert populated[2].scan_facts == current_object, "the current positive object was stored"
        identity = _columns(connection, schema)["certification"][3]
        assert (identity["always"], identity["cache"], identity["cycle"]) == (False, 1, False), (
            "explicit preallocation needs a noncycling, single-value identity"
        )
        populated_sequence = _sequence_state(connection)
        with Operations.context(MigrationContext.configure(connection)):
            rename.downgrade()
            assert _rows(connection, "categories") == populated, (
                "rollback preserves current and old rows"
            )
            rename.upgrade()
        assert _rows(connection, "scan_facts") == populated, (
            "the second upgrade preserves every field"
        )
        assert _sequence_state(connection) == populated_sequence, (
            "neither direction resets the sequence"
        )

        with pytest.raises(IntegrityError), connection.begin_nested():
            connection.execute(
                text("INSERT INTO discord_signed_evidence (tenant_id) VALUES (:tenant)"),
                {"tenant": uuid4()},
            )
        connection.execute(text("DELETE FROM tenants WHERE id = :id"), {"id": tenant.id})
        assert _rows(connection, "scan_facts") == populated[1:], (
            "deleting a tenant deletes its evidence"
        )
        with Operations.context(MigrationContext.configure(connection)):
            rename.downgrade()
            creation.downgrade()
            assert not inspect(connection).has_table(_TABLE, schema=schema), (
                "downgrade drops the table"
            )
            assert not inspect(connection).has_sequence(
                f"{_TABLE}_certification_seq", schema=schema
            ), "downgrade drops the owned sequence too"
            creation.upgrade()
            rename.upgrade()
        assert _columns(connection, schema) == model_columns, "the final columns match the ORM"
        assert inspect(connection).get_check_constraints(_TABLE, schema=schema) == model_checks, (
            "the final named checks match the ORM"
        )

    await (await db_session.connection()).run_sync(cycle)


@pytest.mark.fresh_schema
async def test_migration_refuses_partial_or_malformed_rows(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    creation = load_migration(_TABLE)
    rename = load_migration("discord_scan_facts")

    def rejects(connection: Connection) -> None:
        with Operations.context(MigrationContext.configure(connection)):
            rename.downgrade()
            creation.downgrade()
            creation.upgrade()
            rename.upgrade()
        connection.execute(
            text("""
                INSERT INTO discord_signed_evidence
                    (tenant_id, generation, holder_owner_key, bot_user_id,
                     contents_sha256, scan_facts, scan_started_at, confirmed_at)
                VALUES (:tenant, 1, 7, '12', decode(repeat('00', 32), 'hex'),
                        '{"20":"100"}', '2026-01-01T00:00:00Z', '2026-01-01T00:00:01Z')
            """),
            {"tenant": tenant.id},
        )
        for field in (
            "generation",
            "holder_owner_key",
            "bot_user_id",
            "contents_sha256",
            "scan_facts",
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
            "scan_facts = '[]'",
            "scan_facts = 'null'",
            "scan_facts = to_jsonb('example'::text)",
            "scan_facts = '2'",
            "scan_started_at = confirmed_at + interval '1 second'",
        ):
            with pytest.raises(IntegrityError), connection.begin_nested():
                connection.execute(text(f"UPDATE discord_signed_evidence SET {assignment}"))

        with pytest.raises(IntegrityError), connection.begin_nested():
            connection.execute(
                text("""
                UPDATE discord_signed_evidence
                SET generation=NULL, holder_owner_key=NULL, bot_user_id=NULL,
                    contents_sha256=NULL, scan_started_at=NULL, confirmed_at=NULL,
                    scan_facts='{}'
            """)
            )

    await (await db_session.connection()).run_sync(rejects)
