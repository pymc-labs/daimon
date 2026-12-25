"""The connections tables come and go with their migration, and the credential form's
check takes the `connect` and `connection_sign_in` kinds only while they exist."""

from collections.abc import Callable

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.testing.factories import make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, text
from sqlalchemy.ext.asyncio import AsyncSession

TABLES = {
    "connections",
    "connection_shares",
    "connection_tools",
    "connection_skills",
    "connection_requests",
    "connection_consents",
}


def _run(step: str) -> Callable[[Connection], None]:
    migration = load_migration("connections")

    def inner(sync: Connection) -> None:
        with Operations.context(MigrationContext.configure(sync)):
            getattr(migration, step)()

    return inner


async def _tables(session: AsyncSession) -> set[str]:
    rows = await session.execute(
        text(
            "SELECT table_name FROM information_schema.tables"
            " WHERE table_schema = current_schema() AND table_name = ANY(:names)"
        ),
        {"names": sorted(TABLES)},
    )
    return set(rows.scalars())


async def _kind_check(session: AsyncSession) -> str:
    return str(
        await session.scalar(
            text(
                "SELECT pg_get_constraintdef(oid) FROM pg_constraint"
                " WHERE conname = 'ck_credential_requests_kind'"
                " AND conrelid = to_regclass('credential_requests')"
            )
        )
    )


@pytest.mark.fresh_schema
async def test_the_tables_and_the_kind_round_trip(db_session: AsyncSession) -> None:
    connection = await db_session.connection()
    assert await _tables(db_session) == TABLES, "the models have them"
    assert "connection_sign_in" in await _kind_check(db_session)
    await connection.run_sync(_run("downgrade"))
    assert await _tables(db_session) == set()
    assert "connection_sign_in" not in await _kind_check(db_session)
    await connection.run_sync(_run("upgrade"))
    assert await _tables(db_session) == TABLES
    assert "'connect'" in await _kind_check(db_session)


async def _owner_column(session: AsyncSession) -> tuple[str, str]:
    """Whether `agent_owner.owner_account_id` takes none, and what its account's going does."""
    nullable = await session.scalar(
        text(
            "SELECT is_nullable FROM information_schema.columns WHERE table_name = 'agent_owner'"
            " AND column_name = 'owner_account_id' AND table_schema = current_schema()"
        )
    )
    on_delete = await session.scalar(
        text(
            "SELECT confdeltype::text FROM pg_constraint WHERE conname = 'fk_agent_owner_accounts'"
            " AND conrelid = to_regclass('agent_owner')"
        )
    )
    return str(nullable), str(on_delete)


@pytest.mark.fresh_schema
async def test_an_owner_whose_account_goes_is_kept_without_one_and_dropped_on_downgrade(
    db_session: AsyncSession,
) -> None:
    connection = await db_session.connection()
    tenant = await make_tenant(db_session)
    assert await _owner_column(db_session) == ("YES", "n"), "set null"
    await db_session.execute(
        text(
            "INSERT INTO agent_owner (tenant_id, agent_id, owner_account_id, source)"
            " VALUES (:t, gen_random_uuid(), NULL, 'created')"
        ),
        {"t": tenant.id},
    )
    await connection.run_sync(_run("downgrade"))
    assert await _owner_column(db_session) == ("NO", "c"), "cascade, and an owner is required"
    assert await db_session.scalar(text("SELECT count(*) FROM agent_owner")) == 0, (
        "a row with no owner cannot go back and goes"
    )
    await connection.run_sync(_run("upgrade"))
    assert await _owner_column(db_session) == ("YES", "n")


@pytest.mark.fresh_schema
async def test_a_downgrade_waits_until_moved_servers_are_back_on_their_agents(
    db_session: AsyncSession,
) -> None:
    connection = await db_session.connection()
    tenant = await make_tenant(db_session)
    await db_session.execute(
        text(
            "INSERT INTO connection_moves (tenant_id, agent_id, name, agent_name, url, entry, safety)"
            " VALUES (:t, 'agent_a', 'tracker', 'Helper', 'https://t.example.com', '{}', '{}'),"
            " (:t, 'agent_a', 'declared', 'Helper', 'https://d.example.com', NULL, '{}')"
        ),
        {"t": tenant.id},
    )
    with pytest.raises(RuntimeError, match="daimon connections move --undo"):
        await connection.run_sync(_run("downgrade"))
    assert await _tables(db_session) == TABLES, "nothing was dropped"
    await db_session.execute(
        text("UPDATE connection_moves SET undone_at = now() WHERE name = 'tracker'")
    )
    await connection.run_sync(_run("downgrade"))
    assert await _tables(db_session) == set(), "an operator's server was never in a definition"
