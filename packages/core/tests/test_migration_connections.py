"""The connections tables come and go with their migration, and the credential form's
check takes the `connection_key` and `connection_sign_in` kinds only while they exist."""

from collections.abc import Callable

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, text
from sqlalchemy.ext.asyncio import AsyncSession

TABLES = {
    "connections",
    "connection_shares",
    "connection_tools",
    "connection_skills",
    "connection_agents",
    "connection_agent_people",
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
    assert "connection_key" in await _kind_check(db_session)
