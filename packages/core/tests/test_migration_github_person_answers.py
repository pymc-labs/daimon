"""The two added tables match their migration and the switch mark follows its workspace."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import Base, GitHubPersonSwitch, Tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, delete, func, inspect, select, text
from sqlalchemy.ext.asyncio import AsyncSession

TABLES = ("github_installation_budget", "github_person_switch")


@pytest.mark.fresh_schema
async def test_personal_access_tables_round_trip_and_match_models(db_session: AsyncSession) -> None:
    connection = await db_session.connection()
    migration = load_migration("github_person_answers")

    def cycle(sync: Connection) -> None:
        schema = sync.scalar(text("SELECT current_schema()"))
        with Operations.context(MigrationContext.configure(sync)):
            migration.downgrade()
            assert not set(TABLES) & set(inspect(sync).get_table_names(schema=schema))
            migration.upgrade()
        for table in TABLES:
            columns = [column["name"] for column in inspect(sync).get_columns(table, schema=schema)]
            assert columns == list(Base.metadata.tables[table].columns.keys())
        differences = compare_metadata(MigrationContext.configure(sync), Base.metadata)
        assert not [
            difference
            for difference in differences
            if any(table in str(difference) for table in TABLES)
        ], differences

    await connection.run_sync(cycle)


async def test_switch_mark_goes_with_its_workspace(db_session: AsyncSession) -> None:
    tenant = Tenant(platform="discord", external_id=uuid.uuid4().hex)
    db_session.add(tenant)
    await db_session.flush()
    mark = GitHubPersonSwitch(
        tenant_id=tenant.id, agent_id=uuid.uuid4(), on_since=datetime.now(UTC)
    )
    db_session.add(mark)
    await db_session.flush()
    await db_session.execute(delete(Tenant).where(Tenant.id == tenant.id))
    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(GitHubPersonSwitch)
            .where(GitHubPersonSwitch.tenant_id == tenant.id)
        )
        == 0
    )
