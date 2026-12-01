"""The team room mark migration adds `team_by_mark`, false for every row that already exists."""

from collections.abc import Callable

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, text
from sqlalchemy.ext.asyncio import AsyncSession


async def _default_and_nullable(session: AsyncSession) -> tuple[str, str] | None:
    row = (
        await session.execute(
            text(
                "SELECT column_default, is_nullable FROM information_schema.columns"
                " WHERE table_schema = current_schema()"
                " AND table_name = 'discord_channel_audience' AND column_name = 'team_by_mark'"
            )
        )
    ).first()
    return None if row is None else (row[0], row[1])


@pytest.mark.fresh_schema
async def test_team_room_mark_migration_round_trips_and_defaults_to_false(
    db_session: AsyncSession,
) -> None:
    migration = load_migration("team_room_mark")
    connection = await db_session.connection()

    def run(step: str) -> Callable[[Connection], None]:
        def inner(sync: Connection) -> None:
            with Operations.context(MigrationContext.configure(sync)):
                getattr(migration, step)()

        return inner

    assert await _default_and_nullable(db_session) == ("false", "NO"), "the models have it"
    await connection.run_sync(run("downgrade"))
    assert await _default_and_nullable(db_session) is None
    await connection.run_sync(run("upgrade"))
    assert await _default_and_nullable(db_session) == ("false", "NO")
