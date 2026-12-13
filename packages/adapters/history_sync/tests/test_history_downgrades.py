"""The history copy's downgrades remove what they copied, run as a managed database runs
them: by a restricted migrating login that may only SET ROLE to the store's owner, on a
store holding copied rows in tables whose row security binds that owner too."""

from __future__ import annotations

# pyright: reportPrivateUsage=false
import uuid
from collections.abc import AsyncIterator

import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from . import test_drive_source as drive
from . import test_meetings_store as meetings
from . import test_posts_source as posts
from .test_history_sync import DRIVE, MEETINGS, POSTS, World, _on_connect, _run, built_world
from .test_meetings_source import HELD, FakeRecorder, Meet


@pytest_asyncio.fixture
async def migrated(db_committing_engine: AsyncEngine) -> AsyncIterator[tuple[World, str]]:
    migrator = f"h{uuid.uuid4().hex[:10]}_migrator"
    async with built_world(db_committing_engine, migrator=migrator) as world:
        yield world, migrator


async def _counts(world: World, origin: str) -> list[int]:
    """The copied rows of `origin` left in each table that holds them."""
    found: list[int] = []
    for table, where in (
        ("items", "origin = :o"),
        ("parts", "origin = :o"),
        ("passes", "origin = :o"),
        ("keys", "origin = :o"),
        ("grants", "read_key LIKE 'gfile:%' AND :o = 'drive'"),
    ):
        rows = await world.rows(
            f"SELECT count(*) FROM {{s}}.{table} WHERE {where.replace(':o', repr(origin))}"
        )
        found.append(rows[0][0])
    return found


async def test_each_downgrade_removes_its_copied_rows(migrated: tuple[World, str]) -> None:
    """Each history source's downgrade, run in order by the migrating login, leaves none of
    its copied rows behind, and leaves the earlier sources' rows alone. One test, not one per
    source: the migrating login's grant on the database is taken once."""
    world, migrator = migrated
    await drive._copied(world)
    await posts._pass(world, posts.FakeLinkedIn([posts.element(1)]))
    await meetings._pass(world, FakeRecorder(meetings={"m1": Meet(HELD)}))
    left = ["drive", "posts", "meetings"]
    for each in left:
        assert (await _counts(world, each))[:3] != [0, 0, 0], f"{each} was copied"

    engine = create_async_engine(world.url, poolclass=NullPool)
    _on_connect(engine, f'SET ROLE "{migrator}"')
    try:
        for migration in (DRIVE, POSTS, MEETINGS):
            async with engine.begin() as conn:
                assert await conn.scalar(text("SELECT current_user")) == migrator
                await conn.run_sync(
                    _run(lambda m=migration: m.uninstall(world.schema, world.roles))
                )
            gone = left.pop(0)
            assert await _counts(world, gone) == [0, 0, 0, 0, 0], gone
            for each in left:
                assert (await _counts(world, each))[:3] != [0, 0, 0], f"{each} is kept"
    finally:
        await engine.dispose()
