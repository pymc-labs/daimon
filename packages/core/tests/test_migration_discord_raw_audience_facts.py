"""The raw audience facts tables come and go with their migration, and the watch id migration
unwraps `root='<id>'` channel ids and puts them back on downgrade."""

import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import Watch
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.testing.factories import make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, select, text
from sqlalchemy.ext.asyncio import AsyncSession

TABLES = {
    "discord_guild_facts",
    "discord_role_facts",
    "discord_channel_facts",
    "discord_overwrite_facts",
    "discord_member_facts",
}


def _run(slug: str, step: str) -> Callable[[Connection], None]:
    migration = load_migration(slug)

    def inner(sync: Connection) -> None:
        with Operations.context(MigrationContext.configure(sync)):
            getattr(migration, step)()

    return inner


async def _tables(session: AsyncSession) -> set[str]:
    rows = await session.execute(
        text(
            "SELECT table_name FROM information_schema.tables"
            " WHERE table_schema = current_schema() AND table_name LIKE 'discord_%_facts'"
        )
    )
    return set(rows.scalars())


@pytest.mark.fresh_schema
async def test_the_raw_facts_tables_round_trip(db_session: AsyncSession) -> None:
    connection = await db_session.connection()
    assert await _tables(db_session) == TABLES, "the models have them"
    await connection.run_sync(_run("discord_raw_audience_facts", "downgrade"))
    assert await _tables(db_session) == set()
    await connection.run_sync(_run("discord_raw_audience_facts", "upgrade"))
    assert await _tables(db_session) == TABLES


@pytest.mark.fresh_schema
async def test_root_wrapped_watch_ids_unwrap_and_the_downgrade_restores_them(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    principal = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="discord", external_id="123"
    )

    def watch(parent: str) -> Watch:
        return Watch(
            id=uuid.uuid4(),
            tenant_id=tenant.id,
            owner_account_id=principal.account_id,
            owner_external_id="123",
            platform="discord",
            parent_channel_id=parent,
            thread_id="4242",
            agent_id="ag_1",
            agent_name="analyst",
            session_id="session-1",
            delivery="thread",
            instructions="Report changes.",
            producer=f"watch:{uuid.uuid4()}",
            page_id=uuid.uuid4(),
            source="poll",
            source_state={"etag": "e1"},
            expires_at=datetime.now(UTC) + timedelta(days=1),
        )

    watches = [watch("root='4241'"), watch("4241"), watch("root='not-an-id'")]
    db_session.add_all(watches)
    await db_session.flush()
    ids = [w.id for w in watches]
    connection = await db_session.connection()

    async def rows() -> list[tuple[str, dict[str, str]]]:
        db_session.expire_all()
        found = [await db_session.scalar(select(Watch).where(Watch.id == i)) for i in ids]
        return [(w.parent_channel_id, w.source_state) for w in found if w is not None]

    before = await rows()
    await connection.run_sync(_run("watch_root_channel_ids", "upgrade"))
    assert await rows() == [
        ("4241", {"etag": "e1", "root_channel_id": "root='4241'"}),
        *before[1:],
    ], "only a wrapped numeric id changes"
    await connection.run_sync(_run("watch_root_channel_ids", "downgrade"))
    assert await rows() == before
