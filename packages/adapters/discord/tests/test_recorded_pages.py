"""The pass reads what this process still owes in pages, over every server it serves."""

from __future__ import annotations

import re
import uuid
from datetime import UTC, datetime
from typing import Any
from unittest.mock import MagicMock

import discord
import pytest
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.discord_message_admissions import DISCORD_ROWS
from daimon.core.stores.message_endings import Owed, scan
from daimon.core.turn.notices import FAILED_NOTICE
from daimon.testing.builders import provision_workspace
from daimon.testing.message_processes import LONG_DEAD_S, register_process
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from .recorded_room import GUILD, Room, open_room

INDEX = "ix_discord_message_admissions_open"
#: For each server `per_server` messages that ended, and behind them, newest first: a dead
#: writer's notice and waiting message, one of mine that waits for a reply, one that a live
#: writer has, and one that an earlier release left open.
FILL = """
INSERT INTO discord_message_admissions (tenant_id, channel_id, message_id, owner_key, created_at,
                                        handled, ending, decided_at, offered_intent_id)
SELECT tenant, '1', (n * 1000 + place)::text, owner, now() - make_interval(secs => n),
       kind IN ('ended', 'owed'),
       CASE kind WHEN 'ended' THEN 'card' WHEN 'owed' THEN 'failed' END,
       CASE WHEN kind IN ('ended', 'owed') THEN now() END,
       CASE kind WHEN 'mine' THEN gen_random_uuid() END
FROM unnest(CAST(:tenants AS uuid[])) WITH ORDINALITY AS servers (tenant, place),
     generate_series(1, :per_server) AS n,
     LATERAL (SELECT CASE WHEN n > 5 * :open THEN 'ended'
                     ELSE (ARRAY['owed', 'dead', 'mine', 'live', 'old'])[n % 5 + 1] END) AS k (kind),
     LATERAL (SELECT CASE WHEN kind = 'mine' THEN CAST(:me AS bigint)
                     WHEN kind = 'old' THEN 7
                     WHEN kind = 'live' OR kind = 'ended' AND n % 2 = 0 THEN CAST(:live AS bigint)
                     ELSE CAST(:dead AS bigint) END) AS o (owner)
"""


async def serve(room: Room, servers: int) -> list[uuid.UUID]:
    """Further servers of this bot, all set up. Their tenants and the room's own."""
    for guild_id in range(GUILD + 1, GUILD + servers):
        await provision_workspace(room.sessions, str(guild_id))
        guild = MagicMock(spec=discord.Guild)
        guild.id = guild_id
        room.bot._connection._guilds[guild_id] = guild  # pyright: ignore[reportPrivateUsage]
    return [
        derive_tenant_uuid(platform="discord", workspace_id=str(guild_id))
        for guild_id in range(GUILD, GUILD + servers)
    ]


async def fill(
    session: AsyncSession, room: Room, tenants: list[uuid.UUID], *, per_server: int, open_each: int
) -> None:
    live = await register_process(session, platform="discord", mode="writer")
    dead = await register_process(
        session, platform="discord", mode="writer", silent_for_s=LONG_DEAD_S
    )
    await session.execute(
        text(FILL),
        {
            "tenants": tenants,
            "per_server": per_server,
            "open": open_each,
            "me": room.me,
            "live": live,
            "dead": dead,
        },
    )
    await session.execute(text("ANALYZE discord_message_admissions"))


async def read_page(
    session: AsyncSession, room: Room, *, after: Owed | None, limit: int
) -> tuple[list[Owed], str, tuple[Any, ...]]:
    """One page with the process's real scope, and the statement that read it."""
    sent: list[tuple[str, tuple[Any, ...]]] = []

    def keep(_c: object, _k: object, sql: str, given: tuple[Any, ...], *_: object) -> None:
        sent.append((sql, given))

    connection = await session.connection()
    event.listen(connection.sync_connection, "before_cursor_execute", keep)
    try:
        page = await scan(
            session,
            DISCORD_ROWS,
            me=room.me,
            scope=room.bot._messages.in_scope(),  # pyright: ignore[reportPrivateUsage]
            window_s=600,
            as_of=datetime.now(UTC),
            after=after,
            limit=limit,
        )
    finally:
        event.remove(connection.sync_connection, "before_cursor_execute", keep)
    ((sql, given),) = sent
    return page, sql, given


async def test_every_page_finds_the_open_messages_of_all_servers_by_their_index(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """Also with a plan made for any parameters, which a kept connection may come to use."""
    async with open_room(db_committing_engine) as room, room.sessions() as session:
        served = await serve(room, 4)
        left = await serve(room, 5)
        room.bot._connection._guilds.pop(GUILD + 4)  # pyright: ignore[reportPrivateUsage]
        await fill(session, room, left, per_server=4000, open_each=3)
        connection = await session.connection()
        pages: list[list[Owed]] = []
        for _ in range(3):
            after = next((page[-1] for page in reversed(pages) if page), None)
            page, sql, given = await read_page(session, room, after=after, limit=18)
            pages.append(page)
            custom = await connection.exec_driver_sql(f"EXPLAIN {sql}", given)
            nulls = ", ".join(["NULL"] * len(set(re.findall(r"\$\d+", sql))))
            await session.execute(text("SET LOCAL plan_cache_mode = force_generic_plan"))
            await connection.exec_driver_sql(f"PREPARE a_page AS {sql}")
            generic = await connection.exec_driver_sql(f"EXPLAIN EXECUTE a_page({nulls})")
            for plan in ("\n".join(custom.scalars()), "\n".join(generic.scalars())):
                assert re.search(f"Index Scan (using|on) {INDEX}", plan), plan
                assert "Seq Scan on discord_message_admissions" not in plan, plan
            await connection.exec_driver_sql("DEALLOCATE a_page")
            await session.execute(text("SET LOCAL plan_cache_mode = auto"))
        await session.rollback()
    # Three kinds are this process's to finish, three times in each of the four servers.
    assert [len(page) for page in pages] == [18, 18, 0]
    found = [row for page in pages for row in page]
    assert len({row.key for row in found}) == 36 and {row.key[0] for row in found} == {*served}
    assert [row.created_at for row in found] == sorted(row.created_at for row in found)


@pytest.mark.parametrize("mode", ["writer", "reader"])
async def test_a_round_goes_on_to_its_last_page_unless_the_messages_are_lost(
    db_committing_engine: AsyncEngine, db_clean: None, mode: str
) -> None:
    """A reader pays a dead writer's debts as well."""
    async with open_room(db_committing_engine, mode=mode) as room:
        for _ in range(3):
            decided = {"handled": True, "ending": "failed", "decided_at": datetime.now(UTC)}
            await room.left_by("writer", room.message(), silent_for_s=LONG_DEAD_S, **decided)
        messages = room.bot._messages  # pyright: ignore[reportPrivateUsage]
        messages.message_pass._page_rows = 1  # pyright: ignore[reportPrivateUsage]
        await room.pass_once()
        assert room.told() == [FAILED_NOTICE] * 3
        messages.stopping = True
        assert await messages.may_scan(), "a stop freezes the pass; it takes no right away"
        room.heartbeat.confirmed_at = None
        assert not await messages.may_scan()
