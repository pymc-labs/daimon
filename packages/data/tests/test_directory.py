"""The directory of who reads which room, as security data: each way it can go wrong (a person
removed from a room, a room closed to the workspace, a late joiner, a room deleted, a person's
own facts expired, a shortened answer, two publications at once, a workspace deleted) ends
with the person reading no more than the directory now says, and an audience built before the
change read as stale."""

from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import timedelta

import pytest
from daimon.core.audience import room_holder, scope
from daimon.core.changes.journal import Entry, record
from daimon.core.directory import (
    DEFAULT_TTL,
    DirectoryRefused,
    DirectoryRoomReaders,
    PersonFacts,
    PlatformOrigin,
    Population,
    directory_generation,
    publish_people,
    publish_room,
    reach,
)
from daimon.core.ids import RecordId, RoomKey, TenantId
from daimon.data.demo_edit import NewTitle
from daimon.data.store import StaleRead
from daimon.testing.data_template import superuser
from daimon.testing.data_world import DataDb, World
from daimon.testing.migrations import load_migration
from daimon.testing.sources.chat_world import (
    NOBODY,
    NOW,
    Publication,
    at,
    audience_of,
    person,
    publish,
    publish_rooms,
    read_as,
    read_with,
    run,
)
from daimon.testing.sources.made_up_chat import MadeUpChat
from daimon.testing.world import WORLD
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

ALICE, BOB, CAROL = person("alice"), person("bob"), person("carol")
#: Every table of the directory, its generation count among them.
DIRECTORY_TABLES: tuple[str, ...] = load_migration("data_source_and_directory").DIRECTORY_TABLES
#: The change journal, whose rows go with their workspace as the directory's do.
JOURNAL: str = load_migration("change_journal").TABLE


async def _generation(world: World) -> int:
    async with world.engine.begin() as conn:
        return await directory_generation(conn, world.tenant_id)


async def _said(world: World, *said: tuple[RoomKey, str]) -> MadeUpChat:
    """The world's directory published, and one message of each (room, author) stored, on 5
    December."""
    chat = MadeUpChat()
    for room, login in said:
        chat.say(room, at(5), login, f"{login} was here")
    await publish(world, chat)
    await run(world, chat)
    return chat


def _titles(rows: list[tuple[str, str]]) -> list[str]:
    return [title for title, _ in rows]


async def test_a_publication_that_shortens_freshness_moves_the_generation(world: World) -> None:
    """An answer that now lasts less moves the directory generation, so an audience built on
    the longer answer is stale; one that lasts as long or longer does not."""
    chat = await _said(world, (WORLD.general, "alice"), (WORLD.build, "alice"))
    before = await audience_of(world, ALICE)
    first = await _generation(world)
    await publish(world, chat)
    assert await _generation(world) == first, "the same freshness again moves nothing"
    await publish(world, chat, Publication(fresh_for=timedelta(minutes=5)))
    shortened = await _generation(world)
    assert shortened > first
    with pytest.raises(StaleRead):
        await read_with(world, before)
    await publish(world, chat)
    assert await _generation(world) == shortened, "a longer answer moves nothing"


async def test_a_person_left_out_of_a_room_reads_it_no_more(world: World) -> None:
    chat = await _said(world, (WORLD.build, "alice"))
    before = await audience_of(world, ALICE)
    assert _titles(await read_with(world, before)) == ["build 2026-12-05"]
    await publish(world, chat, Publication(readers={WORLD.build: ("carol",)}))
    with pytest.raises(StaleRead):
        await read_with(world, before)
    assert await read_as(world, ALICE) == []
    assert _titles(await read_as(world, CAROL)) == ["build 2026-12-05"]


async def test_the_store_login_cannot_set_the_generation_back(world: World) -> None:
    """The generation only goes up: the store's login can neither lower it nor delete its row,
    so an audience made stale by a change never reads again. Raising it only makes reads
    stale."""
    chat = await _said(world, (WORLD.build, "alice"))
    before = await audience_of(world, ALICE)
    await publish(world, chat, Publication(readers={WORLD.build: ("carol",)}))
    then, now = before.epochs.directory, await _generation(world)
    assert then is not None and then < now
    for sql, refused in (
        ("UPDATE dir_generations SET generation = :g", "never goes back"),
        ("UPDATE dir_generations SET generation = 1", "never goes back"),
        ("DELETE FROM dir_generations", "permission denied"),
    ):
        with pytest.raises(DBAPIError, match=refused):
            async with world.engine.begin() as conn:
                await scope(conn, world.tenant_id)
                await conn.execute(text(sql), {"g": then})
    with pytest.raises(StaleRead):
        await read_with(world, before)
    current = await audience_of(world, CAROL)
    assert _titles(await read_with(world, current)) == ["build 2026-12-05"]
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        await conn.execute(text("UPDATE dir_generations SET generation = generation + 5"))
    assert await _generation(world) == now + 5
    with pytest.raises(StaleRead):
        await read_with(world, current)


async def test_a_room_closed_to_the_workspace_is_read_by_its_listed_readers_alone(
    world: World,
) -> None:
    chat = await _said(world, (WORLD.lobby, "ted"))
    before = await audience_of(world, BOB)
    assert _titles(await read_with(world, before)) == ["lobby 2026-12-05"]
    await publish(world, chat, Publication(unlisted={WORLD.lobby: frozenset()}))
    with pytest.raises(StaleRead):
        await read_with(world, before)
    assert await read_as(world, BOB) == []
    assert _titles(await read_as(world, person("ted"))) == ["lobby 2026-12-05"]


async def test_a_late_joiner_reads_none_of_the_rooms_stored_history(world: World) -> None:
    """A reader whose history of the room starts late holds no key to its stored days, even
    when the room is open to the whole workspace; their history start alone moves the
    generation."""
    chat = await _said(world, (WORLD.nohist, "alice"))
    assert _titles(await read_as(world, ALICE)) == ["late-joiners 2026-12-05"]
    assert await read_as(world, CAROL) == []
    opened = {WORLD.nohist: frozenset({Population.WORKSPACE_FULL_MEMBERS})}
    await publish(world, chat, Publication(unlisted=opened))
    assert _titles(await read_as(world, BOB)) == ["late-joiners 2026-12-05"]
    assert await read_as(world, CAROL) == [], "a population does not undo a history start"
    before = await audience_of(world, CAROL)
    await publish(world, chat, Publication(unlisted=opened, history_from={WORLD.nohist: {}}))
    with pytest.raises(StaleRead):
        await read_with(world, before)
    assert _titles(await read_as(world, CAROL)) == ["late-joiners 2026-12-05"]


async def test_a_room_deleted_takes_its_readers_and_moves_the_generation(world: World) -> None:
    await _said(world, (WORLD.build, "alice"))
    before = await audience_of(world, ALICE)
    first = await _generation(world)
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        await conn.execute(text("DELETE FROM dir_rooms WHERE room_key = :k"), {"k": WORLD.build})
        left = await conn.execute(
            text("SELECT count(*) FROM dir_room_readers WHERE room_key = :k"), {"k": WORLD.build}
        )
        assert left.scalar() == 0
    assert await _generation(world) > first
    with pytest.raises(StaleRead):
        await read_with(world, before)
    assert await read_as(world, ALICE) == []


async def test_a_person_whose_own_facts_expired_reads_nothing(world: World) -> None:
    """A person reads nothing once the directory's facts about them expire, though a room
    published since still lists them: a person who left is out once their facts lapse."""
    chat = await _said(world, (WORLD.general, "alice"))
    async with world.engine.begin() as conn:
        now = await reach(conn, world.tenant_id, ALICE, now=NOW)
    assert (now.known, now.until) == (True, NOW + DEFAULT_TTL)
    assert room_holder(WORLD.general) in now.held
    later = NOW + timedelta(minutes=8)
    await publish_rooms(world, chat, Publication(now=later))
    after = NOW + DEFAULT_TTL + timedelta(minutes=1)
    assert await read_as(world, ALICE, now=after) == []
    async with world.engine.begin() as conn:
        gone = await reach(conn, world.tenant_id, ALICE, now=after)
    assert (gone.held, gone.known, gone.until) == (frozenset(), False, None)


async def test_a_reader_listed_twice_in_one_answer_is_refused(world: World) -> None:
    chat = await _said(world)
    answer = Publication().answer(chat.room(WORLD.build))
    late = replace(next(r for r in answer.readers if r.identity == ALICE), history_from=NOW)
    twice = DirectoryRoomReaders(
        answer.room_key, answer.kind, answer.readers | {late}, answer.unlisted, answer.freshness
    )
    with pytest.raises(DirectoryRefused) as refused:
        async with world.engine.begin() as conn:
            await publish_room(conn, world.tenant_id, twice, now=NOW, ttl=DEFAULT_TTL)
    assert refused.value.code == "reader_twice"


async def _waiting_on_a_lock(engine: AsyncEngine) -> None:
    """Return once a session of this database waits on a lock (a bounded, short poll)."""
    for _ in range(500):
        async with engine.connect() as conn:
            found = await conn.execute(
                text(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                    "AND wait_event_type = 'Lock'"
                )
            )
            if found.scalar():
                return
        await asyncio.sleep(0.01)
    raise AssertionError("no publication waited")


async def test_two_publications_of_a_room_at_once_end_with_one_answer(world: World) -> None:
    """A publication waits for another of the same room, then compares with what that one
    wrote: the room ends with the last answer whole, never a mix or an error. An answer read
    before the one stored, published late, changes nothing."""
    chat = await _said(world, (WORLD.lobby, "ted"))
    room = chat.room(WORLD.build)
    first = Publication(readers={WORLD.build: ("alice",)}).answer(room)
    second = Publication(readers={WORLD.build: ("bob",)}).answer(room)

    async def publish_second() -> bool:
        async with world.engine.begin() as conn:
            return await publish_room(conn, world.tenant_id, second, now=NOW, ttl=DEFAULT_TTL)

    async with world.engine.connect() as conn:
        await conn.begin()
        assert await publish_room(conn, world.tenant_id, first, now=NOW, ttl=DEFAULT_TTL)
        waiting = asyncio.create_task(publish_second())
        await _waiting_on_a_lock(world.engine)
        await conn.commit()
    assert await waiting, "the second answer differs from the first, which it now sees"
    assert await _listed(world) == {BOB.key()}
    earlier = Publication(now=NOW - timedelta(minutes=1), readers={WORLD.build: ("alice",)})
    async with world.engine.begin() as conn:
        assert not await publish_room(conn, world.tenant_id, earlier.answer(room), now=NOW)
        stale = PersonFacts(BOB, PlatformOrigin.GUEST, earlier.freshness)
        await publish_people(conn, world.tenant_id, [stale], now=NOW)
    assert await _listed(world) == {BOB.key()}, "an answer read before the stored one is dropped"
    assert _titles(await read_as(world, BOB)) == ["lobby 2026-12-05"], (
        "a person's facts read before the stored ones are dropped too"
    )


async def _listed(world: World) -> set[str]:
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        listed = await conn.execute(
            text("SELECT identity_key FROM dir_room_readers WHERE room_key = :k"),
            {"k": WORLD.build},
        )
        return set(listed.scalars().all())


@pytest.mark.parametrize(
    ("sql", "moves"),
    [
        ("UPDATE dir_rooms SET name = 'renamed' WHERE room_key = :room", False),
        ("UPDATE dir_rooms SET read_at = read_at + interval '1 minute'", False),
        ("UPDATE dir_rooms SET valid_until = valid_until + interval '1 minute'", False),
        ("UPDATE dir_rooms SET valid_until = valid_until - interval '1 second'", True),
        ("UPDATE dir_rooms SET kind = 'dm' WHERE room_key = :room", True),
        ("UPDATE dir_rooms SET room_key = :moved WHERE room_key = :room", True),
        ("DELETE FROM dir_rooms WHERE room_key = :room", True),
        ("UPDATE dir_room_readers SET history_from = now() WHERE identity_key = :who", True),
        ("UPDATE dir_room_readers SET via = 'permission' WHERE identity_key = :who", True),
        ("UPDATE dir_room_readers SET origin = 'guest' WHERE identity_key = :who", True),
        ("DELETE FROM dir_room_readers WHERE identity_key = :who", True),
        (
            "INSERT INTO dir_room_readers (tenant_id, room_key, identity_key, origin, via) "
            "VALUES (:t, :room, :nobody, 'home', 'member')",
            True,
        ),
        ("DELETE FROM dir_room_unlisted", True),
        ("UPDATE dir_people SET name = 'renamed'", False),
        ("UPDATE dir_people SET valid_until = valid_until + interval '1 minute'", False),
        ("UPDATE dir_people SET valid_until = valid_until - interval '1 second'", True),
        ("UPDATE dir_people SET origin = 'guest' WHERE identity_key = :who", True),
        ("DELETE FROM dir_people WHERE identity_key = :who", True),
        ("UPDATE dir_workspaces SET name = 'renamed'", False),
    ],
)
async def test_each_change_of_who_reads_what_moves_the_generation(
    world: World, sql: str, moves: bool
) -> None:
    """Row by row, whoever writes the directory: a change that can widen what a person reads,
    or shorten how long an answer holds, moves the generation; a name or a later expiry does
    not."""
    await _said(world)
    first = await _generation(world)
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        await conn.execute(
            text(sql),
            {
                "t": world.tenant_id,
                "room": WORLD.build,
                "moved": WORLD.room("299"),
                "who": ALICE.key(),
                "nobody": NOBODY.key(),
            },
        )
    assert (await _generation(world) > first) is moves


#: The tables whose rows go with their workspace: the directory's and the change journal.
_WITH_WORKSPACE = (*(f"public.{t}" for t in DIRECTORY_TABLES), JOURNAL)


def _journaled(tenant_id: TenantId) -> Entry[BaseModel]:
    """A change journaled for the workspace, as the store's login writes one."""
    return Entry(
        tenant_id, "rename_demo_record", "rename", RecordId(uuid.uuid4()), ALICE, "restore",
        NewTitle.of("Kickoff"), NOW,
    )  # fmt: skip


async def _directory_rows(data_db: DataDb, world: World) -> dict[str, int]:
    async with superuser(data_db.template.server, data_db.name) as su:
        return {
            table: (
                await su.execute(
                    text(f"SELECT count(*) FROM {table} WHERE tenant_id = :t"),
                    {"t": world.tenant_id},
                )
            ).scalar_one()
            for table in _WITH_WORKSPACE
        }


_TRUNCATE_ALL_WORKSPACES = """DO $$ DECLARE t regclass; BEGIN
  FOR t IN SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition
              AND n.nspname IN ('public', 'data') AND c.relname NOT LIKE 'dir\\_%' LOOP
    EXECUTE format('ALTER TABLE %s DISABLE TRIGGER USER', t);
  END LOOP;
  TRUNCATE public.tenants CASCADE;
END $$"""


@asynccontextmanager
async def _as_main(data_db: DataDb) -> AsyncIterator[AsyncConnection]:
    """A connection as a role like main's login: every right on every table in `public`, the
    directory's among them, and no member of the store's groups or of the tables' owner."""
    main = f"{data_db.template.prefix}main_{uuid.uuid4().hex[:6]}"
    async with superuser(data_db.template.server, data_db.name) as su:
        await su.execute(text(f'CREATE ROLE "{main}" NOLOGIN'))
        try:
            for kind in ("TABLES", "SEQUENCES"):
                await su.execute(text(f'GRANT ALL ON ALL {kind} IN SCHEMA public TO "{main}"'))
            await su.execute(text(f'SET ROLE "{main}"'))
            yield su
        finally:
            await su.execute(text("RESET ROLE"))
            await su.execute(text(f'DROP OWNED BY "{main}"'))
            await su.execute(text(f'DROP ROLE "{main}"'))


async def test_a_workspace_deleted_takes_its_directory_with_it(
    world: World, data_db: DataDb
) -> None:
    """Main deletes a workspace by its `tenants` row, as the tables' owner or as a role with
    every right on main's schema, the directory's tables among them: the workspace's
    directory rows and its generation go with it, the deletion is not refused, and other
    workspaces keep theirs."""
    worlds = [world] + [
        World(world.engine, world.owner, await world.other_workspace(), world.source_id)
        for _ in range(2)
    ]
    for w in worlds:
        await publish(w, MadeUpChat())
        async with w.engine.begin() as conn:
            await record(conn, _journaled(w.tenant_id), state="confirmed", before=None, after=None)
    by_owner, by_main, kept = worlds
    kept_rows = await _directory_rows(data_db, kept)
    assert all(kept_rows.values())
    await world.as_owner("DELETE FROM tenants WHERE id = :t", {"t": by_owner.tenant_id})
    async with _as_main(data_db) as main:
        await main.execute(text("DELETE FROM tenants WHERE id = :t"), {"t": by_main.tenant_id})
    for gone in (by_owner, by_main):
        assert await _directory_rows(data_db, gone) == dict.fromkeys(_WITH_WORKSPACE, 0)
    assert await _directory_rows(data_db, kept) == kept_rows


async def test_no_one_truncates_the_directory(world: World, data_db: DataDb) -> None:
    """A TRUNCATE moves no generation (it runs no row trigger, and row security does not
    stop it), so it is refused on every table of the directory: by the tables' owner, by a
    role with every right on main's schema, and when it is reached by a cascade. (A plain
    TRUNCATE of a table another references is refused by its foreign key before that.)"""
    await publish(world, MadeUpChat())
    rows = await _directory_rows(data_db, world)
    instead = dict.fromkeys(
        DIRECTORY_TABLES, "delete its rows, which moves the directory's generation"
    )
    instead["dir_generations"] = "its rows go only with their workspace"

    def refused(table: str) -> str:
        return re.escape(f"public.{table} is never truncated: {instead[table]}") + r"\n"

    owner = data_db.engine(data_db.template.migrate_role)
    try:
        for table in DIRECTORY_TABLES:
            with pytest.raises(DBAPIError, match=refused(table)):
                async with owner.begin() as conn:
                    await conn.execute(text(f"TRUNCATE public.{table} CASCADE"))
    finally:
        await owner.dispose()
    async with _as_main(data_db) as main:
        for table in ("dir_people", "dir_generations"):
            with pytest.raises(DBAPIError, match=refused(table)):
                await main.execute(text(f"TRUNCATE public.{table}"))
    async with superuser(data_db.template.server, data_db.name) as su:
        # Deleting workspaces whole: every other table's own triggers are off, in one
        # transaction, so only a directory table the cascade reaches can refuse.
        with pytest.raises(DBAPIError, match=r"public\.dir_[a-z_]+ is never truncated: "):
            await su.execute(text(_TRUNCATE_ALL_WORKSPACES))
    assert await _directory_rows(data_db, world) == rows


async def test_a_person_the_platform_now_calls_an_app_reads_nothing(world: World) -> None:
    """An app is never a reader: once a person's fresh facts say they are an app, the rooms
    that listed them before grant them nothing, with no room published again."""
    await _said(world, (WORLD.general, "alice"))
    assert _titles(await read_as(world, ALICE)) == ["general 2026-12-05"]
    async with world.engine.begin() as conn:
        app = PersonFacts(ALICE, PlatformOrigin.APP, Publication().freshness)
        await publish_people(conn, world.tenant_id, [app], now=NOW)
        found = await reach(conn, world.tenant_id, ALICE, now=NOW)
    assert found.held == frozenset()
    assert await read_as(world, ALICE) == []


async def test_a_room_renamed_through_the_publisher_moves_nothing(world: World) -> None:
    """A new name with the same readers is written in place: the generation stays, and an
    audience built before it still reads."""
    chat = await _said(world, (WORLD.general, "alice"))
    before = await audience_of(world, ALICE)
    first = await _generation(world)
    chat.room(WORLD.general).name = "plaza"
    async with world.engine.begin() as conn:
        answer = Publication().answer(chat.room(WORLD.general))
        assert not await publish_room(conn, world.tenant_id, answer, now=NOW)
        await scope(conn, world.tenant_id)
        named = await conn.execute(
            text("SELECT name FROM dir_rooms WHERE room_key = :k"), {"k": WORLD.general}
        )
        assert named.scalar() == "plaza"
    assert await _generation(world) == first
    assert _titles(await read_with(world, before)) == ["general 2026-12-05"]
