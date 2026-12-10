"""The read decision on the test world: who asks and from which room give the audience
(`build_audience`), and the store's read entry applies it (`read_demo_records`).

Each decision of what one read may show has a test here: a person in a room and in their own
direct chat, a late joiner, a room open to the whole workspace, a listed reader the directory
no longer knows, a place it does not know, an audience overtaken by the directory, and main's
per-room rules read inside the read's own transaction. So do the ways a
caller might try to read more: a thread, a direct chat with someone else, a renamed or deleted
room, another workspace, and what a read leaves out showing in its count or order.
"""

from __future__ import annotations

import time
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio
from daimon.core.audience import AudienceContext, RoomRule, scope
from daimon.core.authz import Action, Place, Subject, authorize
from daimon.core.channel_audience import mode_from_rows
from daimon.core.directory import (
    AskedFrom,
    DirectoryRoomReaders,
    PersonFacts,
    PlatformOrigin,
    Reader,
    ReaderVia,
    build_audience,
    publish_people,
    publish_room,
)
from daimon.core.ids import Platform, RoomKey, discord_room, person_identity
from daimon.data.read_tool import ANY_TIME, MAX_RECORDS, Period, read_demo_records
from daimon.data.store import StaleRead, load_room_policy
from daimon.testing.data_world import DataDb, World
from daimon.testing.sources.chat_world import NOW, Publication, at, publish, publish_rooms, run
from daimon.testing.sources.made_up_chat import MadeUpChat
from daimon.testing.world import WORLD
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

#: Each person's own direct chat with Daimon: a room of kind ``dm`` that lists only them.
DM: Mapping[str, RoomKey] = {
    login: WORLD.room(str(5000 + n)) for n, login in enumerate(("alice", "bob", "carol", "erin"))
}
#: The rooms a day is stored for, besides the direct chats.
SAID = (
    WORLD.team,
    WORLD.t1,
    WORLD.general,
    WORLD.build,
    WORLD.finance,
    WORLD.acme,
    WORLD.announce,
    WORLD.staffonly,
    WORLD.nohist,
    WORLD.lobby,
)
HOW = Publication(readers={key: (login,) for login, key in DM.items()})

#: What alice reads anywhere she reads alone: each room that lists her, the rooms open to the
#: whole workspace, and her own direct chat.
ALICES = (
    "team",
    "plan-thread",
    "general",
    "build",
    "acme-client",
    "announce",
    "staffonly",
    "late-joiners",
    "lobby",
    "alice-dm",
)
#: What alice, bob and mara may all read: team's readers.
TEAMS = ("team", "plan-thread", "general", "announce", "lobby")


def days(*names: str) -> list[str]:
    return sorted(f"{name} 2026-12-05" for name in names)


async def stored(world: World) -> MadeUpChat:
    """The world's directory with each person's direct chat, and one day stored for each
    room of ``SAID`` and each direct chat, on 5 December."""
    chat = MadeUpChat()
    for login, key in DM.items():
        chat.add_room(key, f"{login}-dm", kind="dm")
        chat.say(key, at(5), login, f"note to self from {login}")
    for key in SAID:
        chat.say(key, at(5), "alice", f"said in {chat.room(key).name}")
    await publish(world, chat, HOW)
    await run(world, chat)
    return chat


def asked(
    login: str, place: RoomKey, *, guild: str = WORLD.guild, platform: Platform = "discord"
) -> AskedFrom:
    channel, _, thread = place.rsplit(":", 1)[1].partition("/")
    user = WORLD.people[login].discord_id if login in WORLD.people else login
    return AskedFrom(platform, guild, channel, thread or None, user)


async def audience_of(
    world: World,
    login: str,
    place: RoomKey,
    *,
    now: datetime = NOW,
    clock: Callable[[], float] = time.monotonic,
) -> AudienceContext | None:
    return await build_audience(
        world.engine, world.tenant_id, asked(login, place), now=now, clock=clock
    )


async def titles(
    world: World, login: str, place: RoomKey, *, now: datetime = NOW, limit: int = MAX_RECORDS
) -> list[str]:
    """What ``login`` asking in ``place`` at ``now`` is shown, by title."""
    audience = await audience_of(world, login, place, now=now)
    return sorted(r.title for r in await read_demo_records(world.engine, audience, limit=limit))


async def test_a_person_reads_alone_in_their_dm_and_with_every_reader_in_a_room(
    world: World,
) -> None:
    """The same person asking in a room and then in their own direct chat: in the room they
    are shown only what every reader of the room may read, in the direct chat all they may."""
    await stored(world)
    assert await titles(world, "alice", DM["alice"]) == days(*ALICES)
    assert await titles(world, "alice", WORLD.team) == days(*TEAMS), "bob and mara read it too"
    assert await titles(world, "alice", DM["alice"]) == days(*ALICES), "nothing carries over"
    assert await titles(world, "mara", WORLD.team) == days(*TEAMS)
    assert await titles(world, "erin", DM["erin"]) == days("erin-dm"), "a guest of the server"
    audience = await audience_of(world, "alice", WORLD.team)
    got = await read_demo_records(world.engine, audience)
    assert [r.text for r in got if r.title == "team 2026-12-05"] == [
        "10:00 UTC alice: said in team\n"
    ]


async def test_a_made_up_chats_days_have_no_link_in_discord(world: World) -> None:
    """The made-up chat's days have Discord-shaped rooms, and one even names a first message:
    none gets a link, since its source is not Discord's (`connectors.discord.day_link`)."""
    await stored(world)
    audience = await audience_of(world, "alice", WORLD.team)
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        await conn.execute(
            text(
                'UPDATE data.records SET payload = payload || \'{"first_message": "7001"}\' '
                "WHERE source_id = :s AND payload->>'room' = :k"
            ),
            {"s": world.source_id, "k": WORLD.team},
        )
    read = await read_demo_records(world.engine, audience)
    assert {r.title for r in read} >= {"team 2026-12-05", "plan-thread 2026-12-05"}
    assert [r.link for r in read] == [None] * len(read)


async def test_a_late_joiner_stays_in_the_rooms_audience(world: World) -> None:
    """carol joined late-joiners on 6 December: she reads none of its stored history, and
    because she reads the room, nobody asking there is shown it either."""
    await stored(world)
    for login in ("alice", "bob", "carol"):
        got = await titles(world, login, WORLD.nohist)
        assert got == days("general", "announce", "lobby"), login
    assert "late-joiners 2026-12-05" in await titles(world, "alice", DM["alice"])
    assert "late-joiners 2026-12-05" not in await titles(world, "carol", DM["carol"])


async def test_a_room_open_to_the_whole_workspace_is_decided_by_its_own_key(
    world: World,
) -> None:
    """announce is open to everyone in the workspace, and lists alice and bob, who share many
    rooms: asking there shows only what holding announce's own key reads."""
    await stored(world)
    assert await titles(world, "alice", WORLD.announce) == days("announce")
    assert await titles(world, "ted", WORLD.lobby) == days("lobby")


async def test_a_listed_reader_the_directory_no_longer_knows_makes_the_room_read_nothing(
    world: World,
) -> None:
    """bob's own facts are gone, or were never imported: every room that lists him gives no
    audience and reads nothing, even one open to the whole workspace. A room that does not
    list him reads as before."""
    await stored(world)
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        bob = {"i": WORLD.did("bob").key()}
        await conn.execute(text("DELETE FROM dir_people WHERE identity_key = :i"), bob)
    for room in (WORLD.team, WORLD.announce, WORLD.nohist):
        assert await audience_of(world, "alice", room) is None, room
        assert await titles(world, "alice", room) == [], room
    assert await titles(world, "alice", WORLD.build) == days(
        "build", "general", "announce", "lobby"
    )


async def test_a_room_listing_many_people_is_built_in_as_many_statements_as_a_small_one(
    world: World,
) -> None:
    """The listed readers are looked up together: alice asking in a room that lists 64 people
    sends the database as many statements as asking in one that lists 8."""
    await publish(world, MadeUpChat())
    others = [person_identity("discord", WORLD.guild, str(900_000 + n)) for n in range(63)]
    rooms = {8: WORLD.room("6008"), 64: WORLD.room("6064")}
    async with world.engine.begin() as conn:
        await publish_people(
            conn, world.tenant_id, [PersonFacts(who, PlatformOrigin.HOME) for who in others]
        )
        for size, key in rooms.items():
            listed = (WORLD.did("alice"), *others[: size - 1])
            readers = frozenset(
                Reader(who, PlatformOrigin.HOME, ReaderVia.MEMBER) for who in listed
            )
            answer = DirectoryRoomReaders(key, "channel", readers, frozenset())
            await publish_room(conn, world.tenant_id, answer)
    sent: list[object] = []

    def count(*args: object) -> None:
        sent.append(args[2])

    statements: dict[int, int] = {}
    event.listen(world.engine.sync_engine, "before_cursor_execute", count)
    try:
        for listed, key in rooms.items():
            sent.clear()
            got = await audience_of(world, "alice", key)
            assert got is not None and len(got.room_readers or ()) == listed
            statements[listed] = len(sent)
    finally:
        event.remove(world.engine.sync_engine, "before_cursor_execute", count)
    assert statements[8] == statements[64], statements


async def test_a_place_the_directory_does_not_know_gives_no_audience(world: World) -> None:
    """A room never published, a thread the directory does not know (never its parent), a
    channel that is not a number, another server's room and an asker the directory does not
    know: no audience at all, never the asker's own reach."""
    await stored(world)
    for where in (
        asked("alice", WORLD.room("299")),
        asked("alice", WORLD.room("201", "399")),
        replace(asked("alice", WORLD.team), channel_id="team"),
        asked("alice", WORLD.team, guild="200"),
        asked("4242", WORLD.team),
    ):
        assert await build_audience(world.engine, world.tenant_id, where, now=NOW) is None, where
    assert await read_demo_records(world.engine, None) == []


@pytest.mark.parametrize("platform", ["slack", "teams", "web", "cli"])
async def test_a_place_on_another_platform_gives_no_audience(
    world: World, platform: Platform
) -> None:
    """Only Discord is built: anywhere else gives no audience, before the directory is read."""
    nowhere = create_async_engine(
        "postgresql+asyncpg://nobody@127.0.0.1:1/none", poolclass=NullPool
    )
    for engine in (world.engine, nowhere):
        where = asked("alice", WORLD.team, platform=platform)
        assert await build_audience(engine, world.tenant_id, where, now=NOW) is None
    await nowhere.dispose()


async def test_the_place_is_the_room_asked_in(world: World) -> None:
    await stored(world)
    got = await audience_of(world, "alice", WORLD.t1)
    assert got is not None
    assert (got.tenant_id, got.asker, got.place) == (world.tenant_id, WORLD.did("alice"), WORLD.t1)


@pytest.mark.parametrize(("limit", "shown"), [(0, 1), (1, 1), (3, 3), (500, MAX_RECORDS)])
async def test_the_limit_is_bounded(world: World, limit: int, shown: int) -> None:
    chat = MadeUpChat()
    for day in range(1, MAX_RECORDS + 4):
        chat.say(WORLD.general, datetime(2026, 11, day, 10, tzinfo=UTC), "alice", f"day {day}")
    await publish(world, chat, HOW)
    await run(world, chat)
    assert len(await titles(world, "alice", WORLD.general, limit=limit)) == shown


async def test_what_a_read_leaves_out_changes_neither_its_count_nor_its_order(
    world: World,
) -> None:
    """Newer days in staffonly, which mara does not read, change nothing that alice is shown
    in team: not how many, not which, not in what order."""
    chat = await stored(world)
    audience = await audience_of(world, "alice", WORLD.team)
    before = [(r.id, r.title) for r in await read_demo_records(world.engine, audience, limit=3)]
    for day in (6, 7):
        chat.say(WORLD.staffonly, at(day), "bob", "newer, and not for mara")
    await run(world, chat)
    audience = await audience_of(world, "alice", WORLD.team)
    after = [(r.id, r.title) for r in await read_demo_records(world.engine, audience, limit=3)]
    assert after == before and len(after) == 3
    assert "staffonly 2026-12-07" in await titles(world, "alice", DM["alice"])


async def test_the_audiences_clock_starts_when_its_time_is_taken(world: World) -> None:
    """The time an audience is built at is taken before the directory is read, and its own
    clock starts there too: reads that take a minute never make it look younger."""
    await stored(world)
    ticks = [1000.0]

    def tick(*_: object) -> None:
        ticks[0] += 30.0

    event.listen(world.engine.sync_engine, "before_cursor_execute", tick)
    try:
        got = await audience_of(world, "alice", WORLD.team, clock=lambda: ticks[0])
    finally:
        event.remove(world.engine.sync_engine, "before_cursor_execute", tick)
    assert got is not None and ticks[0] > 1000.0, "the directory reads took time"
    assert got.use_time() == NOW + timedelta(seconds=ticks[0] - 1000.0)


async def test_an_audience_the_directory_moved_since_is_a_stale_read(world: World) -> None:
    """alice's audience in team was built while ted did not read team; then he was added.
    That audience would show ted what only alice, bob and mara read, so a read with it is
    refused as stale, and the one built again shows only what ted reads too: team itself, and
    the rooms open to the whole workspace."""
    chat = await stored(world)
    before = await audience_of(world, "alice", WORLD.team)
    assert before is not None
    readers = {**HOW.readers, WORLD.team: ("alice", "bob", "mara", "ted")}
    await publish_rooms(world, chat, replace(HOW, readers=readers))
    with pytest.raises(StaleRead):
        await read_demo_records(world.engine, before)
    assert await titles(world, "alice", WORLD.team) == days("team", "announce", "lobby")


async def test_a_room_deleted_after_the_audience_was_built_reads_nothing(world: World) -> None:
    await stored(world)
    before = await audience_of(world, "alice", WORLD.team)
    assert before is not None
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        await conn.execute(text("DELETE FROM dir_rooms WHERE room_key = :k"), {"k": WORLD.team})
    with pytest.raises(StaleRead):
        await read_demo_records(world.engine, before)
    assert await audience_of(world, "alice", WORLD.team) is None


async def test_a_renamed_room_is_the_same_room(world: World) -> None:
    """team renamed to finance is still team: asking there shows what team's readers read,
    never finance's day."""
    chat = await stored(world)
    chat.room(WORLD.team).name = "finance"
    await publish_rooms(world, chat, HOW)
    assert await titles(world, "alice", WORLD.team) == days(*TEAMS)


async def test_a_thread_is_its_own_room(world: World) -> None:
    await stored(world)
    assert await titles(world, "alice", WORLD.t1) == days(*TEAMS)


#: general's thread, a private thread of general that only alice and bob read, a room whose
#: id begins with general's, and a thread of team whose id ends with general's thread's.
GENERAL_THREAD, PRIVATE_THREAD = WORLD.room("202", "302"), WORLD.room("202", "303")
ANNEX = WORLD.room("2021")
TEAM_THREAD = WORLD.room("201", "1302")
#: A thread of the same id as general's, in another server's room of general's id.
ELSEWHERE_THREAD = discord_room("900", "202", "302")
#: Each room a day says "lantern" in, by its key: its name, its readers and the days.
LANTERN_DAYS: Mapping[RoomKey, tuple[str, tuple[str, ...], tuple[int, ...]]] = {
    WORLD.general: ("general", WORLD.rooms[WORLD.general].readers, (1, 2)),
    GENERAL_THREAD: ("general-thread", WORLD.rooms[WORLD.general].readers, (3,)),
    PRIVATE_THREAD: ("general-private", ("alice", "bob"), (4,)),
    ANNEX: ("general-annex", WORLD.rooms[WORLD.general].readers, (4,)),
    WORLD.team: ("team", WORLD.rooms[WORLD.team].readers, (6, 7)),
    TEAM_THREAD: ("team-thread", WORLD.rooms[WORLD.team].readers, (6,)),
    ELSEWHERE_THREAD: ("elsewhere-thread", WORLD.rooms[WORLD.general].readers, (5,)),
}


async def stored_rooms(world: World) -> None:
    """The stored world (`stored`) with ``LANTERN_DAYS``: team's are the newest days."""
    chat = MadeUpChat()
    readers = dict(HOW.readers)
    for key, (name, who, on) in LANTERN_DAYS.items():
        if key not in chat.rooms_by_key:
            chat.add_room(key, name)
        readers[key] = who
        for day in on:
            chat.say(key, at(day), "alice", "lantern")
    for login, key in DM.items():
        chat.add_room(key, f"{login}-dm", kind="dm")
        chat.say(key, at(5), login, f"note to self from {login}")
    for key in SAID:
        chat.say(key, at(5), "alice", f"said in {chat.room(key).name}")
    await publish(world, chat, replace(HOW, readers=readers))
    await run(world, chat)


async def in_room(
    world: World,
    login: str,
    place: RoomKey,
    room: RoomKey,
    *,
    query: str | None = None,
    period: Period = ANY_TIME,
    limit: int = MAX_RECORDS,
) -> list[str]:
    """What ``login`` asking in ``place`` is shown of ``room`` and its threads, by title, in
    the read's own order."""
    audience = await audience_of(world, login, place)
    got = await read_demo_records(
        world.engine, audience, limit=limit, query=query, period=period, room=room
    )
    return [r.title for r in got]


#: The 2nd and 3rd of December.
SECOND_AND_THIRD = Period(at(2, 0), at(4, 0))


async def test_a_room_reads_its_own_days_and_its_threads_newest_or_by_words(world: World) -> None:
    """alice, in her direct chat, reads general and its threads alone, the newest first or by
    words, though team's days are newer and the room whose id begins with general's says the
    same words. The period and the limit apply to general's days, not to everything's: with
    room to spare, all of general's days come back."""
    await stored_rooms(world)
    alone = DM["alice"]
    general = [
        "general 2026-12-05",
        "general-private 2026-12-04",
        "general-thread 2026-12-03",
        "general 2026-12-02",
        "general 2026-12-01",
    ]
    assert await in_room(world, "alice", alone, WORLD.general) == general
    assert await in_room(world, "alice", alone, WORLD.general, limit=5) == general
    assert await in_room(world, "alice", alone, WORLD.general, limit=2) == general[:2]
    newest = await titles(world, "alice", alone, limit=5)
    assert "general 2026-12-01" not in newest, "without the room, newer days fill the limit"
    period = SECOND_AND_THIRD
    assert await in_room(world, "alice", alone, WORLD.general, period=period) == general[2:4]
    assert await in_room(world, "alice", alone, WORLD.general, period=period, limit=1) == [
        "general-thread 2026-12-03"
    ]
    words = sorted(general[1:])  # by score, all equal, then by title
    assert await in_room(world, "alice", alone, WORLD.general, query="lantern") == words
    by_words = await in_room(world, "alice", alone, WORLD.general, query="lantern", limit=2)
    assert by_words == words[:2]
    assert await in_room(
        world, "alice", alone, WORLD.general, query="lantern", period=period, limit=1
    ) == ["general 2026-12-02"]


async def test_a_room_never_shows_a_private_thread_its_asker_or_its_place_may_not_read(
    world: World,
) -> None:
    """general's private thread, which only alice and bob read: carol, in her direct chat,
    and alice, in general, whose other readers do not all read it, never get its day by
    choosing general, newest or by words; bob, alone, does."""
    await stored_rooms(world)
    private = "general-private 2026-12-04"
    for login, place in (("carol", DM["carol"]), ("alice", WORLD.general)):
        for query in (None, "lantern"):
            shown = await in_room(world, login, place, WORLD.general, query=query)
            assert shown and private not in shown, (login, query)
    assert private in await in_room(world, "bob", DM["bob"], WORLD.general)


async def test_a_room_whose_id_begins_another_rooms_selects_only_itself(world: World) -> None:
    """general's id is the start of the annex's: choosing general never reads the annex, and
    choosing the annex reads it alone, newest or by words."""
    await stored_rooms(world)
    alone = DM["alice"]
    for query in (None, "lantern"):
        shown = await in_room(world, "alice", alone, WORLD.general, query=query)
        assert "general-annex 2026-12-04" not in shown, query
        annex = await in_room(world, "alice", alone, ANNEX, query=query)
        assert annex == ["general-annex 2026-12-04"], query


async def test_a_threads_own_id_selects_that_thread_alone(world: World) -> None:
    """A thread named by its own id, as a room is: general's thread reads its own day, not
    general's or its private sibling's, and not team's thread, whose id ends with its id; team's
    thread reads its own alone. carol, who does not read general's private thread, reads
    nothing of it by its id, as alice and bob read it; newest or by words, each time."""
    await stored_rooms(world)
    alice, carol, bob = DM["alice"], DM["carol"], DM["bob"]
    for query in (None, "lantern"):
        thread = await in_room(world, "alice", alice, WORLD.room("302"), query=query)
        assert thread == ["general-thread 2026-12-03"], query
        suffixed = await in_room(world, "alice", alice, WORLD.room("1302"), query=query)
        assert suffixed == ["team-thread 2026-12-06"], query
        private = WORLD.room("303")
        assert await in_room(world, "carol", carol, private, query=query) == [], query
        for login, place in (("alice", alice), ("bob", bob)):
            shown = await in_room(world, login, place, private, query=query)
            assert shown == ["general-private 2026-12-04"], (login, query)


async def test_a_threads_id_selects_no_thread_of_another_server(world: World) -> None:
    """A thread's id is keyed in the asker's server: another server's thread with the same id,
    stored in the same copy and readable, is not read by it, newest or by words, and is read
    by its own server's key."""
    await stored_rooms(world)
    alice = DM["alice"]
    elsewhere = "elsewhere-thread 2026-12-05"
    assert elsewhere in await titles(world, "alice", alice), "the other server's day is readable"
    for query in (None, "lantern"):
        thread = await in_room(world, "alice", alice, WORLD.room("302"), query=query)
        assert thread == ["general-thread 2026-12-03"], query
        own = await in_room(world, "alice", alice, discord_room("900", "302"), query=query)
        assert own == [elsewhere], query


#: A thread id the directory holds no room for in any channel, as Discord's directory holds
#: none for any thread.
NEW_THREAD = "399"


def in_thread(login: str, room: RoomKey, thread: str, *, public: bool) -> AskedFrom:
    """``login`` asking in ``thread`` of ``room``, as their turn's origin records it."""
    return replace(asked(login, room), thread_id=thread, public_thread=public)


def public_threads() -> list[tuple[RoomKey, AskedFrom]]:
    """Each room of the world with a public thread asked in, as alice: a new thread in every
    room that is not itself a thread, and team's plan-thread, which the directory also holds
    as a room of its own."""
    parents = [key for key, room in WORLD.rooms.items() if room.parent is None]
    threads = [(key, in_thread("alice", key, NEW_THREAD, public=True)) for key in parents]
    t1 = WORLD.t1.rsplit("/", 1)[1]
    return [*threads, (WORLD.team, in_thread("alice", WORLD.team, t1, public=True))]


@pytest_asyncio.fixture
async def pooled(data_db: DataDb) -> AsyncIterator[AsyncEngine]:
    """The app's test login on one pooled connection, as the server's: the tests that ask in
    every room as every member stay quick."""
    engine = data_db.engine(connections=1)
    try:
        yield engine
    finally:
        await engine.dispose()


async def test_a_public_thread_reads_as_its_room_for_every_member(
    world: World, pooled: AsyncEngine
) -> None:
    """Every member of the server asking in a public thread of every room gets exactly the
    audience of the same question in the room, and reads the same records, record for record:
    nothing more, nothing less, whether or not the directory holds the thread as a room."""
    await stored(world)
    read_something = 0
    for login in WORLD.people:
        for room, thread in public_threads():
            here = replace(thread, user_id=WORLD.people[login].discord_id)
            got = await build_audience(pooled, world.tenant_id, here, now=NOW)
            in_room = replace(here, thread_id=None, public_thread=False)
            want = await build_audience(pooled, world.tenant_id, in_room, now=NOW)
            assert got == want and (want is None or want.place == room), (login, here)
            mine = [(r.id, r.text) for r in await read_demo_records(pooled, got)]
            theirs = [(r.id, r.text) for r in await read_demo_records(pooled, want)]
            assert mine == theirs, (login, here)
            read_something += bool(mine)
    assert read_something > len(WORLD.people), "most members read something in most rooms"
    team = in_thread("alice", WORLD.team, NEW_THREAD, public=True)
    audience = await build_audience(world.engine, world.tenant_id, team, now=NOW)
    shown = sorted(r.title for r in await read_demo_records(world.engine, audience))
    assert shown == days(*TEAMS), "with every room team's readers all read"


async def test_a_private_thread_reads_nothing(world: World, pooled: AsyncEngine) -> None:
    """A thread the platform did not call public, or whose origin never recorded it, is its
    own place. The directory holds no room for a new thread, so every member asking there gets
    no audience and reads nothing, in every room, where the same thread called public reads as
    its room."""
    await stored(world)
    for login in WORLD.people:
        for _, thread in public_threads()[:-1]:
            here = replace(thread, user_id=WORLD.people[login].discord_id, public_thread=False)
            assert await build_audience(pooled, world.tenant_id, here, now=NOW) is None
    team = in_thread("alice", WORLD.team, NEW_THREAD, public=False)
    assert await build_audience(world.engine, world.tenant_id, team, now=NOW) is None
    public = replace(team, public_thread=True)
    assert await build_audience(world.engine, world.tenant_id, public, now=NOW) is not None


async def test_a_public_thread_of_a_room_the_directory_does_not_know_reads_nothing(
    world: World,
) -> None:
    """A public thread reads as its room and nothing else: in a room never published, in
    another server's room, or asked by someone the directory does not know, it gives no
    audience, never the asker's own reach."""
    await stored(world)
    for where in (
        in_thread("alice", WORLD.room("299"), NEW_THREAD, public=True),
        replace(in_thread("alice", WORLD.team, NEW_THREAD, public=True), guild="200"),
        in_thread("4242", WORLD.team, NEW_THREAD, public=True),
    ):
        assert await build_audience(world.engine, world.tenant_id, where, now=NOW) is None, where


async def test_a_member_removed_from_the_parent_reads_nothing_in_its_thread(
    world: World,
) -> None:
    """bob's audience in a public thread of team was built while he read team; then team and
    its plan-thread stop listing him. The read with that audience is refused as stale, so
    nothing is read, and a question there now reads none of team's days or its thread's,
    exactly as the same question in team."""
    chat = await stored(world)
    thread = in_thread("bob", WORLD.team, NEW_THREAD, public=True)
    before = await build_audience(world.engine, world.tenant_id, thread, now=NOW)
    assert before is not None
    shown = {r.title for r in await read_demo_records(world.engine, before)}
    assert {"team 2026-12-05", "plan-thread 2026-12-05"} <= shown
    readers = {**HOW.readers, WORLD.team: ("alice", "mara"), WORLD.t1: ("alice", "mara")}
    await publish_rooms(world, chat, replace(HOW, readers=readers))
    with pytest.raises(StaleRead):
        await read_demo_records(world.engine, before)
    after = await build_audience(world.engine, world.tenant_id, thread, now=NOW)
    shown = {r.title for r in await read_demo_records(world.engine, after)}
    assert not shown & {"team 2026-12-05", "plan-thread 2026-12-05"}
    assert after == await audience_of(world, "bob", WORLD.team)


async def test_a_dm_with_someone_else_shows_only_what_both_may_read(world: World) -> None:
    """alice asking in bob's direct chat is shown only what bob may read too, and never her
    own direct chat, build or acme-client."""
    await stored(world)
    got = await titles(world, "alice", DM["bob"])
    both = ("team", "plan-thread", "general", "announce", "staffonly", "late-joiners", "lobby")
    assert got == days(*both)


async def test_another_workspace_reads_nothing_of_this_one(world: World) -> None:
    """The same server, room and person named under another workspace: no audience there,
    and this workspace's audience moved to it reads nothing."""
    await stored(world)
    other = await world.other_workspace()
    where = asked("alice", DM["alice"])
    assert await build_audience(world.engine, other, where, now=NOW) is None
    mine = await audience_of(world, "alice", DM["alice"])
    assert mine is not None
    with pytest.raises(StaleRead):
        await read_demo_records(world.engine, replace(mine, tenant_id=other))


def _place(room: RoomKey) -> Place:
    channel, _, thread = room.rsplit(":", 1)[1].partition("/")
    return Place(channel_id=thread or channel, parent_channel_id=channel if thread else None)


def mains_rule(world: World, place: RoomKey, read_in: list[object] | None = None) -> RoomRule:
    """Main's per-room rule for a person with no roles asking in ``place``, read through the
    store's views as the tools read it; ``read_in`` gets the read's transaction id, if any,
    each time the rule is read."""

    async def rule(conn: AsyncConnection, now: datetime) -> Callable[[RoomKey], bool]:
        if read_in is not None:
            read_in.append(await conn.scalar(text("SELECT pg_current_xact_id_if_assigned()")))
        policy = await load_room_policy(conn, world.tenant_id, now=now, resolve_mode=mode_from_rows)
        channel, _, thread = place.rsplit(":", 1)[1].partition("/")
        ids = frozenset({channel, thread or channel})

        def reads(room: RoomKey) -> bool:
            return bool(
                authorize(
                    policy, subject=Subject(), action=Action.READ_CHANNEL,
                    place=_place(room), origin_channel_ids=ids,
                )
            )  # fmt: skip

        return reads

    return rule


async def ruled(
    world: World, login: str, place: RoomKey, read_in: list[object] | None = None
) -> AudienceContext:
    """``login``'s audience in ``place`` under main's per-room rule (``mains_rule``), built
    again on the read's own connection at its release, as the tools build it."""
    rule = mains_rule(world, place, read_in)

    async def build(bind: AsyncEngine | AsyncConnection) -> AudienceContext | None:
        built = await build_audience(bind, world.tenant_id, asked(login, place), now=NOW)
        return None if built is None else built.with_rules(rule, build)

    audience = await build(world.engine)
    assert audience is not None
    return audience


async def test_the_store_login_reads_mains_room_rules_inside_the_reads_transaction(
    world: World, owner: AsyncEngine
) -> None:
    """Main's per-room rules are read on the read's own connection, inside its transaction,
    before it writes anything, by the store's own login through main's views. The server's
    audience hold is on and its facts say team is narrow: alice reads team's day in team and
    not from her direct chat."""
    from daimon.core.audience_facts import RoomFacts
    from daimon.core.stores.audience_facts import StoredRoom, publish_facts
    from daimon.core.stores.domain import FeatureTarget
    from daimon.core.stores.feature_values import set_feature_value
    from sqlalchemy.ext.asyncio import AsyncSession

    await stored(world)
    rooms = {
        str(201 + n): StoredRoom(RoomFacts(contained=n == 0, narrow=n == 0)) for n in range(12)
    }
    rooms |= {key.rsplit(":", 1)[1]: StoredRoom(RoomFacts(False, False)) for key in DM.values()}
    async with AsyncSession(owner) as main, main.begin():
        await set_feature_value(
            main, tenant_id=world.tenant_id, target=FeatureTarget("workspace"),
            key="audience_hold", value="on", set_by=None, surface="chat",
        )  # fmt: skip
        await publish_facts(
            main, tenant_id=world.tenant_id, rooms=rooms, now=NOW,
            fresh_until=NOW + timedelta(hours=1),
        )  # fmt: skip
    await world.main_publishes(fresh_until=None)  # the directory follows main's new facts
    read_in: list[object] = []
    shown: dict[RoomKey, list[str]] = {}
    for place in (WORLD.team, DM["alice"]):
        got = await read_demo_records(world.engine, await ruled(world, "alice", place, read_in))
        shown[place] = sorted(r.title for r in got)
    assert "team 2026-12-05" in shown[WORLD.team]
    assert "team 2026-12-05" not in shown[DM["alice"]]
    assert {"general 2026-12-05", "alice-dm 2026-12-05"} <= set(shown[DM["alice"]])
    # Once as each read opens, before it wrote anything, and again at its release, in it.
    assert read_in[::2] == [None, None], "read in the read's transaction, before it wrote"
    assert None not in read_in[1::2], "read again in the read's transaction at its release"
