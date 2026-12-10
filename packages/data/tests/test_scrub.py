"""A scrub (`daimon.data.sources.scrub`) through the real store, the Discord copy and the
stand-in: what it removes, what the copy writes after it, the gate between them, and the rows
it keeps for good.

#team (201) and its thread are read by alice, bob and mara; bob is scrubbed. On the room's first day bob says
something, mara mentions him and alice names him as plain text, which a scrub does not
cover.
"""

from __future__ import annotations

import ast
import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import daimon.data
import pytest
import pytest_asyncio
from daimon.core.audience import AccessExpr, room_holder, scope
from daimon.core.ids import RecordId, SourceId, discord_room
from daimon.data.connectors.discord import NEUTRAL, person_key
from daimon.data.copy import LOCK_WORK, day_id
from daimon.data.copy.review import stage
from daimon.data.sources import lifecycle, words
from daimon.data.sources.scrub import ScrubBusy, scrub, scrub_person
from daimon.data.store import (
    CHAT_WINDOW,
    PersonRef,
    RecordIn,
    entomb,
    take_exclusive,
    write_record,
)
from daimon.testing.copy_env import Killed, shown_records
from daimon.testing.data_template import superuser
from daimon.testing.data_world import DataDb, World
from daimon.testing.discord_copy import At, DiscordEnv, discord_env
from daimon.testing.discord_standin import GENERIC_403, GUILD, Extra, day_of_id
from daimon.testing.world import WORLD
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection

ROOM = "201"
BOB = WORLD.people["bob"].discord_id
KEY = person_key(GUILD, BOB)
PLAIN_TEXT = "ask bob about the rollout"
#: What a scrub says of the person's own messages.
MESSAGES_STAY = 'Their messages stay, shown under "name removed".'


@pytest_asyncio.fixture
async def env(data_db: DataDb) -> AsyncIterator[DiscordEnv]:
    """#team alone, with bob's three messages on its first day."""
    async with discord_env(data_db, rooms=(ROOM,)) as env:
        day = first_day(env)
        at = datetime.combine(day, time(12), UTC)
        env.server.add_message(ROOM, at, "the rollout is at noon", "bob")
        mention = Extra(mentions=("bob",))
        env.server.add_message(ROOM, at.replace(minute=1), f"<@{BOB}> thanks", "mara", mention)
        env.server.add_message(ROOM, at.replace(minute=2), PLAIN_TEXT, "alice")
        yield env


def ignore(line: str) -> None:
    del line


def first_day(env: DiscordEnv) -> date:
    return min(day_of_id(m.id) for m in env.server.messages[ROOM])


async def hidden(env: DiscordEnv) -> int:
    """The days a `delete` mark hides, refused or not: the reading policy shows none of them
    (`test_marks.py`)."""
    marks = "SELECT count(*) FROM data.day_marks WHERE source_id = :s AND kind = 'delete'"
    got = await env.value(marks)
    assert isinstance(got, int)
    return got


async def naming(env: DiscordEnv) -> list[str]:
    """The titles of the stored days that name bob, by who each day names."""
    async with env.app.begin() as conn:
        await scope(conn, env.tenant)
        found = await conn.execute(
            text(
                "SELECT DISTINCT r.title FROM data.records r JOIN data.record_people p "
                "ON p.record_id = r.id WHERE p.person_key = :k ORDER BY 1"
            ),
            {"k": KEY},
        )
        return list(found.scalars())


async def vectors(conn: AsyncConnection, revision_back: int = 0) -> int:
    """A vector for each chunk of the workspace, of its day's revision less `revision_back`,
    as the embedding loop stores one; how many."""
    vec = (
        await conn.execute(
            text(
                "SELECT format('%I.%I', n.nspname, t.typname) FROM pg_attribute a "
                "JOIN pg_type t ON t.oid = a.atttypid "
                "JOIN pg_namespace n ON n.oid = t.typnamespace "
                "WHERE a.attrelid = 'data.chunk_embeddings'::regclass AND a.attname = 'vec' "
                "AND NOT a.attisdropped"
            )
        )
    ).scalar()
    column, value = (", vec", f", CAST('[1,0,0]' AS {vec})") if vec else ("", "")
    done = await conn.execute(
        text(
            "INSERT INTO data.chunk_embeddings (chunk_id, spec, tenant_id, record_id, source_id, "
            f"revision{column}) SELECT c.id, 'e1', c.tenant_id, c.record_id, r.source_id, "
            f"r.revision - :b{value} FROM data.chunks c JOIN data.records r ON r.id = c.record_id"
        ),
        {"b": revision_back},
    )
    return done.rowcount


#: Every column of every table of the store, as text, where it holds a word or a key.
_TABLE_COLUMNS = """SELECT c.relname, a.attname FROM pg_attribute a
  JOIN pg_class c ON c.oid = a.attrelid
 WHERE c.relnamespace = 'data'::regnamespace AND c.relkind IN ('r', 'p')
   AND a.attnum > 0 AND NOT a.attisdropped ORDER BY 1, 2"""


async def traces(data_db: DataDb, *needles: str) -> dict[str, int]:
    """Each column of the store, by `table.column`, with how many rows hold a needle in any
    case, counted by the server's superuser, whom no row rule hides anything from."""
    found: dict[str, int] = {}
    async with superuser(data_db.template.server, data_db.name) as su:
        for table, column in (await su.execute(text(_TABLE_COLUMNS))).tuples():
            where = " OR ".join(
                f'CAST("{column}" AS text) ILIKE :n{i}' for i in range(len(needles))
            )
            args = {f"n{i}": f"%{n}%" for i, n in enumerate(needles)}
            count = f'SELECT count(*) FROM data."{table}" WHERE {where}'
            if n := (await su.execute(text(count), args)).scalar_one():
                found[f"{table}.{column}"] = n
    return found


async def test_a_scrubbed_person_is_gone_from_the_store_and_the_copy_never_brings_them_back(
    env: DiscordEnv, data_db: DataDb
) -> None:
    """After a scrub commits, nothing in the store holds bob's name or key but his tombstone:
    not a day's words, its chunks, their stored search words or vectors, or who a day names;
    the days that named him are hidden. Discord refusing the room keeps them hidden. Read
    again, each shows "name removed" where bob wrote or was mentioned, and alice's plain-text
    "bob" stays, as the printed lines say. A later read of the same days, and a new message
    of bob's, store no name; a second scrub finds nothing."""
    await env.until_done()
    assert await env.stored() == env.server.expected()
    named = await naming(env)
    assert named and await hidden(env) == 0
    async with env.app.begin() as conn:
        await scope(conn, env.tenant)
        assert await vectors(conn) > 0

    lines = await scrub(env.app, env.tenant, GUILD, BOB)
    n = len(named)
    assert lines == words.scrubbed(BOB, n, n)
    assert MESSAGES_STAY in lines[0], "a scrub takes out the name, not what the person wrote"
    assert words.SCRUB_NOT_COVERED in lines and "plain text" in words.SCRUB_NOT_COVERED
    assert await traces(data_db, "bob", KEY) == {"tombstones.person_key": 1}
    assert await hidden(env) == n

    refused = {f"messages:{m[0]}" for m in await env.marks()}  # #team and its thread
    env.server.answers.update(dict.fromkeys(refused, GENERIC_403))
    await env.until_done()
    assert {(m[1], m[2]) for m in await env.marks()} == {("delete", True)}
    assert await hidden(env) == n

    for answer in refused:
        del env.server.answers[answer]
    env.clock.advance(timedelta(days=1, minutes=1))
    await env.until_done()
    expected = env.server.expected(scrubbed=["bob"])
    assert await env.stored() == expected and await env.marks() == []
    assert any(NEUTRAL in day for day in expected.values()) and await hidden(env) == 0
    plain = await traces(data_db, "bob")
    assert set(plain) <= {"tombstones.person_key", "records.body", "chunks.text", "chunks.tsv"}
    assert plain["records.body"] == 1, "only the day with alice's plain-text name"

    day = first_day(env)
    env.server.add_message(ROOM, datetime.combine(day, time(13), UTC), "one more", "bob")
    await env.mark(ROOM, "edit", day)
    await env.until_done()
    assert await env.stored() == env.server.expected(scrubbed=["bob"])
    assert await naming(env) == []
    assert await scrub(env.app, env.tenant, GUILD, BOB) == words.scrubbed(BOB, 0, 0)


@pytest.mark.parametrize("discord_has_it", [True, False])
async def test_a_day_held_for_review_keeps_no_scrubbed_name(
    env: DiscordEnv, discord_has_it: bool
) -> None:
    """Bob's day is held for review (Discord answered it empty) and bob is scrubbed while it is
    held: the scrub clears the held day's words too. Found again, it is written through the
    copy's one day writer, under the gate, with "name removed", and its hold ends; still gone,
    it stays held and kept with no words, as this release keeps held days."""
    await env.until_done()
    source = env.lease_source()
    day = first_day(env)
    held = day_id(source, discord_room(GUILD, ROOM), day)
    async with env.app.begin() as conn:
        await scope(conn, env.tenant)
        await conn.execute(LOCK_WORK, {"s": source})
        assert await stage(conn, env.tenant, source, [(held, "empty_day")]) == 1
    async with env.app.begin() as conn:
        assert held not in {d.id for d in await shown_records(conn, env.tenant, source)}
    if not discord_has_it:
        for m in [m for m in env.server.messages[ROOM] if day_of_id(m.id) == day]:
            env.server.delete_message(ROOM, m.id)
    _ = await scrub(env.app, env.tenant, GUILD, BOB)
    await env.until_done()
    assert await naming(env) == []
    candidates = "SELECT count(*) FROM data.review_candidates WHERE source_id = :s"
    if discord_has_it:
        assert await env.stored() == env.server.expected(scrubbed=["bob"])
        assert await env.value(candidates) == 0
        return
    body = "SELECT CAST(body AS text) FROM data.records WHERE id = :i"
    assert await env.value(candidates) == 1 and await env.value(body, i=held) == "[]"


async def lock_awaited(env: DiscordEnv) -> None:
    """Once a session of this database waits for a lock; at most 2 s."""
    waiting = text(
        "SELECT count(*) FROM pg_stat_activity "
        "WHERE datname = current_database() AND wait_event_type = 'Lock'"
    )
    async with env.app.connect() as watch:
        for _ in range(200):
            if (await watch.execute(waiting)).scalar():
                return
            await watch.rollback()
            await asyncio.sleep(0.01)
    raise AssertionError("nothing waited for the held lock")


async def scrub_commits_first(env: DiscordEnv, release_copy: Callable[[], None]) -> None:
    await scrub_person(env.app, env.tenant, KEY)
    release_copy()


async def copy_waits_on_the_gate(env: DiscordEnv, release_copy: Callable[[], None]) -> None:
    """The scrub holds the work rows and the gate, nothing written, while the write arrives."""
    reached, go = asyncio.Event(), asyncio.Event()

    async def hook(point: str) -> None:
        if point == "scrub:gate":
            reached.set()
            await go.wait()

    task = asyncio.create_task(scrub_person(env.app, env.tenant, KEY, hook=hook))
    await reached.wait()
    try:
        release_copy()
        await lock_awaited(env)
    finally:  # a failing check must not leave the scrub holding the gate
        go.set()
        await task


@pytest.mark.parametrize(
    "order",
    [
        pytest.param(scrub_commits_first, id="scrub_commits_between_read_and_write"),
        pytest.param(copy_waits_on_the_gate, id="write_waits_for_the_held_scrub"),
    ],
)
async def test_a_day_read_before_a_scrub_is_written_after_it_without_the_name(
    env: DiscordEnv, order: Callable[[DiscordEnv, Callable[[], None]], Awaitable[None]]
) -> None:
    """The copy has read bob's first day from Discord and is about to write it when the scrub
    runs: the scrub commits in between, or holds the gate as the write arrives. The day
    renders in the write's own transaction under the gate, so it is stored with "name
    removed", though no stored day named bob for the scrub to hide."""
    day = first_day(env)
    hold = At("commit", when=lambda i: i["day"] == day)
    run = asyncio.create_task(env.once(env.worker("A", pause=hold)))
    await hold.reached.wait()
    try:
        await order(env, hold.go.set)
    finally:
        hold.go.set()
        await run
    await env.until_done()
    assert await env.stored() == env.server.expected(scrubbed=["bob"])


async def test_a_scrub_refuses_while_a_day_was_stored_before_who_it_names_was_kept(
    env: DiscordEnv,
) -> None:
    """A day stored by the previous release has words but no who-appears rows for its
    revision: the scrub writes nothing (no tombstone, gate move or mark) and says exactly what
    to run. Retired and resumed, the copy rewrites that day, unchanged words and all, and the
    scrub then finds it."""
    await env.until_done()
    await env.sql("UPDATE data.records SET people_rev = NULL WHERE source_id = :s")
    stored = len(await env.stored())
    assert await scrub(env.app, env.tenant, GUILD, BOB) == [
        f"Nothing was scrubbed: {stored} days were copied before the copy kept who each day "
        "names, so the person cannot be found in them.",
        f"Server {GUILD} has {stored} days to copy again. Run daimon sources retire --guild "
        f"{GUILD}, then daimon sources resume --guild {GUILD}, and let the copy finish.",
        f"Then run the scrub again: daimon sources scrub --guild {GUILD} --user {BOB}",
    ]
    gate = "SELECT count(*) FROM data.scrub_state WHERE generation > 0"
    assert await env.value("SELECT count(*) FROM data.tombstones") == 0
    assert await env.value(gate) == 0 and await hidden(env) == 0

    await lifecycle.retire(env.app, env.tenant, GUILD)
    await lifecycle.resume(env.app, env.tenant, GUILD, say=ignore)
    await env.until_done()
    named = await naming(env)
    assert named
    n = len(named)
    assert await scrub(env.app, env.tenant, GUILD, BOB) == words.scrubbed(BOB, n, n)


async def test_a_scrub_hides_with_demo_chat_off_where_the_chat_processs_marks_write_none(
    env: DiscordEnv,
) -> None:
    """A deliberate difference between the two mark writers: with Demo chat off the chat
    process owes nothing (`write_marks` writes no mark), but a scrub still hides and clears
    what is stored, since a hidden day is all it asks of the copy until Demo chat is on."""
    await env.until_done()
    named = await naming(env)
    await env.feature("off")
    assert await env.mark(ROOM, "edit", first_day(env)) == 0
    await scrub(env.app, env.tenant, GUILD, BOB)
    assert await hidden(env) == len(named) and await naming(env) == []


async def test_a_purge_in_flight_keeps_no_scrub_mark_once_it_ends(env: DiscordEnv) -> None:
    """A scrub that meets a source being purged hides and clears its days like any other's;
    the purge's last step then deletes every mark of the source with its work row."""
    await env.until_done()
    await lifecycle.retire(env.app, env.tenant, GUILD)

    async def stop(point: str) -> None:
        if point == "purge:begun":
            raise Killed(point)

    number = await env.value("SELECT lifecycle_gen FROM data.sources WHERE id = :s")
    assert isinstance(number, int)
    with pytest.raises(Killed):
        await lifecycle.purge(env.app, env.tenant, GUILD, say=ignore, confirm=number, hook=stop)
    await scrub(env.app, env.tenant, GUILD, BOB)
    assert await hidden(env) > 0
    await lifecycle.purge(env.app, env.tenant, GUILD, say=ignore)
    assert await hidden(env) == 0
    assert await env.value("SELECT publication FROM data.sources WHERE id = :s") == "purged"


async def test_a_scrub_refuses_while_a_stopped_purge_holds_days_stored_before_the_upgrade(
    env: DiscordEnv,
) -> None:
    """A purge stopped part way before the upgrade leaves days whose words are still stored
    and whose names cannot be looked up: the scrub writes nothing and says to finish the
    purge. Once it has, the scrub runs."""
    await env.until_done()
    await env.sql("UPDATE data.records SET people_rev = NULL WHERE source_id = :s")
    stored = len(await env.stored())
    await lifecycle.retire(env.app, env.tenant, GUILD)

    async def stop(point: str) -> None:
        if point == "purge:begun":
            raise Killed(point)

    number = await env.value("SELECT lifecycle_gen FROM data.sources WHERE id = :s")
    assert isinstance(number, int)
    with pytest.raises(Killed):
        await lifecycle.purge(env.app, env.tenant, GUILD, say=ignore, confirm=number, hook=stop)
    assert await scrub(env.app, env.tenant, GUILD, BOB) == [
        f"Nothing was scrubbed: {stored} days were copied before the copy kept who each day "
        "names, so the person cannot be found in them.",
        f"Server {GUILD} has {stored} days of a purge that stopped part way. Finish the purge: "
        f"daimon sources purge --guild {GUILD}",
        f"Then run the scrub again: daimon sources scrub --guild {GUILD} --user {BOB}",
    ]
    assert await env.value("SELECT count(*) FROM data.tombstones") == 0
    await lifecycle.purge(env.app, env.tenant, GUILD, say=ignore)
    assert await scrub(env.app, env.tenant, GUILD, BOB) == words.scrubbed(BOB, 0, 0)


async def started_with_a_named_day(env: DiscordEnv, publication: str) -> SourceId:
    """A second source of the server, as `start` writes it, with one stored day naming bob."""
    source = SourceId(uuid.uuid4())
    day = first_day(env)
    room = discord_room(GUILD, ROOM)
    async with env.app.begin() as conn:
        await scope(conn, env.tenant)
        args = {"i": source, "t": env.tenant, "g": GUILD, "p": publication}
        await conn.execute(
            text(
                "INSERT INTO data.sources (id, tenant_id, kind, connection, publication) "
                "VALUES (:i, :t, 'discord', :g, :p)"
            ),
            args,
        )
        await conn.execute(
            text("INSERT INTO data.source_work (source_id, tenant_id) VALUES (:i, :t)"), args
        )
        payload = {"room": room, "day": day.isoformat(), "messages": 1, "channel": ROOM}
        record = RecordIn(
            id=RecordId(uuid.uuid4()),
            tenant_id=env.tenant,
            source_id=source,
            kind=CHAT_WINDOW,
            expr=AccessExpr.of([room_holder(room)]),
            title=f"team {day.isoformat()}",
            payload=payload,
            chunks=("12:00 bob: the rollout is at noon",),
            occurred_at=datetime.combine(day, time.min, UTC),
            people=(PersonRef(KEY, "author"),),
        )
        await write_record(conn, record)
    return source


async def test_a_source_purged_between_the_scrubs_lock_and_its_gate_keeps_no_mark(
    env: DiscordEnv,
) -> None:
    """A source started after the scrub took the work rows, with a day naming bob, is being
    purged. The scrub lists the work rows again under the gate, finds it and starts over, so
    it holds that source's work row too: the purge's last step waits for the scrub's marks
    to commit, then deletes them with the source's other rows."""
    await env.until_done()
    points: list[str] = []
    added: list[SourceId] = []
    marked, go = asyncio.Event(), asyncio.Event()

    async def hook(point: str) -> None:
        points.append(point)
        if point == "scrub:held" and not added:
            added.append(await started_with_a_named_day(env, "purging"))
        if point == "scrub:marked" and points.count(point) == 1:
            marked.set()
            await go.wait()

    async def last_step() -> None:  # a purge's last step (`lifecycle`), on the new source
        async with env.app.begin() as conn:
            await scope(conn, env.tenant)
            await conn.execute(LOCK_WORK, {"s": added[0]})
            for table in ("day_marks", "source_work"):
                sql = f"DELETE FROM data.{table} WHERE source_id = :s"
                await conn.execute(text(sql), {"s": added[0]})
            await conn.execute(
                text("UPDATE data.sources SET publication = 'purged' WHERE id = :s"),
                {"s": added[0]},
            )

    task = asyncio.create_task(scrub_person(env.app, env.tenant, KEY, hook=hook))
    reached = asyncio.create_task(marked.wait())
    await asyncio.wait({task, reached}, return_when=asyncio.FIRST_COMPLETED)
    assert marked.is_set(), f"the scrub ended without marking: {points}"
    purge = asyncio.create_task(last_step())
    try:
        await lock_awaited(env)
    finally:
        go.set()
        await task
        await purge
    assert "scrub:restart" in points
    left = "SELECT count(*) FROM data.day_marks WHERE source_id = :n"
    assert await env.value(left, n=added[0]) == 0


async def test_a_scrub_that_keeps_meeting_new_sources_gives_up_without_writing(
    env: DiscordEnv,
) -> None:
    """Each time the scrub takes the work rows, another source is started: after its last
    try it writes nothing and says so (`ScrubBusy`)."""
    await env.until_done()

    async def hook(point: str) -> None:
        if point == "scrub:held":
            await started_with_a_named_day(env, "started")

    with pytest.raises(ScrubBusy):
        await scrub_person(env.app, env.tenant, KEY, max_restarts=1, hook=hook)
    assert await env.value("SELECT count(*) FROM data.tombstones") == 0


@pytest.mark.parametrize(
    ("statement", "refusal"),
    [
        ("DELETE FROM data.tombstones", "a tombstone never changes"),
        ("UPDATE data.tombstones SET generation = generation + 1", "a tombstone never changes"),
        ("UPDATE data.tombstones SET person_key = 'another'", "a tombstone never changes"),
        ("DELETE FROM data.scrub_state", "keeps its row while its workspace does"),
        ("UPDATE data.scrub_state SET generation = 0", "generation only goes up"),
    ],
)
async def test_a_tombstone_and_the_gate_refuse_every_change_but_their_workspaces_deletion(
    world: World, data_db: DataDb, statement: str, refusal: str
) -> None:
    """Even the server's superuser cannot delete or change a tombstone, delete the gate or
    move its generation down; a raise is allowed. The workspace's deletion takes both
    (`test_a_workspace_deleted_takes_its_store_rows_with_it`)."""
    async with world.engine.begin() as conn:
        await take_exclusive(conn, world.tenant_id)
        assert await entomb(conn, world.tenant_id, "a-person")
        assert not await entomb(conn, world.tenant_id, "a-person"), "kept once"
    async with superuser(data_db.template.server, data_db.name) as su:
        await su.execute(text("UPDATE data.scrub_state SET generation = generation + 1"))
        with pytest.raises(DBAPIError, match=refusal):
            await su.execute(text(statement))


async def test_a_vector_of_a_days_earlier_revision_is_refused(world: World) -> None:
    """A vector names the revision of the day it was worked out from: one of the day's
    current revision is stored, one of an earlier revision is refused at commit."""
    await world.write(AccessExpr.of(["public"]), chunks=("one", "two"))
    with pytest.raises(IntegrityError, match="chunk_embeddings_revision_fk"):
        async with world.engine.begin() as conn:
            await scope(conn, world.tenant_id)
            await vectors(conn, revision_back=1)
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        assert await vectors(conn) == 2


#: The records made outside the Discord copy, which names nobody a scrub must find: each with
#: why it carries no who-appears rows and is not rendered under the gate.
_NOT_RENDERED_UNDER_THE_GATE = {
    "daimon/data/engine/flush.py": "the generic chat connector's flush; only tests run it",
}


def test_every_record_the_product_makes_is_rendered_under_the_gate() -> None:
    """Every `RecordIn(` in the data package passes who the day names and the scrub
    generation it was rendered under, or is listed above with its reason."""
    root = Path(daimon.data.__file__).parent
    made: dict[str, set[str]] = {}
    for path in root.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "RecordIn":
                where = str(path.relative_to(root.parent.parent))
                made.setdefault(where, set()).update(k.arg or "" for k in node.keywords)
    assert set(made) == {"daimon/data/connectors/discord/days.py", *_NOT_RENDERED_UNDER_THE_GATE}
    assert {"people", "rendered_under"} <= made["daimon/data/connectors/discord/days.py"]


#: The files whose statements lock chunk rows of many days holding no day row: each takes
#: them in id order, so a scrub's batch and word handling's never wait on each other in a
#: circle.
_CHUNK_LOCKERS = {"daimon/data/store/people.py", "daimon/data/sources/word_handling.py"}
#: The others, and why they need no order of their own.
_CHUNKS_UNDER_A_DAY = {
    "daimon/data/store/write.py": "one day's chunks, under its day row and its source's work row",
    "daimon/data/store/embeddings.py": "one chunk a statement, the chunks sorted by id first",
}
_WRITES_CHUNKS = ("UPDATE data.chunks", "DELETE FROM data.chunks")


def test_every_statement_that_locks_chunk_rows_of_many_days_takes_them_in_id_order() -> None:
    """Every statement of the data package that updates or deletes chunk rows is in a file
    listed above; in a locker's, it takes them in id order."""
    root = Path(daimon.data.__file__).parent
    found: dict[str, list[str]] = {}
    for path in root.rglob("*.py"):
        source = path.read_text()
        for node in ast.walk(ast.parse(source)):
            if isinstance(node, ast.Constant | ast.JoinedStr):
                sql = ast.get_source_segment(source, node) or ""
                if any(w in sql for w in _WRITES_CHUNKS):
                    found.setdefault(str(path.relative_to(root.parent.parent)), []).append(sql)
    assert set(found) == _CHUNK_LOCKERS | set(_CHUNKS_UNDER_A_DAY)
    for where in _CHUNK_LOCKERS:
        assert all("ORDER BY id" in sql and "FOR " in sql for sql in found[where]), where
