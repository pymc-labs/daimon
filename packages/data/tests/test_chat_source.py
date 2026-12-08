"""One public chat source, end to end: made-up messages in the test world's rooms -> connector
-> engine -> store -> a reader whose context comes from the directory reads them back.

A change of who may read a stored day moves the content epoch, on the Postgres this runs on;
a re-read of the same words, or of new words, does not."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, time, timedelta

import pytest
from daimon.core.audience import AccessExpr, room_holder, scope
from daimon.core.errors import DaimonError
from daimon.core.ids import RecordId, RoomKey
from daimon.data.connectors.chat import ChatWindows, History, SourceRoom, window_expr
from daimon.data.contract import Checkpoint, Cursor, CursorMismatch, Item, RunCtx, WindowOut
from daimon.data.engine.run import SourceBusy, run_source
from daimon.data.store import CHAT_WINDOW, RecordIn, RecordKind, content_epoch, write_record
from daimon.testing.data_world import DataDb, World
from daimon.testing.migrations import load_migration
from daimon.testing.sources.chat_world import NOBODY, NOW, at, person, publish, read_as, run
from daimon.testing.sources.made_up_chat import MadeUpChat
from daimon.testing.world import WORLD
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import AsyncAdaptedQueuePool

ALICE, BOB, ERIN = person("alice"), person("bob"), person("erin")
LATER = NOW + timedelta(minutes=15)
DIRECTORY_TABLES: tuple[str, ...] = load_migration("data_source_and_directory").DIRECTORY_TABLES


def _titles(rows: list[tuple[str, str]]) -> list[str]:
    return [title for title, _ in rows]


async def _epoch(world: World) -> int:
    async with world.engine.begin() as conn:
        return await content_epoch(conn, world.tenant_id)


async def test_messages_go_in_as_day_windows_and_the_right_reader_reads_them(world: World) -> None:
    chat = MadeUpChat()
    chat.say(WORLD.general, at(5), "alice", "morning")
    chat.say(WORLD.general, at(5, 11), "bob", "hi alice")
    chat.say(WORLD.general, at(6), "alice", "next day")
    chat.say(WORLD.general, at(6, 12), "bob", "joined", system=True)
    chat.room(WORLD.finance).public = False
    chat.say(WORLD.finance, at(5), "bob", "private")
    await publish(world, chat)
    counts = await run(world, chat)
    assert counts.written == 2, "one window per room-day; the room not public is never read"
    assert WORLD.finance not in chat.asked
    assert await read_as(world, ALICE) == [
        ("general 2026-12-05", "10:00 alice: morning\n11:00 bob: hi alice\n"),
        ("general 2026-12-06", "10:00 alice: next day\n"),
    ]
    assert await read_as(world, ERIN) == [], "general does not list erin"
    assert await read_as(world, NOBODY) == []


async def test_a_room_that_lists_its_readers_is_read_by_them_alone(world: World) -> None:
    chat = MadeUpChat()
    chat.say(WORLD.build, at(5), "alice", "plan")
    chat.say(WORLD.lobby, at(5), "ted", "welcome")
    await publish(world, chat)
    await run(world, chat)
    assert [t for t, _ in await read_as(world, ALICE)] == ["build 2026-12-05", "lobby 2026-12-05"]
    assert [t for t, _ in await read_as(world, BOB)] == ["lobby 2026-12-05"], (
        "a full member reads the room open to the workspace, not one that lists others"
    )
    assert await read_as(world, ERIN) == [], "erin is no full member of the workspace"


async def test_a_second_run_with_nothing_new_writes_nothing_and_does_not_move_the_epoch(
    world: World,
) -> None:
    chat = MadeUpChat()
    chat.say(WORLD.general, at(5), "alice", "one")
    await publish(world, chat)
    await run(world, chat)
    before = await _epoch(world)
    again = await run(world, chat, LATER)
    assert (again.written, again.replaced, again.unchanged) == (0, 0, 1)
    assert await _epoch(world) == before


async def test_a_new_message_replaces_its_day_whole(world: World) -> None:
    chat = MadeUpChat()
    chat.say(WORLD.general, at(7), "alice", "one")
    await publish(world, chat)
    await run(world, chat)
    before = await _epoch(world)
    chat.say(WORLD.general, at(7, 15), "bob", "two")
    counts = await run(world, chat, LATER)
    assert (counts.written, counts.replaced) == (0, 1)
    assert await read_as(world, ALICE) == [
        ("general 2026-12-07", "10:00 alice: one\n15:00 bob: two\n")
    ]
    assert await _epoch(world) == before, "new words are no change of who may read"


async def test_a_day_read_to_the_end_and_found_empty_loses_its_window(world: World) -> None:
    chat = MadeUpChat()
    oops = chat.say(WORLD.general, at(5), "alice", "oops")
    chat.say(WORLD.general, at(6), "alice", "kept")
    await publish(world, chat)
    await run(world, chat)
    before = await _epoch(world)
    chat.delete(WORLD.general, oops)
    counts = await run(world, chat, LATER)
    assert counts.deleted == 1
    assert [t for t, _ in await read_as(world, ALICE)] == ["general 2026-12-06"]
    assert await _epoch(world) > before, "a deleted day moves the content epoch"


@pytest.mark.parametrize("failure", ["refused", "empty_page", "unlisted"])
async def test_a_failed_read_deletes_nothing(world: World, failure: str) -> None:
    chat = MadeUpChat()
    chat.say(WORLD.general, at(5), "alice", "keep me")
    await publish(world, chat)
    await run(world, chat)
    match failure:
        case "refused":
            chat.room(WORLD.general).refused = True
        case "empty_page":
            chat.empty_page = True
        case _:
            chat.room(WORLD.general).listed = False
    counts = await run(world, chat, LATER)
    assert counts.deleted == 0
    assert [t for t, _ in await read_as(world, ALICE)] == ["general 2026-12-05"]


async def test_only_the_source_saying_a_room_is_gone_deletes_its_windows(world: World) -> None:
    """Every stored window of the room goes; a record of the source that is not one of its
    windows (no day in its facts, or another id than the window it names) stays."""
    chat = MadeUpChat()
    chat.say(WORLD.general, at(5), "alice", "bye")
    await publish(world, chat)
    await run(world, chat)
    await world.write(window_expr(WORLD.general), title="no day")
    async with world.engine.begin() as conn:
        await write_record(
            conn,
            RecordIn(
                id=RecordId(uuid.uuid4()),
                tenant_id=world.tenant_id,
                source_id=world.source_id,
                kind=CHAT_WINDOW,
                expr=window_expr(WORLD.general),
                title="another id",
                payload={"room": WORLD.general, "day": "2026-12-05"},
                chunks=("kept",),
                occurred_at=at(5),
            ),
        )
    before = await _epoch(world)
    chat.room(WORLD.general).gone = True
    counts = await run(world, chat, LATER)
    assert counts.deleted == 1
    assert _titles(await read_as(world, ALICE)) == ["another id", "no day"]
    assert await _epoch(world) > before


async def test_a_stale_directory_answer_grants_nothing(world: World) -> None:
    chat = MadeUpChat()
    chat.say(WORLD.general, at(5), "alice", "x")
    await publish(world, chat)
    await run(world, chat)
    assert await read_as(world, ALICE) != []
    assert await read_as(world, ALICE, now=NOW + timedelta(hours=2)) == []


async def _set_cursor(world: World, raw: str, version: int) -> None:
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        await conn.execute(
            text("UPDATE data.sync_state SET cursor = CAST(:c AS jsonb), cursor_version = :v"),
            {"c": raw, "v": version},
        )


async def test_the_cursor_is_typed_and_versioned(world: World) -> None:
    """A stored cursor of another version or shape, or with a key that is no room or a day
    that is no date, stops the run before any room is read."""
    chat = MadeUpChat()
    chat.say(WORLD.general, at(5), "alice", "x")
    await publish(world, chat)
    await run(world, chat)
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        raw, version = (
            await conn.execute(
                text(
                    "SELECT cursor::text, cursor_version FROM data.sync_state WHERE source_id = :s"
                ),
                {"s": world.source_id},
            )
        ).one()
    assert version == 1 and Cursor.from_json(raw, version).last_day(WORLD.general) == at(5).date()
    good = f'{{"days": {{"{WORLD.general}": "2026-12-05"}}}}'
    bad = {
        "cursor_version": (good, 2),
        "cursor_shape": (f'{{"days": {{"{WORLD.general}": "2026-12-05"}}, "extra": 1}}', 1),
        "bad day": (f'{{"days": {{"{WORLD.general}": "2026-12-05", "{WORLD.build}": "x"}}}}', 1),
        "bad key": (f'{{"days": {{"{WORLD.general}": "2026-12-05", "general": "2026-12-05"}}}}', 1),
        "a number": (f'{{"days": {{"{WORLD.general}": 20261205}}}}', 1),
    }
    for why, (stored, stored_version) in bad.items():
        await _set_cursor(world, stored, stored_version)
        chat.asked.clear()
        with pytest.raises(CursorMismatch) as refused:
            await run(world, chat, LATER)
        assert refused.value.code == (
            "cursor_version" if why == "cursor_version" else "cursor_shape"
        )
        assert chat.asked == [], f"{why}: nothing is read"
    await _set_cursor(world, good, 1)
    assert (await run(world, chat, LATER)).unchanged == 1


class _Broken:
    """A connector that stops on an error whose text quotes what it read."""

    kind: RecordKind = CHAT_WINDOW

    async def run(self, ctx: RunCtx) -> AsyncIterator[Item]:
        raise CursorMismatch("cursor_shape", "words from the room: the offsite budget")
        yield  # pragma: no cover - makes this an async generator


async def test_a_run_is_recorded(world: World) -> None:
    """Each run has a row: what it did and, when it stopped on an error, the error's type and
    code, never its text."""
    chat = MadeUpChat()
    chat.say(WORLD.general, at(5), "alice", "x")
    await publish(world, chat)
    await run(world, chat)
    with pytest.raises(DaimonError):
        await run_source(world.engine, world.tenant_id, world.source_id, _Broken(), now=LATER)
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        rows = (
            await conn.execute(
                text(
                    "SELECT status, counts, error FROM data.runs WHERE source_id = :s "
                    "ORDER BY started_at"
                ),
                {"s": world.source_id},
            )
        ).all()
    assert [(r[0], r[1]["written"], r[2]) for r in rows] == [
        ("ok", 1, None),
        ("error", 0, "CursorMismatch (cursor_shape)"),
    ]


async def test_the_directory_is_walled_by_workspace(world: World, app: AsyncEngine) -> None:
    chat = MadeUpChat()
    await publish(world, chat)
    other = await world.other_workspace()
    for named in (other, None):  # another workspace, or none named
        async with app.begin() as conn:
            if named is not None:
                await scope(conn, named)
            for table in DIRECTORY_TABLES:
                counted = await conn.execute(text(f"SELECT count(*) FROM {table}"))
                assert counted.scalar() == 0, (table, named)
    with pytest.raises(Exception, match="row-level security"):
        async with app.begin() as conn:
            await scope(conn, other)
            await conn.execute(
                text(
                    "INSERT INTO dir_rooms (tenant_id, room_key, kind, read_at, valid_until) "
                    "VALUES (:t, 'discord:1:2', 'channel', now(), now())"
                ),
                {"t": world.tenant_id},
            )


@dataclass(frozen=True, slots=True)
class Items:
    """A connector that yields exactly the items it is given."""

    items: tuple[Item, ...] = ()
    kind: RecordKind = CHAT_WINDOW

    async def run(self, ctx: RunCtx) -> AsyncIterator[Item]:
        for item in self.items:
            yield item


def day_window(key: RoomKey, day: int, *lines: str) -> WindowOut:
    when = at(day).date()
    return WindowOut(
        f"{key}@{when.isoformat()}", key, when, f"general {when.isoformat()}",
        {"room": key, "day": when.isoformat(), "messages": len(lines)}, tuple(lines),
        window_expr(key), datetime.combine(when, time.min, UTC),
    )  # fmt: skip


async def test_a_day_whose_room_was_renamed_takes_the_new_title(world: World) -> None:
    """A day counts as unchanged only if its words, its readers and its facts are; a new room
    name with the same words is a change."""
    chat = MadeUpChat()
    chat.say(WORLD.general, at(7), "alice", "one")
    await publish(world, chat)
    await run(world, chat)
    before = await _epoch(world)
    chat.room(WORLD.general).name = "plaza"
    counts = await run(world, chat, LATER)
    assert (counts.unchanged, counts.replaced) == (0, 1)
    assert [t for t, _ in await read_as(world, ALICE)] == ["plaza 2026-12-07"]
    assert await _epoch(world) == before, "the readers are unchanged: no open read goes stale"


async def test_a_day_whose_readers_changed_is_written_again(world: World) -> None:
    """The same words under another access expression are a change, and move the content
    epoch."""
    first = day_window(WORLD.general, 7, "10:00 alice: one\n")
    wider = replace(
        first, expr=AccessExpr.of([room_holder(WORLD.general), room_holder(WORLD.lobby)])
    )
    await run_source(world.engine, world.tenant_id, world.source_id, Items((first,)), now=NOW)
    before = await _epoch(world)
    counts = await run_source(
        world.engine, world.tenant_id, world.source_id, Items((wider,)), now=NOW
    )
    assert (counts.unchanged, counts.replaced) == (0, 1)
    assert await _epoch(world) > before, "who may read the day changed"
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        stored = await conn.execute(
            text(
                "SELECT a.clauses FROM data.records r JOIN data.access_exprs a ON a.id = r.acl "
                "WHERE r.payload->>'room' = :k"
            ),
            {"k": first.room_key},
        )
        assert stored.scalar_one() == wider.expr.ordered()


@dataclass(frozen=True, slots=True)
class OnePage:
    """A source whose history answer stops after ``size`` messages, as a real one does at a
    page limit: it is complete only through its last message."""

    chat: MadeUpChat
    size: int

    async def rooms(self) -> Sequence[SourceRoom]:
        return await self.chat.rooms()

    async def history(self, room_key: RoomKey, after: datetime) -> History:
        full = await self.chat.history(room_key, after)
        page = tuple(full.messages[: self.size])
        return History(full.outcome, page, page[-1].at if page else None)


async def test_a_day_is_deleted_only_inside_the_range_the_source_confirmed_complete(
    world: World,
) -> None:
    """A read that stopped at a page limit deletes nothing past where it stopped, and writes
    no day it read only in part."""
    chat = MadeUpChat()
    for day in (5, 6, 7):
        chat.say(WORLD.general, at(day), "alice", f"day {day}")
        chat.say(WORLD.general, at(day, 12), "bob", f"more {day}")
    await publish(world, chat)
    await run(world, chat)
    chat.answered_at = LATER
    paged = ChatWindows(OnePage(chat, 1))
    counts = await run_source(world.engine, world.tenant_id, world.source_id, paged, now=LATER)
    assert (counts.deleted, counts.replaced) == (0, 0)
    assert await read_as(world, ALICE) == [
        (f"general 2026-12-0{d}", f"10:00 alice: day {d}\n12:00 bob: more {d}\n") for d in (5, 6, 7)
    ]


async def test_one_run_per_source_at_a_time(world: World) -> None:
    """A second run of a source while one runs is refused, not interleaved."""
    entered, release = asyncio.Event(), asyncio.Event()

    class Slow:
        kind: RecordKind = CHAT_WINDOW

        async def run(self, ctx: RunCtx) -> AsyncIterator[Item]:
            entered.set()
            await release.wait()
            for item in ():
                yield item

    async def second() -> None:
        await entered.wait()
        try:
            with pytest.raises(SourceBusy):
                await run_source(world.engine, world.tenant_id, world.source_id, Items(), now=NOW)
        finally:
            release.set()

    async with asyncio.TaskGroup() as group:
        group.create_task(
            run_source(world.engine, world.tenant_id, world.source_id, Slow(), now=NOW)
        )
        group.create_task(second())
    again = await run_source(world.engine, world.tenant_id, world.source_id, Items(), now=NOW)
    assert again.written == 0, "the source is free again once the run ends"


@dataclass(frozen=True, slots=True)
class MeetsTheOthers:
    """Yields its one window, then waits until every other run has written its own: all runs
    then hold their source's connection at once, as when sources run side by side."""

    window: WindowOut
    everyone: asyncio.Barrier
    kind: RecordKind = CHAT_WINDOW

    async def run(self, ctx: RunCtx) -> AsyncIterator[Item]:
        yield self.window
        await self.everyone.wait()


async def test_runs_side_by_side_on_a_full_pool_all_finish(world: World, data_db: DataDb) -> None:
    """As many runs as the pool has connections, each holding one: a run gives its source's
    connection back before it takes one to record how it ended, so none waits on another and
    every run is recorded as done. The pool waits 0.2 seconds for a connection at most."""
    sources = [world.source_id, await world.add_source(), await world.add_source()]
    pool = create_async_engine(
        data_db.template.url(data_db.template.app_role, data_db.name),
        poolclass=AsyncAdaptedQueuePool,
        pool_size=len(sources),
        max_overflow=0,
        pool_timeout=0.2,
    )
    everyone = asyncio.Barrier(len(sources))
    window = day_window(WORLD.general, 7, "10:00 alice: side by side\n")
    try:
        ended = await asyncio.gather(
            *(
                run_source(pool, world.tenant_id, source, MeetsTheOthers(window, everyone), now=NOW)
                for source in sources
            ),
            return_exceptions=True,
        )
    finally:
        await pool.dispose()
    assert [e if isinstance(e, BaseException) else e.written for e in ended] == [1, 1, 1]
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        runs = await conn.execute(text("SELECT status FROM data.runs"))
        assert runs.scalars().all() == ["ok"] * len(sources)


async def test_the_same_item_twice_in_a_run_is_written_once(world: World) -> None:
    """The engine copes with a connector that yields an item twice."""
    window = day_window(WORLD.general, 7, "10:00 alice: one\n")
    counts = await run_source(
        world.engine, world.tenant_id, world.source_id, Items((window, window)), now=NOW
    )
    assert (counts.written, counts.unchanged) == (1, 1)


async def _stored_days(world: World) -> list[tuple[str, str, str]]:
    """Each stored window's room, day and text, and the saved cursor's days as a last row."""
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        rows = await conn.execute(
            text(
                "SELECT payload->>'room', payload->>'day', body::text FROM data.records "
                "WHERE source_id = :s ORDER BY 1, 2"
            ),
            {"s": world.source_id},
        )
        saved = await conn.execute(
            text("SELECT cursor::text FROM data.sync_state WHERE source_id = :s"),
            {"s": world.source_id},
        )
        cursor = saved.scalar()
    return [(r[0], r[1], r[2]) for r in rows.all()] + [("cursor", "", cursor or "")]


async def _end_the_session_holding_the_source(world: World) -> None:
    """End the database session that holds the source's lock, as a lost connection would,
    and wait (at most 5 seconds) for it to be gone."""
    async with world.engine.connect() as conn:
        holder = await conn.execute(
            text(
                "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND granted "
                "AND database = (SELECT oid FROM pg_database WHERE datname = current_database()) "
                "AND pid <> pg_backend_pid()"
            )
        )
        pids = holder.scalars().all()
        assert len(pids) == 1, pids
        ended = await conn.execute(text("SELECT pg_terminate_backend(:p, 5000)"), {"p": pids[0]})
        assert ended.scalar() is True


async def test_a_run_that_lost_its_source_writes_nothing_more(world: World) -> None:
    """A run whose session ends while it waits on the source loses the source's lock with
    it. A second run then takes the source; the first raises on its next write and writes
    neither its day nor its cursor over the second's."""
    waiting, answer = asyncio.Event(), asyncio.Event()
    fresh = day_window(WORLD.general, 6, "10:00 alice: fresh\n")

    class SlowSource:
        kind: RecordKind = CHAT_WINDOW

        async def run(self, ctx: RunCtx) -> AsyncIterator[Item]:
            yield day_window(WORLD.general, 5, "10:00 alice: first\n")
            yield day_window(WORLD.general, 6, "10:00 alice: first\n")
            waiting.set()
            await answer.wait()  # the source answers after the session is gone
            yield day_window(WORLD.general, 6, "10:00 alice: stale\n")
            yield Checkpoint(ctx.cursor.with_day(WORLD.general, at(7).date()))

    first = asyncio.create_task(
        run_source(world.engine, world.tenant_id, world.source_id, SlowSource(), now=NOW)
    )
    await waiting.wait()
    await _end_the_session_holding_the_source(world)
    second = Items((fresh, Checkpoint(Cursor(days={WORLD.general: at(6).date()}))))
    taken = await run_source(world.engine, world.tenant_id, world.source_id, second, now=LATER)
    assert taken.replaced == 1, "the second run took the source"
    answer.set()
    with pytest.raises(DBAPIError) as lost:
        await first
    assert lost.value.connection_invalidated, "it raised on its lost session, not elsewhere"
    assert await _stored_days(world) == [
        (WORLD.general, "2026-12-05", '["10:00 alice: first\\n"]'),
        (WORLD.general, "2026-12-06", '["10:00 alice: fresh\\n"]'),
        ("cursor", "", f'{{"days": {{"{WORLD.general}": "2026-12-06"}}}}'),
    ]
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        ended = await conn.execute(text("SELECT status FROM data.runs ORDER BY started_at"))
        assert ended.scalars().all() == ["error", "ok"], "the first run is recorded as failed"


@dataclass(frozen=True, slots=True)
class StopsAtItsFirstCursor:
    """The chat connector, stopped as a crash would stop it: after the day windows of its
    first room are written and before that room's cursor is saved."""

    inner: ChatWindows
    kind: RecordKind = CHAT_WINDOW

    async def run(self, ctx: RunCtx) -> AsyncIterator[Item]:
        async for item in self.inner.run(ctx):
            if isinstance(item, Checkpoint):
                raise RuntimeError("the process stopped")
            yield item


async def test_a_run_stopped_between_its_days_and_its_cursor_is_made_whole_by_the_next(
    world: World,
) -> None:
    """Days written before a crash and a cursor never saved: the next run reads the room
    again from its start, finds each day already there, writes none twice, loses none, and
    saves the cursor."""
    chat = MadeUpChat()
    for day in (5, 6, 7):
        chat.say(WORLD.general, at(day), "alice", f"day {day}")
    chat.say(WORLD.build, at(6), "carol", "build day")
    chat.answered_at = NOW
    crash = StopsAtItsFirstCursor(ChatWindows(chat))
    with pytest.raises(RuntimeError, match="the process stopped"):
        await run_source(world.engine, world.tenant_id, world.source_id, crash, now=NOW)
    general = [(WORLD.general, f"2026-12-0{d}", f'["10:00 alice: day {d}\\n"]') for d in (5, 6, 7)]
    assert await _stored_days(world) == [*general, ("cursor", "", "")], (
        "the first room's days are written, its cursor is not, the next room is not read"
    )
    again = await run(world, chat, LATER)
    assert (again.written, again.unchanged, again.replaced) == (1, 3, 0)
    assert await _stored_days(world) == [
        *general,
        (WORLD.build, "2026-12-06", '["10:00 carol: build day\\n"]'),
        (
            "cursor",
            "",
            json.dumps({"days": {WORLD.general: "2026-12-07", WORLD.build: "2026-12-06"}}),
        ),
    ]
