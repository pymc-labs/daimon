"""A copied room is readable when its own copy has reached its end (`data.open_rooms`), under
one rule every reader of the store passes through (`formal/data_copy/ReadReady.tla`).

Each test reads as a person does: through the reader role, `data.records_v` and
`data.chunks_v`, with the holder keys of the rooms they read, in one transaction under one
context bound to main's facts (`read_for`, or `open_bound` from holder keys). The copy is the
real worker over the in-memory provider.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
import uuid
from collections.abc import AsyncIterator, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from typing import cast

import pytest
import pytest_asyncio
from daimon.core.audience import AccessExpr, AudienceContext, room_holder, scope
from daimon.core.directory import (
    NO_DAY,
    AskedFrom,
    DirectoryRoomReaders,
    PersonFacts,
    PlatformOrigin,
    Reader,
    ReaderVia,
    RoomKind,
    build_audience,
    publish_people,
    publish_room,
)
from daimon.core.ids import RecordId, RoomKey, discord_room, person_identity
from daimon.data import read_tool
from daimon.data.copy import (
    NEW_EVERY,
    CannotReadReason,
    HeldReason,
    Lease,
    NotStarted,
    PausePoint,
    PendingThread,
    day_id,
)
from daimon.data.read_tool import COPYING, HIDDEN, UNAVAILABLE, UNREADABLE, notice_lines
from daimon.data.sources import lifecycle
from daimon.data.sources.status import HeldRoom, held_rooms, source_reports
from daimon.data.store import (
    CHAT_WINDOW,
    CHUNKS_VIEW,
    MAIN_VIEWS,
    RECORDS_VIEW,
    Coverage,
    MainMoved,
    RecordIn,
    StoreRefused,
    coverage,
    current_epochs,
    open_generic,
    rank_text,
    read_for,
    reader_role,
    replace_record,
    stored_records,
    use_role_prefix,
    visible_to,
    write_record,
)
from daimon.testing.copy_env import CopyEnv, Hold, Killed, make_copy_env
from daimon.testing.copy_world import GUILD, Room
from daimon.testing.data_template import (
    DataTemplate,
    build_template,
    clone_database,
    drop_database,
    drop_template,
    migrate,
    superuser,
)
from daimon.testing.data_world import FRESH_UNTIL, DataDb, main_publishes, open_bound
from daimon.testing.migrations import load_migration
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

TODAY = date.today()
D1, D2, D3 = (TODAY - timedelta(days=n) for n in (5, 4, 3))
BEFORE = str(load_migration("room_readiness").down_revision)
PLACED = load_migration("day_placement")
#: A parent's first archived listing is running (`data.still_copying`).
FIRST_LISTING: str = load_migration("first_copy_notice").FIRST_LISTING
#: The kinds of mark the store accepts (`delete_review`): a test of a later kind widens it.
MARK_KINDS: str = load_migration("delete_review").MARK_KINDS


@pytest_asyncio.fixture
async def env(app: AsyncEngine, owner: AsyncEngine) -> CopyEnv:
    return await make_copy_env(app, owner)


def channel(env: CopyEnv, name: str, *days: date, words: str | None = None) -> Room:
    room = env.world.channel(name)
    room.created = D1
    for day in days:
        env.world.post(room, day, words or f"{name} on {day}")
    return room


def thread(env: CopyEnv, parent: Room, name: str, *days: date, words: str | None = None) -> Room:
    """An archived thread of `parent`, found by the parent's listing."""
    parent.holds_threads = True
    room = env.world.thread(parent, name)
    for day in days:
        env.world.post(room, day, words or f"{name} on {day}")
    room.archived_at = env.clock.now() - timedelta(days=1)
    return room


async def reads(
    env: CopyEnv, rooms: Sequence[Room], *, audience: Sequence[Room] | None = None
) -> tuple[list[str], list[str], Coverage]:
    """What a reader holding `rooms` sees of the source: day titles from `records_v`, chunk
    texts from `chunks_v`, and the coverage of the rooms of `audience` (default: `rooms`)."""
    held = {room_holder(r.holder) for r in rooms}
    named = {str(r.holder) for r in (rooms if audience is None else audience)}
    async with env.app.begin() as conn:
        epochs = await current_epochs(conn, env.tenant)
        visible = await visible_to(conn, env.tenant, held)
        await open_bound(conn, env.tenant, visible, epochs, rooms=sorted(named))
        titles = (await conn.execute(text(f"SELECT title FROM {RECORDS_VIEW}"))).scalars().all()
        chunks = (await conn.execute(text(f"SELECT text FROM {CHUNKS_VIEW}"))).scalars().all()
        found = await coverage(conn)
    return sorted(titles), sorted(chunks), found


async def publish(env: CopyEnv) -> None:
    assert await env.store().publish(env.tenant, env.source) is None


def title(room: Room, day: date) -> str:
    return f"{room.key} {day.isoformat()}"


async def lease_of(env: CopyEnv) -> Lease:
    lease = await env.store().take(env.tenant, env.source, "w")
    assert lease is not None
    return lease


async def cannot_read(env: CopyEnv, room: Room) -> None:
    """Discord says the bot cannot read `room`, and a server-wide question answered since (as
    the next run's inventory) confirms it is the room's own: the source is not still copying
    for it."""
    lease = await lease_of(env)
    await env.store().cannot_read(lease, room.channel_id, room.key, "missing_access")
    await env.store().release(lease)
    await env.sql("UPDATE data.copy_positions SET unconfirmed = false WHERE source_id = :s")


async def mark(
    env: CopyEnv, kind: str, channel_id: str, day: date, *, refused: bool = False
) -> None:
    """A mark of any kind, a later version's too, as a row of the source."""
    await env.sql(
        "INSERT INTO data.day_marks (source_id, tenant_id, channel_id, day, kind, refused_at) "
        "VALUES (:s, :t, :c, :d, :k, CASE WHEN CAST(:r AS boolean) THEN now() END)",
        c=channel_id,
        d=day,
        k=kind,
        r=refused,
    )


@asynccontextmanager
async def any_kind_of_mark(env: CopyEnv) -> AsyncIterator[None]:
    """The store takes a mark of a kind this version does not know, as a later one writes."""
    check = "ALTER TABLE data.day_marks {} CONSTRAINT day_marks_kind_check"
    async with env.owner.begin() as conn:
        await conn.execute(text(check.format("DROP")))
    try:
        yield
    finally:
        await env.sql("DELETE FROM data.day_marks WHERE source_id = :s")
        async with env.owner.begin() as conn:
            await conn.execute(text(f"{check.format('ADD')} CHECK (kind IN {MARK_KINDS})"))


async def test_a_finished_room_reads_beside_a_room_that_never_finishes(env: CopyEnv) -> None:
    """`ReadReadyHealthyOpens`: room B is refused, so its first copy never ends. Room A's own
    copy ended, so it reads once the source is published; B's days read nothing; the reader is
    told that part of it is not in the copy."""
    a, b = channel(env, "a", D1, D2), channel(env, "b", D1, D2, D3)
    b.refused = True
    await env.once()
    assert await reads(env, [a, b]) == ([], [], Coverage())
    await publish(env)
    titles, chunks, found = await reads(env, [a, b])
    assert titles == [title(a, D1), title(a, D2)]
    assert chunks == [f"a on {D1}", f"a on {D2}"]
    assert found == Coverage(absent=True), "a room the copy has not found is not in the copy"
    assert notice_lines(found) == (UNAVAILABLE,)


async def test_a_direct_chat_with_the_bot_is_never_missing_from_the_copy(env: CopyEnv) -> None:
    """A person's direct chat with the bot is a room they read that the copy never copies.
    Asked there or in a copied room, a read of a copy that holds every room is told nothing
    is missing; a room the copy has not reached yet is still told of."""
    a, late = channel(env, "a", D1), channel(env, "late")
    late.refused = True
    await env.once()
    await publish(env)
    asker, dm = person_identity("discord", GUILD, "1"), discord_room(GUILD, "77")

    async def told(*rooms: tuple[RoomKey, RoomKind]) -> dict[RoomKey, tuple[str, ...]]:
        async with env.app.begin() as conn:
            await publish_people(conn, env.tenant, [PersonFacts(asker, PlatformOrigin.HOME)])
            for key, kind in rooms:
                readers = frozenset({Reader(asker, PlatformOrigin.HOME, ReaderVia.MEMBER)})
                answer = DirectoryRoomReaders(key, kind, readers, frozenset())
                await publish_room(conn, env.tenant, answer)
        await main_publishes(env.app, env.owner, env.tenant)
        notices: dict[RoomKey, tuple[str, ...]] = {}
        for place in (dm, a.holder):
            asked = AskedFrom("discord", GUILD, place.rsplit(":", 1)[1], None, "1")
            audience = await build_audience(env.app, env.tenant, asked, now=datetime.now(UTC))
            read = await read_tool.read_demo(env.app, audience)
            assert [r.title for r in read.records] == [title(a, D1)], place
            notices[place] = read.notice()
        return notices

    assert await told((dm, "dm"), (a.holder, "channel")) == {dm: (), a.holder: ()}
    missing = (UNAVAILABLE,)
    assert await told((late.holder, "channel")) == {dm: missing, a.holder: missing}


async def test_publish_keeps_its_lifecycle_guard(env: CopyEnv) -> None:
    """`ReadReadyPublishAnyState`: a retired source is not opened, whatever its rooms hold;
    a published one is published."""
    channel(env, "a", D1)
    await env.settle()
    await env.sql("UPDATE data.sources SET publication = 'retired' WHERE id = :s")
    with pytest.raises(NotStarted):
        await env.store().publish(env.tenant, env.source)
    assert await env.value("SELECT publication FROM data.sources WHERE id = :s") == "retired"
    await env.sql("UPDATE data.sources SET publication = 'started' WHERE id = :s")
    await publish(env)
    await publish(env)


@pytest.mark.parametrize("reset", [True, False])
async def test_resume_catches_up_before_it_publishes(
    env: CopyEnv, monkeypatch: pytest.MonkeyPatch, reset: bool
) -> None:
    """`NoUnmarkedSeen` (`ReadReadyNoResumeReset` without the reset): while the source is
    retired, when no mark is collected, a word changes and the room's first day is deleted.
    Resume sets every room back, so once it is published again no room reads until its own copy
    has read it again from the room's start, and then the new word and not the deleted day. A
    whole-room mark Discord refused is kept, its refusal forgotten: the room still reads nothing
    until it is copied again. A resume that keeps the rooms' places publishes the old word."""
    a = channel(env, "a", D1, D2, D3)
    await env.settle()
    await publish(env)
    await lifecycle.retire(env.app, env.tenant, GUILD)
    env.world.delete_day(a, D1)
    env.world.edit(a, D2, "changed while retired")
    if reset:
        await mark(env, "room_edit", a.channel_id, NO_DAY, refused=True)
    else:

        async def keep_places(conn: object, source: object) -> None:
            del conn, source

        monkeypatch.setattr(lifecycle, "reset_progress", keep_places)
    await lifecycle.resume(env.app, env.tenant, GUILD, say=lambda line: None)
    await publish(env)
    chunks = (await reads(env, [a]))[1]
    if not reset:
        assert f"a on {D2}" in chunks, "the witness: the old word reads after resume"
        return
    assert chunks == []
    refused = "SELECT refused_at FROM data.day_marks WHERE source_id = :s AND kind = 'room_edit'"
    assert await env.value(refused) is None
    await env.settle()
    assert (await reads(env, [a]))[1] == sorted(["changed while retired", f"a on {D3}"])


async def test_a_forum_refusal_is_kept_by_a_failure_and_cleared_only_by_a_complete_listing(
    env: CopyEnv,
) -> None:
    """`ReadReadyNoParent`: a post reads through its forum, which has no days and no position.
    Discord's no-access answer to the forum hides its posts; a later failure of any other kind
    keeps that, since it proves nothing; only a complete listing brings them back."""
    forum = env.world.channel("help", holds_threads=True, has_days=False)
    post = thread(env, forum, "a question", D2)
    await env.settle()
    await publish(env)
    assert (await reads(env, [forum]))[0] == [title(post, D2)]
    forum.refused = True
    await env.sql("UPDATE data.parent_listings SET due = true WHERE source_id = :s")
    await env.once()
    titles, _, found = await reads(env, [forum])
    assert titles == [] and found == Coverage(cannot=True)
    assert notice_lines(found) == (UNREADABLE,)
    lease = await lease_of(env)
    await env.store().hold_parent(lease, forum.channel_id, "paging_stuck")
    assert (await reads(env, [forum]))[0] == [], "an ordinary failure does not clear the fact"
    await env.store().release(lease)
    forum.refused = False
    await env.sql("UPDATE data.parent_listings SET due = true WHERE source_id = :s")
    await env.settle()
    assert (await reads(env, [forum]))[0] == [title(post, D2)]
    assert (await reads(env, [forum]))[2] == Coverage()


async def test_a_parent_with_days_keeps_its_own_state_when_its_listing_is_refused(
    env: CopyEnv,
) -> None:
    """A channel with days and threads: no access to its listing hides its threads, not its
    own days; a complete listing clears that fact and nothing else (its own position stays)."""
    parent = channel(env, "general", D1)
    side = thread(env, parent, "side", D2)
    await env.settle()
    await publish(env)
    assert (await reads(env, [parent]))[0] == [title(parent, D1), title(side, D2)]
    lease = await lease_of(env)
    await env.store().hold_parent(
        lease, parent.channel_id, "refused", no_access="missing_permissions"
    )
    titles, _, found = await reads(env, [parent])
    assert titles == [title(parent, D1)] and found == Coverage(cannot=True)
    started = await env.store().db_now()
    await env.store().listed(lease, parent.channel_id, started)
    await env.store().release(lease)
    assert (await reads(env, [parent]))[0] == [title(parent, D1), title(side, D2)]


@pytest.mark.parametrize(
    ("day_kind", "room_kind", "hides"),
    [
        ("delete", "room_delete", True),
        ("review", "review", True),
        ("later", "later", True),
        ("edit", "room_edit", False),
    ],
    ids=["deletes", "held-for-review", "a-later-kind", "edits"],
)
async def test_a_mark_hides_only_its_own_room_or_day(
    env: CopyEnv, day_kind: str, room_kind: str, hides: bool
) -> None:
    """A mark hides the day it names in the room it names, and a whole-room mark the room, so a
    thread's deleted day is hidden and the same day of its parent is not, and the reverse. A
    parent's whole-room mark hides its threads too. Only an ordinary edit, and a whole-room
    edit not refused, hide nothing: a day held for review, and a kind a later version writes,
    hide like a delete, in the days, their chunks and the coverage alike."""
    parent = channel(env, "general", D1, D2)
    side = thread(env, parent, "side", D1)
    await env.settle()
    await publish(env)
    everything = {title(parent, D1), title(parent, D2), title(side, D1)}
    async with any_kind_of_mark(env):
        for kind, room, day, named in (
            (day_kind, side, D1, {title(side, D1)}),
            (day_kind, parent, D1, {title(parent, D1)}),
            (room_kind, side, NO_DAY, {title(side, D1)}),
            (room_kind, parent, NO_DAY, everything),
        ):
            await mark(env, kind, room.channel_id, day)
            titles, chunks, found = await reads(env, [parent])
            assert set(titles) == (everything - named if hides else everything), (kind, room, day)
            assert len(chunks) == len(titles)
            assert found == Coverage(hidden=hides)
            await env.sql("DELETE FROM data.day_marks WHERE source_id = :s")


@pytest.mark.parametrize("answer", ["gone", "refused", "there"])
async def test_a_deleted_forum_hides_its_posts_until_their_days_are_gone(
    env: CopyEnv, answer: str
) -> None:
    """A forum has no days, so its whole-room delete walk ends at once, and its posts read
    through it. The walk's end asks for the forum: gone, the mark goes and the posts' days are
    held for review, hidden; refused, the mark stays and hides them; there, the mark goes and
    they read. Once the posts' days are gone another way, the mark goes without asking."""
    forum = env.world.channel("help", holds_threads=True, has_days=False)
    posts = [thread(env, forum, "one", D1), thread(env, forum, "two", D2)]
    await env.settle()
    await publish(env)
    everything = [title(posts[0], D1), title(posts[1], D2)]
    assert (await reads(env, [forum]))[0] == everything
    forum.gone, forum.refused = answer == "gone", answer == "refused"
    await env.mark("room_delete", forum.channel_id)
    for _ in range(2):  # one unit a run: the walk's start, then its end
        await env.sql("UPDATE data.source_work SET continue_at = NULL WHERE source_id = :s")
        await env.once(budget=0)
    marks = "SELECT count(*) FROM data.day_marks WHERE source_id = :s AND kind <> 'review'"
    titles = (await reads(env, [forum]))[0]
    if answer != "refused":
        assert titles == (everything if answer == "there" else [])
        assert await env.stored() == env.world.expected() and await env.value(marks) == 0
        return
    assert titles == [] and await env.value(marks) == 1
    for post in posts:  # each post found deleted while the forum still refuses
        post.gone = True
        await env.mark("thread_gone", post.channel_id)
    await env.settle()
    assert await env.stored() == {} and await env.value(marks) == 0


async def test_a_deleted_threads_days_are_hidden_in_its_parents_place(env: CopyEnv) -> None:
    """A thread reads as its parent, and the directory holds no room for it. Once Discord
    says the thread was deleted, its days are hidden from a read in the parent's place before
    the copy removes them, and the read says part of the history is hidden; the parent's own
    days still read."""
    parent = channel(env, "general", D1)
    side = thread(env, parent, "side", D1, D2)
    await env.settle()
    await publish(env)
    every = sorted([title(parent, D1), title(side, D1), title(side, D2)])
    assert (await reads(env, [parent]))[0] == every
    await mark(env, "thread_gone", side.channel_id, NO_DAY)
    titles, _, found = await reads(env, [parent])
    assert (titles, found) == ([title(parent, D1)], Coverage(hidden=True))


async def test_a_room_the_bot_loses_hides_and_comes_back_when_read_again(env: CopyEnv) -> None:
    """A scanned room whose read is refused for want of access is hidden, and the reader is
    told it cannot be read. Read again, the room is open."""
    a = channel(env, "a", D1, D2)
    await env.settle()
    await publish(env)
    assert (await reads(env, [a]))[0] == [title(a, D1), title(a, D2)]
    await cannot_read(env, a)
    titles, chunks, found = await reads(env, [a])
    assert (titles, chunks) == ([], []) and found == Coverage(cannot=True)
    a.refused = False
    env.clock.advance(NEW_EVERY)
    await env.settle()
    assert await reads(env, [a]) == (
        [title(a, D1), title(a, D2)],
        [f"a on {D1}", f"a on {D2}"],
        Coverage(),
    )


async def test_each_cause_is_told_on_its_own(env: CopyEnv) -> None:
    """One room cannot be read, another has a hidden day, a thread is found that the bot cannot
    read, and a thread Discord refused: the answers are decided room by room, so one cause never
    hides another, and a found thread the bot cannot read is not still being copied."""
    a, b, c = channel(env, "a", D1, D2), channel(env, "b", D1), channel(env, "c", D1)
    c.holds_threads = True
    await env.settle()
    await publish(env)
    assert (await reads(env, [a, b, c]))[2] == Coverage()
    await env.mark("delete", a.channel_id, D1)
    assert (await reads(env, [a, b, c]))[2] == Coverage(hidden=True)
    assert notice_lines(Coverage(hidden=True)) == (HIDDEN,)
    await cannot_read(env, b)
    assert (await reads(env, [a, b, c]))[2] == Coverage(hidden=True, cannot=True)
    insert = (
        "INSERT INTO data.pending_threads (source_id, tenant_id, thread_id, parent_id, name, "
        "archived_at, head, refused_at) VALUES (:s, :t, :i, :p, 'late', now(), '1', :r)"
    )
    shut = thread(env, c, "shut")
    await cannot_read(env, shut)
    await env.sql(insert, i=shut.channel_id, p=c.channel_id, r=None)
    found = (await reads(env, [c]))[2]
    assert found == Coverage(cannot=True), "a thread found that the bot cannot read"
    assert notice_lines(found) == (UNREADABLE,)
    await env.sql(
        "DELETE FROM data.copy_positions WHERE source_id = :s AND channel_id = :i",
        i=shut.channel_id,
    )
    await env.sql("DELETE FROM data.pending_threads WHERE source_id = :s")
    await env.sql(insert, i="901", p=c.channel_id, r=datetime(2026, 12, 1, tzinfo=UTC))
    found = (await reads(env, [c]))[2]
    assert found == Coverage(absent=True), "a thread Discord refused is not in the copy"
    assert notice_lines(found) == (UNAVAILABLE,)


async def agreed(env: CopyEnv, rooms: Sequence[Room]) -> tuple[bool, Coverage, str]:
    """Whether the source's first copy runs (`data.still_copying`), the notice of a reader of
    `rooms` and the operator's status, once each has checked that the notice, the debts and
    the status agree on the first copy."""
    [status] = await source_reports(
        env.app, env.store().settings, env.tenant, (), now=env.clock.now()
    )
    copying = await env.value("SELECT data.still_copying(:s)") is True
    found = (await reads(env, rooms))[2]
    first = (await env.debts()).first_copy is True
    assert found.copying == first == (status.state == "first_copy") == copying, status.state
    return copying, found, status.state


async def test_the_notice_and_the_status_agree_on_the_first_copy(env: CopyEnv) -> None:
    """One fact says a source's first copy has not reached its end (`data.still_copying`), and
    the reader's notice, the debts and the operator's status agree on it at each step: before
    the first inventory, once the copy ended, a room the inventory finds later until it is
    copied, and catch-up that is not a first copy (a thread found and not yet read, a parent's
    listing paged again, a found thread the bot cannot read), which none of them calls
    copying."""
    a = channel(env, "a", D1)
    a.holds_threads = True
    await publish(env)  # readable rooms only: none until the copy reads one

    async def told() -> tuple[bool, Coverage, str]:
        return await agreed(env, [a])

    assert await told() == (True, Coverage(copying=True, absent=True), "first_copy")
    await env.settle()
    assert await told() == (False, Coverage(), "up_to_date")
    late = channel(env, "late", D1, D2, D3)
    env.world.page_size = 1
    env.world.refused_days[(late.channel_id, D3)] = None  # an ordinary refusal: late stays open
    env.clock.advance(NEW_EVERY)
    await env.once()
    assert await told() == (True, Coverage(copying=True), "first_copy")
    del env.world.refused_days[(late.channel_id, D3)]
    env.clock.advance(NEW_EVERY)
    await env.settle()
    assert await told() == (False, Coverage(), "up_to_date")
    await env.sql(
        "INSERT INTO data.pending_threads (source_id, tenant_id, thread_id, parent_id, name, "
        "archived_at, head) VALUES (:s, :t, '900', :p, 'late', now(), '1')",
        p=a.channel_id,
    )
    assert await told() == (False, Coverage(), "catching_up"), "a thread found is catch-up"
    await env.sql(
        "UPDATE data.parent_listings SET due = true, list_before = now(), list_started = now() "
        "WHERE source_id = :s AND parent_id = :p",
        p=a.channel_id,
    )
    assert await told() == (False, Coverage(), "catching_up"), "a listing paged again"
    shut = thread(env, a, "shut")
    await cannot_read(env, shut)
    await env.sql(
        "UPDATE data.pending_threads SET thread_id = :i WHERE source_id = :s", i=shut.channel_id
    )
    assert (await told())[:2] == (False, Coverage(cannot=True)), "a found thread it cannot read"


async def paging_forum(env: CopyEnv) -> tuple[Room, Room]:
    """A scanned channel `a` and a forum created since, whose first archived listing a run
    began and was killed before its first page: the channel and the forum."""
    a = channel(env, "a", D1)
    await env.settle()
    await publish(env)
    forum = env.world.channel("forum", holds_threads=True, has_days=False)

    async def pause(point: PausePoint, info: Mapping[str, object]) -> None:
        if point == "request" and info.get("channel") == forum.channel_id:
            raise Killed(point)  # before the listing's first page

    worker = env.worker()
    worker.pause = pause
    env.clock.advance(NEW_EVERY)
    lease = await worker.store.take(env.tenant, env.source, worker.name)
    assert lease is not None
    with pytest.raises(Killed):
        await worker.run(lease)
    await env.expire()
    return a, forum


async def test_a_forums_first_listing_is_part_of_the_first_copy(env: CopyEnv) -> None:
    """The channels are scanned while a forum created since pages its first archived listing,
    and the posts it has found are not recorded yet: every reader is told part of the history
    is still being copied, and the status says the first copy runs. A listing that cannot go
    on by itself (`FIRST_LISTING` is false: a page Discord cannot page past, or the bot's want
    of access) ends it: a reader of the forum is told why by its cause, a reader of the
    channel nothing, and the status waits on the forum's own line."""
    listing = str(load_migration("room_readiness")._PARENT_STATE).split(" AS listing")[0]
    assert listing.rsplit(",", 1)[1].strip() in FIRST_LISTING
    a, forum = await paging_forum(env)
    posts = [thread(env, forum, f"post {n}", D1) for n in (1, 2)]
    lease = await lease_of(env)
    found = [
        PendingThread(
            thread_id=p.channel_id,
            parent_id=forum.channel_id,
            name=p.name,
            archived_at=p.archived_at,
            head=p.head,
        )
        for p in posts
    ]
    await env.store().add_pending(lease, found)  # a page, then the next slice's place
    await env.store().list_slice(lease, forum.channel_id, env.clock.now(), env.clock.now())
    await env.store().release(lease)
    positions = (
        "SELECT count(*) FILTER (WHERE state = 'scanned') || '/' || count(*) "
        "FROM data.copy_positions WHERE source_id = :s"
    )
    assert await env.value(positions) == "1/1", "the channel alone is recorded, and scanned"
    assert await agreed(env, [a]) == (True, Coverage(copying=True), "first_copy")
    read = await read_tool.read_demo(env.app, audience_of(env, [a.holder]))
    assert ([r.title for r in read.records], read.notice()) == ([title(a, D1)], (COPYING,))
    held: tuple[tuple[HeldReason, CannotReadReason | None, Coverage], ...] = (
        ("paging_stuck", None, Coverage(absent=True)),
        ("refused", "missing_access", Coverage(cannot=True)),
    )
    for reason, no_access, told in held:
        lease = await lease_of(env)
        await env.store().hold_parent(lease, forum.channel_id, reason, no_access=no_access)
        await env.store().release(lease)
        assert await agreed(env, [a]) == (False, Coverage(), "waiting"), reason
        assert (await reads(env, [forum]))[2] == told, reason
        assert held_rooms(await env.debts(), {}) == (HeldRoom("#forum", reason),)
        await env.sql(
            "UPDATE data.parent_listings SET held_reason = NULL, held_since = NULL, "
            "access = NULL WHERE source_id = :s"
        )


#: Each state of a forum's first listing, part way through, set by `listing_state`: whether
#: the copy would run it now, whether it counts as the first copy, the notice of a reader of
#: the forum and the operator's status. A listing that may never complete (held, paused for an
#: operator) does not count, though the copy tries it again; a slice Discord answers lifts the
#: hold. One waiting out a refused delete's retry counts.
LISTING_STATES: tuple[tuple[str, bool, bool, Coverage, str], ...] = (
    ("paging", True, True, Coverage(copying=True), "first_copy"),
    ("refused", True, False, Coverage(absent=True), "waiting"),
    ("refused, then a slice", True, True, Coverage(copying=True), "first_copy"),
    ("paused by an edit mark", False, False, Coverage(absent=True), "waiting"),
    ("refused delete, in its wait", False, True, Coverage(copying=True), "first_copy"),
    ("refused delete, after its wait", True, True, Coverage(copying=True), "first_copy"),
    ("paging stuck", True, False, Coverage(absent=True), "waiting"),
    ("no access", True, False, Coverage(cannot=True), "waiting"),
)


async def listing_state(env: CopyEnv, forum: Room, state: str) -> None:
    """The forum's listing, part way through, put in `state` (`LISTING_STATES`) by the copy's
    own writes where it has one."""
    lease = await lease_of(env)
    store, now = env.store(), env.clock.now()
    await store.list_slice(lease, forum.channel_id, now, now)
    if state.startswith("refused") and "delete" not in state:
        await store.hold_parent(lease, forum.channel_id, "refused")
    if state == "refused, then a slice":
        await store.list_slice(lease, forum.channel_id, now - timedelta(days=1), now)
    if state == "paging stuck":
        await store.hold_parent(lease, forum.channel_id, "paging_stuck")
    if state == "no access":
        await store.hold_parent(lease, forum.channel_id, "refused", no_access="missing_access")
    await store.release(lease)
    if state.startswith(("paused", "refused delete")):
        kind = "edit" if state.startswith("paused") else "room_delete"
        await env.mark(kind, forum.channel_id)
        refusals, waited = (12, 0) if kind == "edit" else (2, 0.5 if "in its" in state else 2)
        await env.sql(
            "UPDATE data.day_marks SET refusals = :n, refused_at = :a WHERE source_id = :s",
            n=refusals,
            a=now - timedelta(minutes=waited),
        )


async def test_a_listings_state_is_one_rule_for_the_copy_the_wake_and_the_notice(
    env: CopyEnv,
) -> None:
    """In each state of a forum's first listing (`LISTING_STATES`), the copy's choice
    (`copy_more`) and the wake (`data.due_sources`) agree on whether it runs now, through
    `data.listing_hold`; and the first copy (`data.still_copying`), the debts, the notice and
    the status agree on whether it is still being copied."""
    a, forum = await paging_forum(env)
    store = env.store()
    found: list[tuple[str, bool, bool, Coverage, str]] = []
    for state, *_ in LISTING_STATES:
        await env.sql("DELETE FROM data.day_marks WHERE source_id = :s")
        await env.sql(
            "UPDATE data.parent_listings SET held_reason = NULL, held_since = NULL, "
            "access = NULL WHERE source_id = :s"
        )
        await listing_state(env, forum, state)
        now = env.clock.now()
        woken = (env.tenant, env.source) in await store.due()
        lease = await lease_of(env)
        runs = await store.copy_more(lease, (), (), now)
        await store.release(lease)
        assert runs == woken, state
        copying, _, status = await agreed(env, [a])
        found.append((state, runs, copying, (await reads(env, [forum]))[2], status))
    assert tuple(found) == LISTING_STATES


async def test_a_thread_found_after_the_first_copy_is_not_told_as_still_being_copied(
    env: CopyEnv,
) -> None:
    """A question in a room opens a thread, which the copy finds and holds until it reads it.
    Found while the room's first copy has not reached its end, the read says part of the
    history is still being copied; found once the copy is up to date, it says nothing of it."""
    c = channel(env, "c", D1, D2, D3)
    c.holds_threads = True
    env.world.page_size = 1
    env.world.refused_days[(c.channel_id, D3)] = None  # an ordinary refusal: c stays open
    await env.once()
    await publish(env)
    found = (
        "INSERT INTO data.pending_threads (source_id, tenant_id, thread_id, parent_id, name, "
        "archived_at, head) VALUES (:s, :t, :i, :p, 'asked', now(), '1')"
    )
    await env.sql(found, i=thread(env, c, "asked", D1).channel_id, p=c.channel_id)
    read = await read_tool.read_demo(env.app, audience_of(env, [c.holder]))
    assert ([r.title for r in read.records], read.notice()) == ([], (COPYING,))
    del env.world.refused_days[(c.channel_id, D3)]
    await env.settle()
    [status] = await source_reports(
        env.app, env.store().settings, env.tenant, (), now=env.clock.now()
    )
    assert status.state == "up_to_date"
    await env.sql(found, i=thread(env, c, "asked again", D2).channel_id, p=c.channel_id)
    read = await read_tool.read_demo(env.app, audience_of(env, [c.holder]))
    assert title(c, D3) in [r.title for r in read.records]
    assert read.notice() == ()


async def test_a_notice_names_only_what_the_audience_may_read(
    app: AsyncEngine, owner: AsyncEngine
) -> None:
    """`ReadReadyAskerNotice`: alice reads A and the private room B; the conversation's
    audience reads A only. Workspaces that differ only in B give the audience the same content;
    alice, asking with B in her audience, sees the difference. B refused tells the audience
    nothing. B still being copied keeps the source copying (`data.still_copying`), whether
    its scan began again or never ended, so every reader is told that part of the history is
    still being copied, and nothing else: no title, id or count of B."""
    seen: dict[str, tuple[tuple[list[str], list[str], Coverage], Coverage]] = {}
    for private_state in ("copying", "cannot", "first copy"):
        env = await make_copy_env(app, owner)
        a, b = channel(env, "a", D1), channel(env, "b", D1, D2)
        if private_state == "first copy":
            env.world.page_size = 1
            env.world.refused_days[(b.channel_id, D2)] = None  # an ordinary refusal
            await env.once()
        else:
            await env.settle()
        await publish(env)
        if private_state == "copying":
            await env.sql(
                "UPDATE data.copy_positions SET state = 'scanning' WHERE source_id = :s "
                "AND channel_id = :c",
                c=b.channel_id,
            )
        elif private_state == "cannot":
            await cannot_read(env, b)
        narrow = await reads(env, [a, b], audience=[a])
        seen[private_state] = (narrow, (await reads(env, [a, b], audience=[a, b]))[2])
    content = ([title(a, D1)], [f"a on {D1}"])
    assert [(n[0], n[1]) for n, _ in seen.values()] == [content] * 3
    told = {state: n[2] for state, (n, _) in seen.items()}
    assert told == {
        "copying": Coverage(copying=True),
        "cannot": Coverage(),
        "first copy": Coverage(copying=True),
    }
    assert notice_lines(told["copying"]) == notice_lines(told["first copy"]) == (COPYING,)
    assert [wide for _, wide in seen.values()] == [
        Coverage(copying=True),
        Coverage(cannot=True),
        Coverage(copying=True),
    ]


async def test_a_first_copy_still_running_is_told_to_every_reader_of_its_source(
    env: CopyEnv,
) -> None:
    """While a source is still copying (`data.still_copying`) every reader of a room of it is
    told part of the history is still being copied: with days found, with none (an empty
    room: the tool then says nothing is copied yet), and with a search that matches nothing.
    So is a reader of a source that has had no inventory yet, for a room never copied. A
    reader of another source, or of a source that is not copied room by room, is not; nor
    anyone once the copy has ended. The reader learns the fact only through `coverage()`: it
    may not run the helper."""
    a, quiet = channel(env, "a", D1), channel(env, "quiet")
    b = channel(env, "b", D1, D2, D3)
    env.world.page_size = 1
    env.world.refused_days[(b.channel_id, D3)] = None  # an ordinary refusal: b stays open
    await env.once()
    await publish(env)
    assert await env.value("SELECT data.still_copying(:s)")
    for rooms, query, records in (
        ([a.holder], None, [title(a, D1)]),
        ([quiet.holder], None, []),
        ([a.holder], "words nobody wrote", []),
    ):
        read = await read_tool.read_demo(env.app, audience_of(env, rooms), query=query)
        assert ([r.title for r in read.records], read.notice()) == (records, (COPYING,))
        assert read.coverage.copying, "the empty newest read says what is copying first"
    other, atomic = discord_room("200", "5"), discord_room("300", "6")
    unlisted = discord_room("400", "7")
    await env.sql(
        "INSERT INTO data.sources (id, tenant_id, kind, connection, publication, readiness) "
        "VALUES (gen_random_uuid(), :t, 'discord', '200', 'published', 'rooms'), "
        "(gen_random_uuid(), :t, 'chat', '300', 'published', 'atomic'), "
        "(gen_random_uuid(), :t, 'discord', '400', 'published', 'rooms')"
    )
    await env.sql(
        "INSERT INTO data.source_work (source_id, tenant_id, new_due_at) SELECT id, tenant_id, "
        "CASE WHEN connection <> '400' THEN now() END FROM data.sources WHERE id <> :s"
    )
    await env.sql(
        "INSERT INTO data.copy_positions (source_id, tenant_id, room_key, channel_id, state) "
        "SELECT id, tenant_id, :k, '5', 'scanned' FROM data.sources WHERE connection = '200'",
        k=other,
    )
    for rooms, notice in (([other], ()), ([atomic], ()), ([unlisted], (COPYING, UNAVAILABLE))):
        read = await read_tool.read_demo(env.app, audience_of(env, rooms))
        assert (read.records, read.notice()) == ([], notice), rooms
    async with env.owner.connect() as conn:
        runs = "SELECT has_function_privilege(:r, 'data.still_copying(uuid)', 'EXECUTE')"
        assert (await conn.execute(text(runs), {"r": reader_role()})).scalar() is False
    del env.world.refused_days[(b.channel_id, D3)]
    await env.settle()
    read = await read_tool.read_demo(env.app, audience_of(env, [a.holder]))
    assert ([r.title for r in read.records], read.notice()) == ([title(a, D1)], ())


async def test_a_record_without_a_scanned_room_is_denied_on_a_rooms_source(env: CopyEnv) -> None:
    """Fail closed for copied rooms: a record of a `rooms` source in a room with no position,
    or one that is not `scanned`, is not read; it reads once the room is."""
    channel(env, "a", D1)
    await env.settle()
    await publish(env)
    ghost = env.world.channel("ghost")
    payload = {"room": str(ghost.key), "day": D1.isoformat(), "channel": ghost.channel_id}
    async with env.app.begin() as conn:
        await scope(conn, env.tenant)
        await write_record(conn, plain(env, "no-position", payload, ghost.holder))
    assert (await reads(env, [ghost]))[0] == []
    await env.sql(
        "INSERT INTO data.copy_positions (source_id, tenant_id, room_key, channel_id, state) "
        "VALUES (:s, :t, :k, :c, 'scanning')",
        k=str(ghost.key),
        c=ghost.channel_id,
    )
    assert (await reads(env, [ghost]))[0] == []
    await env.sql(
        "UPDATE data.copy_positions SET state = 'scanned' WHERE channel_id = :c",
        c=ghost.channel_id,
    )
    assert (await reads(env, [ghost]))[0] == ["no-position"]


#: Each way a stored day may fail to name its place: its room, its channel or its day missing,
#: another room's channel, or a day that is not a date written YYYY-MM-DD.
UNPLACED: dict[str, dict[str, str | None]] = {
    "no-room": {"room": None},
    "no-channel": {"channel": None},
    "another-rooms-channel": {"channel": "1"},
    "no-day": {"day": None},
    "no-such-date": {"day": "2026-02-30"},
    "unpadded-date": {"day": "2026-1-5"},
    "spaced-date": {"day": " 2026-01-05"},
}


#: A copy of the room's stored day with another payload, written straight to the table.
_COPY_DAY = (
    "INSERT INTO data.records (id, tenant_id, source_id, kind, acl, occurred_at, title, payload) "
    "SELECT gen_random_uuid(), tenant_id, source_id, kind, acl, occurred_at, title, "
    "CAST(:p AS jsonb) FROM data.records WHERE source_id = :s"
)


@pytest.mark.parametrize("change", UNPLACED.values(), ids=UNPLACED.keys())
async def test_a_day_that_does_not_name_its_place_is_never_written(
    env: CopyEnv, change: dict[str, str | None]
) -> None:
    """Fail closed for copied rooms: a day of a `rooms` source that does not name its room,
    that room's channel and a plain day is refused wherever it is written, by the store's write or
    replacement (`not_placed`) and by the store's login writing the table itself, and nothing
    of it is kept. The login's own type named `date`, first on its search path, does not
    change which days are dates."""
    a = channel(env, "a", D1)
    await env.settle()
    before = await env.stored()
    named = {"room": str(a.key), "channel": a.channel_id, "day": D2.isoformat(), **change}
    payload = {k: v for k, v in named.items() if v is not None}
    record = plain(env, "unplaced", payload, a.holder)
    for write, rid in (
        (write_record, record.id),
        (replace_record, day_id(env.source, a.key, D1)),
    ):
        with pytest.raises(StoreRefused) as refused:
            async with env.app.begin() as conn:
                await scope(conn, env.tenant)
                await write(conn, replace(record, id=rid))
        assert refused.value.code == "not_placed"
    with pytest.raises(DBAPIError, match="stores a day only with its room"):
        async with env.app.begin() as conn:
            await scope(conn, env.tenant)
            await conn.execute(text("CREATE DOMAIN pg_temp.date AS text"))
            await conn.execute(text("SET LOCAL search_path = pg_temp, pg_catalog"))
            await conn.execute(text(_COPY_DAY), {"s": env.source, "p": json.dumps(payload)})
    assert await env.stored() == before


async def test_the_day_rule_is_a_trigger_every_write_fires(env: CopyEnv) -> None:
    """The rule a stored day meets is the records table's trigger, found from the catalog: it
    runs before each insert and each change of a record's source or payload, in every ordinary
    session (`O`). Only a load with triggers off goes around it (`day_placement`)."""
    found = await env.value(
        "SELECT array_agg(CAST(t.tgenabled AS text) || ' ' || pg_get_triggerdef(t.oid)) FROM pg_trigger t "
        "WHERE t.tgrelid = 'data.records'::regclass "
        "AND t.tgfoid = 'data.refuse_unplaced_day()'::regprocedure"
    )
    assert found == [
        "O CREATE TRIGGER records_day_placed BEFORE INSERT OR UPDATE OF source_id, payload "
        "ON data.records FOR EACH ROW WHEN ((NOT data.day_placed(new.payload))) "
        "EXECUTE FUNCTION data.refuse_unplaced_day()"
    ]


async def test_a_source_keeps_its_kind_and_strategy(env: CopyEnv) -> None:
    """A day's place is checked only when the day is written, so a source never becomes one read
    room by room, or stops being one: the store's login cannot change a source's kind and
    strategy, even together. The rule is the sources table's trigger, on in every ordinary
    session (`O`)."""
    chat = uuid.uuid4()
    await env.sql(
        "INSERT INTO data.sources (id, tenant_id, kind, connection, publication) "
        "VALUES (:i, :t, 'chat', 'c', 'published')",
        i=chat,
    )
    for source, change in (
        (chat, "kind = 'discord', readiness = 'rooms'"),
        (env.source, "kind = 'chat', readiness = 'atomic'"),
    ):
        with pytest.raises(DBAPIError, match="keeps the kind and the strategy it was made with"):
            await env.sql(f"UPDATE data.sources SET {change} WHERE id = :i", i=source)
    assert (
        await env.value(
            "SELECT CAST(tgenabled AS text) FROM pg_trigger WHERE tgrelid = 'data.sources'::regclass "
            "AND tgfoid = 'data.keep_source_strategy()'::regprocedure"
        )
        == "O"
    )


@pytest.mark.parametrize("field", ["room", "channel", "day"])
async def test_a_comparison_a_stored_day_leaves_unknown_denies_it(
    env: CopyEnv, data_db: DataDb, field: str
) -> None:
    """What a restore with triggers off can leave: a stored day of a `rooms` source missing its
    room, its channel or its day. Where its comparison with the open rooms or the hiding marks
    comes out unknown rather than false, it reads nowhere, chunks included; the room's other
    days still read."""
    a, b = channel(env, "a", D1, D2, D3), channel(env, "b", D1)
    await env.settle()
    await publish(env)
    # Unknown, not false: an open room of the source, a hiding mark of its day in another
    # room, a hiding mark of another day in its room.
    await mark(env, "delete", b.channel_id, D1)
    await mark(env, "delete", a.channel_id, D3)
    async with superuser(data_db.template.server, data_db.name) as su:
        await su.execute(text("SET session_replication_role = replica"))
        await su.execute(
            text(
                "UPDATE data.records SET payload = payload - :f "
                "WHERE payload->>'room' = :r AND payload->>'day' = :d"
            ),
            {"f": field, "r": str(a.key), "d": D1.isoformat()},
        )
    assert (await reads(env, [a]))[:2] == ([title(a, D2)], [f"a on {D2}"])


async def test_a_room_is_not_read_until_the_scan_that_finishes_it_commits(env: CopyEnv) -> None:
    """The ordering the model assumes (`ReadReadyEarlyScanned`): a run held just before the
    last day of a room is written leaves the room unread, though its first day is stored; the
    room reads once the write has committed. (The write and the position move share one fenced
    transaction in `Store.commit_day`; this holds the run before it, not inside it.)"""
    a = channel(env, "a", D1, D2)
    hold = Hold("commit", nth=2)
    run = asyncio.create_task(env.once(hold=hold))
    await hold.reached.wait()
    await publish(env)
    assert await reads(env, [a]) == ([], [], Coverage(copying=True))
    hold.release()
    await run
    assert (await reads(env, [a]))[0] == [title(a, D1), title(a, D2)]


def plain(env: CopyEnv, name: str, payload: Mapping[str, object], room: RoomKey) -> RecordIn:
    return RecordIn(
        id=RecordId(uuid.uuid4()),
        tenant_id=env.tenant,
        source_id=env.source,
        kind=CHAT_WINDOW,
        expr=AccessExpr.of([room_holder(room)]),
        title=name,
        payload=payload,
        chunks=(name,),
        occurred_at=datetime(2026, 12, 1, tzinfo=UTC),
    )


#: The relations of `data` the reader role may select that are not content, each filtered to
#: the workspace: main's rows, and the id of the embedding specification its search uses.
#: Every other one is a content reader, read below directly.
WORKSPACE = {*(m.removeprefix("data.") for m in MAIN_VIEWS), "embedding_pin_v"}
#: The functions the reader role may run, by signature: the context's, and the searches, each
#: read below (the search by words through its product entry). A new one, or a new overload,
#: fails until it is declared here and read.
CONTEXT = {
    "data.ctx_workspace()",
    "data.ctx_acls()",
    "data.coverage()",
    "data.ctx_main_fresh_until()",
    "data.erasure_hides()",
    "data.withheld_here()",
}
SEARCH = {
    "data.search_words(text,integer,timestamp with time zone,timestamp with time zone)",
    "data.search_words(text,integer,timestamp with time zone,timestamp with time zone,text)",
    "data.search_text(text,integer)",
    "data.search_vectors(text,integer)",
}
#: The previous release's search by meaning, where the migrate step made it: it reads no
#: relation and answers no row, so it neither shows a day nor needs a read context to refuse.
READS_NOTHING = "data.search_vectors(text,integer)"
SHARED = "a lantern was lit"


async def readers(env: CopyEnv) -> tuple[dict[str, str], set[str], dict[str, str]]:
    """What the reader role may select in `data`, each with the column naming its record; the
    functions it may run, by signature; and how parallel each function that reads the read
    context is (the reader's, and any that names the context or its functions)."""
    async with env.owner.connect() as conn:
        rels = await conn.execute(
            text(
                "SELECT c.relname, CASE WHEN EXISTS (SELECT 1 FROM pg_attribute a "
                "WHERE a.attrelid = c.oid AND a.attname = 'record_id' AND NOT a.attisdropped) "
                "THEN 'record_id' ELSE 'id' END FROM pg_class c "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = 'data' AND c.relkind IN ('r','v','m','p') "
                "AND has_table_privilege(:r, c.oid, 'SELECT')"
            ),
            {"r": reader_role()},
        )
        funcs = await conn.execute(
            text(
                "SELECT p.oid::regprocedure::text, p.proparallel::text, "
                "has_function_privilege(:r, p.oid, 'EXECUTE') FROM pg_proc p "
                "JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'data' "
                "AND (has_function_privilege(:r, p.oid, 'EXECUTE') "
                "OR p.prosrc ~ '(read_contexts|ctx_[a-z]+\\()')"
            ),
            {"r": reader_role()},
        )
        rows = funcs.all()
        return (
            {name: column for name, column in rels.tuples()},
            {name for name, _, runs in rows if runs},
            {name: parallel for name, parallel, _ in rows},
        )


async def test_every_reader_is_found_from_the_catalog(env: CopyEnv) -> None:
    """The contract over every reader. What the reader role may select or run in `data` is read
    from the catalog (functions by signature); every relation but main's workspace views is a
    content reader and is read directly for the records it shows, the chunk views by their own
    record ids. Seven days hold the same words; each reader and each search answers with
    exactly the two that are open, and with none once the source is retired: not a
    room still being copied, a deleted day, a day whose delete Discord refused to check, a room
    the bot cannot read, or a thread of it. Every function that reads the read context finds
    it by the backend's pid, so none may run in a parallel worker. `read_demo` says what is
    missing. The previous release's search by meaning, where there is one, answers nothing
    (``READS_NOTHING``)."""
    a, b = channel(env, "a", D1, words=SHARED), channel(env, "b", D1, words=SHARED)
    c = channel(env, "c", D1, D2, D3, words=SHARED)
    parent = channel(env, "p", D1, words=SHARED)
    side = thread(env, parent, "t", D1, words=SHARED)
    await env.settle()
    await publish(env)
    async with env.app.begin() as conn:
        names = {r.id: r.title for r in await stored_records(conn, env.tenant, env.source)}
    relations, functions, parallel = await readers(env)
    unclassified = functions - CONTEXT - SEARCH
    assert not unclassified, f"functions with no test of the room rule: {sorted(unclassified)}"
    assert set(parallel) >= {"data.ctx_row()", *CONTEXT, "data.search_text(text,integer)"}
    assert [f for f, how in parallel.items() if how != "u"] == [], "parallel safe: no context"
    content = {r: column for r, column in relations.items() if r not in WORKSPACE}
    assert {"records_v", "chunks_v"} <= set(content)
    rooms = [a, b, c, parent]
    every = {title(r, d) for r, d in ((a, D1), (b, D1), (c, D1), (c, D2), (c, D3))} | {
        title(parent, D1),
        title(side, D1),
    }
    answers = await content_answers(env, rooms, content, functions, names)
    assert answers == dict.fromkeys(answers, every)
    await env.sql(
        "UPDATE data.copy_positions SET state = 'scanning' WHERE channel_id = :c", c=b.channel_id
    )
    await mark(env, "delete", c.channel_id, D1)
    await mark(env, "delete", c.channel_id, D2, refused=True)
    await cannot_read(env, parent)
    open_days = {title(a, D1), title(c, D3)}
    answers = await content_answers(env, rooms, content, functions, names)
    assert answers == dict.fromkeys(answers, open_days)
    read = await read_tool.read_demo(env.app, audience_of(env, [r.holder for r in rooms]))
    assert {r.title for r in read.records} == open_days
    assert read.notice() == (COPYING, UNREADABLE, HIDDEN)
    await env.sql("UPDATE data.sources SET publication = 'retired' WHERE id = :s")
    answers = await content_answers(env, rooms, content, functions, names)
    assert answers == dict.fromkeys(answers, set[str]())


#: How main leaves the set a read was let in under while the read is open, by its own login.
LEFT = {
    "moved": "UPDATE discord_audience_state SET changes = changes + 1 WHERE tenant_id = :t",
    "lapsed": "UPDATE discord_audience_state SET complete = false WHERE tenant_id = :t",
}
#: How main's set is left where only the supported reader (`read_for`) catches it: main's mark
#: moves before the read opens, the directory still written for the set before; or main's
#: facts pass their `fresh_until` (the read's clock moves, no wait), before the read opens or
#: after its statement. The database checks the mark, the count and completeness, never time.
THROUGH_READ_FOR = {
    "moved before open": "moved",
    "expired at open": "lapsed",
    "expired while reading": "lapsed",
}


async def read_through_read_for(
    env: CopyEnv, room: Room, sql: str, query: str, left: str, started: list[str]
) -> str | None:
    """``sql`` as the statement of a read by `read_for`, main's set left as ``left`` says;
    the cause it is refused with, or None. ``started`` gets ``sql`` once the read opened."""
    before, past = FRESH_UNTIL - timedelta(seconds=1), FRESH_UNTIL + timedelta(seconds=1)
    now = [past if left == "expired at open" else before]
    if left == "moved before open":
        async with env.owner.begin() as main:
            await main.execute(text(LEFT["moved"]), {"t": env.tenant})
    audience = audience_of(env, [room.holder])
    try:
        async with env.app.begin() as conn, read_for(conn, audience, clock=lambda: now[0]):
            started.append(sql)
            await conn.execute(text(sql), {"q": query})
            if left == "expired while reading":
                now[0] = past
    except MainMoved as refused:
        return refused.cause
    return None


@pytest.mark.parametrize("left", ["held", "moved", "lapsed", "unbound", *THROUGH_READ_FOR])
async def test_every_reader_refuses_a_read_main_has_left(env: CopyEnv, left: str) -> None:
    """Every relation and function the reader role reaches, found from the catalog, refuses a
    read of a Discord source once main has left the set it was let in under: a change folded
    in place, or main's facts gone incomplete, after the read opened (the database's own
    check, `DA003`); and a read opened with no binding to main at all, by the entry for other
    sources (`DA001`). `coverage()` and the context's own functions refuse too, so nothing is
    said about what is missing. Held: the set stands, and every one of them answers.

    Through the supported reader, `read_for`: main's mark moved before the read opens, while
    the directory still holds the set before it, is refused at the open and no statement of
    the read starts. That open check is a safety check, not a repeat of the database's: past
    it, the context would bind main's new mark to the directory's old permissions, and every
    relation and function would check that binding and answer. Main's facts past their
    freshness at the open start no statement either; past it after the statement, the read's
    release refuses what the statement answered."""
    room = channel(env, "a", D1, words=SHARED)
    await env.settle()
    await publish(env)
    relations, functions, _ = await readers(env)
    query = "lantern"
    calls = {
        "data.coverage()": "SELECT * FROM data.coverage()",
        "data.ctx_workspace()": "SELECT data.ctx_workspace()",
        "data.ctx_acls()": "SELECT data.ctx_acls()",
        "data.ctx_main_fresh_until()": "SELECT * FROM data.ctx_main_fresh_until()",
        "data.erasure_hides()": "SELECT data.erasure_hides()",
        "data.withheld_here()": "SELECT * FROM data.withheld_here()",
        "data.search_words(text,integer,timestamp with time zone,timestamp with time zone)": (
            "SELECT * FROM data.search_words(:q, 5)"
        ),
        "data.search_words(text,integer,timestamp with time zone,timestamp with time zone,text)": (
            "SELECT * FROM data.search_words(:q, 5, NULL, NULL, NULL)"
        ),
        "data.search_text(text,integer)": "SELECT * FROM data.search_text(:q, 5)",
        READS_NOTHING: "SELECT * FROM data.search_vectors(:q, 5)",
    }
    assert functions <= set(calls), f"a reader function no case calls: {functions - set(calls)}"
    statements = {
        **{r: f"SELECT count(*) FROM data.{r}" for r in relations if r not in WORKSPACE},
        **{f: calls[f] for f in functions},
    }

    started: list[str] = []

    async def answer(sql: str) -> str | None:
        await main_publishes(env.app, env.owner, env.tenant)
        if left in THROUGH_READ_FOR:
            return await read_through_read_for(env, room, sql, query, left, started)
        async with env.app.connect() as conn:
            await conn.begin()
            epochs = await current_epochs(conn, env.tenant)
            visible = await visible_to(conn, env.tenant, {room_holder(room.holder)})
            if left == "unbound":
                await open_generic(conn, tenant_id=env.tenant, visible=visible, epochs=epochs)
            else:
                await open_bound(conn, env.tenant, visible, epochs, rooms=[str(room.holder)])
            if left in LEFT:
                async with env.owner.begin() as main:
                    await main.execute(text(LEFT[left]), {"t": env.tenant})
            try:
                await conn.execute(text(sql), {"q": query})
            except DBAPIError as refused:
                return cast(str | None, vars(refused.orig).get("sqlstate"))
            finally:
                await conn.rollback()
        return None

    want = {"held": None, "moved": "DA003", "lapsed": "DA003", "unbound": "DA001"}
    got = {reader: await answer(sql) for reader, sql in statements.items()}
    refused = (want | THROUGH_READ_FOR)[left]
    expected = {r: None if r == READS_NOTHING and left in want else refused for r in statements}
    assert got == expected
    opened = list(statements.values()) if left == "expired while reading" else []
    assert started == opened, "a statement of a read refused at its open started"


async def content_answers(
    env: CopyEnv,
    rooms: Sequence[Room],
    content: dict[str, str],
    functions: set[str],
    names: dict[RecordId, str],
) -> dict[str, set[str]]:
    """The titles of the records each content relation and each search answers with, for a
    reader who holds `rooms`, in one read context: a relation by the record ids it shows
    itself, the search by words through its product entry, room by room too, and the previous
    release's by their own names; the one that reads nothing answers nothing."""
    held = {room_holder(r.holder) for r in rooms}
    async with env.app.begin() as conn:
        epochs = await current_epochs(conn, env.tenant)
        visible = await visible_to(conn, env.tenant, held)
        await open_bound(conn, env.tenant, visible, epochs)
        got: dict[str, Iterable[RecordId]] = {}
        for relation, column in content.items():
            got[relation] = (
                await conn.execute(text(f"SELECT {column} FROM data.{relation}"))
            ).scalars()
        got["search_words"] = [h.id for h in await rank_text(conn, "lantern", limit=20)]
        got["search_words by room"] = [
            h.id for r in rooms for h in await rank_text(conn, "lantern", limit=20, room=r.key)
        ]
        old = await conn.execute(text("SELECT record_id FROM data.search_text('lantern', 20)"))
        got["search_text"] = old.scalars()
        old = await conn.execute(text("SELECT record_id FROM data.search_words('lantern', 20)"))
        got["search_words without a room"] = old.scalars()
        if READS_NOTHING in functions:
            nothing = await conn.execute(text("SELECT * FROM data.search_vectors('', 20)"))
            assert nothing.all() == [], "the previous release's search by meaning answers nothing"
        return {reader: {names[RecordId(i)] for i in ids} for reader, ids in got.items()}


#: Each copied day again this many times, every ten days back (past the copied span), each
#: with an ordinary edit mark: a few thousand days, seeded in a moment, which a rule probed
#: once per record prices past the cost at which Postgres compiles a query (`jit_above_cost`).
COPIES = 300
_SEED = """WITH r AS (
  INSERT INTO data.records (id, tenant_id, source_id, kind, acl, occurred_at, title, payload, body)
  SELECT gen_random_uuid(), r.tenant_id, r.source_id, r.kind, r.acl,
         r.occurred_at - make_interval(days => 10 * g), r.title || ' ' || g,
         jsonb_set(r.payload, '{day}', to_jsonb(CAST(CAST(r.payload->>'day' AS date) - 10 * g AS text))),
         r.body
    FROM data.records r, generate_series(1, :n) g WHERE r.source_id = :s
  RETURNING id, tenant_id, source_id, kind, acl, occurred_at, payload),
c AS (
  INSERT INTO data.chunks (id, record_id, tenant_id, source_id, kind, acl, occurred_at, ord, text)
  SELECT gen_random_uuid(), id, tenant_id, source_id, kind, acl, occurred_at, 0, 'seeded' FROM r)
INSERT INTO data.day_marks (source_id, tenant_id, channel_id, day, kind)
SELECT source_id, tenant_id, payload->>'channel', CAST(payload->>'day' AS date), 'edit' FROM r"""


async def test_the_reads_price_the_room_rule_once_not_once_per_day(env: CopyEnv) -> None:
    """As planned, the newest read, as the reader role over a few thousand days, stays under the
    cost at which Postgres compiles a query. The rule is a key `IN` an uncorrelated subquery,
    priced once; written as a correlated `EXISTS` it is priced once per record, which takes the
    read past that cost. As run, it reads the chunks of the days it returns and no others (one
    chunk a day here), and it runs with JIT off, as the searches do, since a larger store
    prices it past that cost all the same."""
    rooms = [channel(env, name, D1, D2, D3) for name in ("a", "b", "c")]
    await env.settle()
    await publish(env)
    await env.sql(_SEED, n=COPIES)
    async with env.owner.begin() as conn:
        for table in ("records", "chunks", "day_marks", "copy_positions"):
            await conn.execute(text(f"ANALYZE data.{table}"))
    newest, args = read_tool.NEWEST, {"n": read_tool.MAX_RECORDS, **ANY_TIME}
    held = {room_holder(r.holder) for r in rooms}
    async with env.app.begin() as conn:
        epochs = await current_epochs(conn, env.tenant)
        visible = await visible_to(conn, env.tenant, held)
        await open_bound(conn, env.tenant, visible, epochs)
        jit = float((await conn.execute(text("SELECT current_setting('jit_above_cost')"))).scalar())
        plan = (await conn.execute(text(f"EXPLAIN (FORMAT JSON) {newest}"), args)).scalar()
        assert plan[0]["Plan"]["Total Cost"] < jit, "the newest read is priced past JIT"
        plan = (await conn.execute(text(f"EXPLAIN (ANALYZE, FORMAT JSON) {newest}"), args)).scalar()
        assert chunks_read(plan[0]["Plan"]) <= read_tool.MAX_RECORDS, "it read every day's chunks"
    asked = audience_of(env, [r.holder for r in rooms])
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(read_tool, "NEWEST", _JIT_AS_A_RECORD)
        [record] = (await read_tool.read_demo(env.app, asked)).records
    assert record.text == "off", "the newest read runs with JIT on"


#: In place of the newest read, the JIT setting it runs under, as the text of one record.
_JIT_AS_A_RECORD = "SELECT gen_random_uuid() AS id, 'jit' AS title, current_setting('jit') AS text"


def chunks_read(node: Mapping[str, object]) -> float:
    """The rows of `data.chunks` that a plan node and the nodes under it read, over every loop."""
    own = 0.0
    if node.get("Relation Name") == "chunks":
        own = cast(float, node["Actual Rows"]) * cast(float, node["Actual Loops"])
    below = cast(list[Mapping[str, object]], node.get("Plans", []))
    return own + sum(chunks_read(n) for n in below)


#: The newest read's period, left open, and no room.
ANY_TIME = {"since": None, "until": None, "room": None}
#: The newest read as one join: every readable chunk joined to its readable day and grouped.
JOINED_NEWEST = (
    "SELECT r.id, r.title, string_agg(c.text, '' ORDER BY c.ord) AS text "
    f"FROM {RECORDS_VIEW} r JOIN {CHUNKS_VIEW} c ON c.record_id = r.id "
    "GROUP BY r.id, r.title, r.occurred_at ORDER BY r.occurred_at DESC, r.title, r.id LIMIT :n"
)


async def test_the_newest_read_answers_as_one_join_of_every_readable_chunk(env: CopyEnv) -> None:
    """The newest read picks the readable days first, then their readable chunks, and returns
    what one join of every readable chunk returns: the same days, in the same order, each with
    the same chunks in the same order (a chunk's text is its id here). So for a reader of every
    room, of one room, and of every room once a room is scanning, another cannot be read and a
    room's newest day is deleted, at a limit that cuts and one that does not. A day with no
    chunk is left out."""
    long = "lantern " * 125  # about 1,000 characters: three such messages a day, three chunks
    a, b, c = (channel(env, name, D1, D2, D3, words=long) for name in ("a", "b", "c"))
    side = thread(env, a, "side", D2, words=long)
    for room, day in [*((r, d) for r in (a, b, c) for d in (D1, D2, D3)), (side, D2)]:
        env.world.post(room, day, long)
        env.world.post(room, day, long)
    await env.settle()
    await publish(env)
    await env.sql("UPDATE data.chunks SET text = '<' || id || '>' WHERE source_id = :s")
    await env.sql(
        "DELETE FROM data.chunks WHERE record_id = "
        "(SELECT id FROM data.records WHERE source_id = :s AND title = :d)",
        d=title(a, D3),
    )
    every = [a, b, c, side]

    async def same(held: Sequence[Room]) -> dict[str, str]:
        """Each day's chunks, by its title, that the newest read returns at the larger limit,
        once it answers as the join at both."""
        answers: list[list[tuple[object, ...]]] = []
        async with env.app.begin() as conn:
            epochs = await current_epochs(conn, env.tenant)
            visible = await visible_to(conn, env.tenant, {room_holder(r.holder) for r in held})
            await open_bound(conn, env.tenant, visible, epochs)
            for n in (2, read_tool.MAX_RECORDS):
                newest, joined = [
                    [tuple(row) for row in await conn.execute(text(sql), {"n": n, **ANY_TIME})]
                    for sql in (read_tool.NEWEST, JOINED_NEWEST)
                ]
                assert newest == joined, ([r.key for r in held], n)
                answers.append(newest)
        return {str(row[1]): str(row[2]) for row in answers[-1]}

    wide = await same(every)
    read_whole = {title(r, d) for r in (a, b, c) for d in (D1, D2, D3)} - {title(a, D3)}
    assert wide.keys() == read_whole | {title(side, D2)}
    assert {chunks.count("<") for chunks in wide.values()} == {3}
    assert (await same([b])).keys() == {title(b, d) for d in (D1, D2, D3)}
    await env.sql(
        "UPDATE data.copy_positions SET state = 'scanning' WHERE channel_id = :c", c=c.channel_id
    )
    await mark(env, "delete", b.channel_id, D3)
    lease = await lease_of(env)
    await env.store().cannot_read(lease, side.channel_id, side.key, "missing_access")
    await env.store().release(lease)
    hidden = await same(every)
    assert hidden.keys() == {title(a, D1), title(a, D2), title(b, D1), title(b, D2)}


def audience_of(env: CopyEnv, rooms: Sequence[RoomKey]) -> AudienceContext:
    """The audience of a conversation held in the first of `rooms`, who holds all of them."""
    now = datetime.now(UTC)
    return AudienceContext(
        tenant_id=env.tenant,
        asker=person_identity("discord", "g", "asker"),
        place=rooms[0],
        held=frozenset(room_holder(r) for r in rooms),
        at=now,
        generation=1,  # the directory's first generation: this workspace has no publication
        room_readers=(),
        built=time.monotonic(),
    )


async def test_a_room_that_opens_between_the_content_and_the_notice_is_still_told_of(
    env: CopyEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Read committed gives the content query and the final coverage query two snapshots. Room
    B finishes its copy between them (its last day commits on another connection), so the final
    coverage alone says nothing is missing while B's days are in neither the content nor the
    coverage. The answer from before the content query keeps its say: the reader is told part
    of it was still being copied when this read began."""
    a, b = channel(env, "a", D1, D2), channel(env, "b", D1, D2, D3)
    env.world.page_size = 1
    env.world.refused_days[(b.channel_id, D3)] = None
    await env.once()
    await publish(env)
    del env.world.refused_days[(b.channel_id, D3)]
    audience = audience_of(env, [a.holder, b.holder])
    real, calls = read_tool.coverage, 0

    async def second_one_after_b_opens(conn: object) -> Coverage:
        nonlocal calls
        calls += 1
        if calls == 2:
            await env.settle()  # B's last day commits, on its own connections
        return await real(conn)  # type: ignore[arg-type]

    monkeypatch.setattr(read_tool, "coverage", second_one_after_b_opens)
    read = await read_tool.read_demo(env.app, audience)
    assert [r.title for r in read.records] == [title(a, D2), title(a, D1)], "B was not in the read"
    assert read.coverage == Coverage(copying=True)
    assert read.notice() == (COPYING,)
    monkeypatch.setattr(read_tool, "coverage", real)
    again = await read_tool.read_demo(env.app, audience)
    assert len(again.records) == 5 and again.coverage == Coverage()


async def test_an_upgrade_keeps_every_existing_source_under_its_own_strategy(
    data_template: DataTemplate,
) -> None:
    """A database at the step before holds a published Discord source the worker copied, with
    one finished room, one half copied, and a parent held by a refusal; and a chat source. The
    upgrade makes the Discord source `rooms`: read as a person reads, the finished room's days
    and chunks read, the half-copied room's do not, and the held parent's thread does not until
    a complete listing, through the store, brings it back. The chat source is `atomic`. What
    the previous release inserts (no strategy) takes it from its kind; a kind nobody declared,
    and any other pairing, is refused. Over 5 s: it builds a template of its own, since a step
    down and up takes the migration login's grants, which the server shares with every test."""
    prefix = os.environ.get("DAIMON_DATA_TEST_PREFIX", "dt_") + uuid.uuid4().hex[:6] + "_"
    t = await build_template(data_template.server, prefix, data_template.revision)
    db = DataDb(t, t.template)
    use_role_prefix(t.prefix)
    engines: list[AsyncEngine] = []

    def connect() -> tuple[AsyncEngine, AsyncEngine]:
        engines.extend((db.engine(), db.engine(t.migrate_role)))
        return engines[-2], engines[-1]

    try:
        env = await make_copy_env(*connect())
        a, b = channel(env, "a", D1), channel(env, "b", D1)
        parent = channel(env, "general", D1)
        side = thread(env, parent, "side", D2)
        await env.settle()
        await publish(env)
        for engine in engines:
            await engine.dispose()
        await migrate(t, t.template, "downgrade", BEFORE)
        chat = uuid.uuid4()
        async with superuser(t.server, t.template) as su:
            await su.execute(
                text("UPDATE data.copy_positions SET state = 'scanning' WHERE channel_id = :c"),
                {"c": b.channel_id},
            )
            await su.execute(
                text(
                    "UPDATE data.parent_listings SET held_reason = 'refused' WHERE parent_id = :p"
                ),
                {"p": parent.channel_id},
            )
            await su.execute(
                text(
                    "INSERT INTO data.sources (id, tenant_id, kind, connection, publication) "
                    "VALUES (:i, :t, 'chat', 'c', 'published')"
                ),
                {"i": chat, "t": env.tenant},
            )
        await migrate(t, t.template, "upgrade", t.revision)
        app, owner = connect()
        env = replace(env, app=app, owner=owner)
        await main_publishes(app, owner, env.tenant)  # the step down took the directory's mark
        shown = [title(a, D1), title(parent, D1)]
        assert await reads(env, [a, b, parent]) == (
            shown,
            [f"a on {D1}", f"general on {D1}"],
            Coverage(copying=True, cannot=True),
        )
        lease = await lease_of(env)
        await env.store().listed(lease, parent.channel_id, await env.store().db_now())
        await env.store().release(lease)
        assert (await reads(env, [a, b, parent]))[0] == sorted([*shown, title(side, D2)])
        async with superuser(t.server, t.template) as su:
            got = await su.execute(text("SELECT id, readiness FROM data.sources"))
            assert {r[0]: r[1] for r in got} == {env.source: "rooms", chat: "atomic"}
            insert = (
                "INSERT INTO data.sources (id, tenant_id, kind, connection, publication{c}) "
                "VALUES (:i, :t, :k, 'g', 'started'{v}) RETURNING readiness"
            )
            for kind, expected in (("discord", "rooms"), ("chat", "atomic")):
                got = await su.execute(
                    text(insert.format(c="", v="")), {"i": uuid.uuid4(), "t": env.tenant, "k": kind}
                )
                assert got.scalar_one() == expected, "the previous release's insert"
            for kind, readiness in (
                ("mystery", None),
                ("discord", "atomic"),
                ("chat", "rooms"),
                ("mystery", "atomic"),
            ):
                given = ("", "") if readiness is None else (", readiness", f", '{readiness}'")
                with pytest.raises(DBAPIError):  # by an insert, the strategy given or not
                    await su.execute(
                        text(insert.format(c=given[0], v=given[1])),
                        {"i": uuid.uuid4(), "t": env.tenant, "k": kind},
                    )
            for change in ("kind = 'mystery'", "kind = 'discord'", "readiness = 'rooms'"):
                with pytest.raises(DBAPIError):  # and by an update of a source that exists
                    await su.execute(
                        text(f"UPDATE data.sources SET {change} WHERE id = :i"), {"i": chat}
                    )
    finally:
        for engine in engines:
            await engine.dispose()
        use_role_prefix(data_template.prefix)
        await drop_template(t)


async def test_the_upgrade_stops_on_a_stored_day_that_does_not_name_its_place(
    data_template: DataTemplate,
) -> None:
    """A database at the step before holds a copied room with a day that lost its channel and
    one whose day is not a plain date. The upgrade that denies such days stops instead of
    hiding them, naming how many and whose; once they are gone it runs."""
    name = await clone_database(data_template, f"p{uuid.uuid4().hex[:8]}")
    db = DataDb(data_template, name)
    app, owner = db.engine(), db.engine(data_template.migrate_role)
    try:
        env = await make_copy_env(app, owner)
        channel(env, "a", D1, D2, D3)
        await env.settle()
        await app.dispose()
        await owner.dispose()
        await migrate(data_template, name, "downgrade", str(PLACED.down_revision))
        broken = {
            D1.isoformat(): "payload - 'channel'",
            D2.isoformat(): 'payload || \'{"day": "x"}\'',
        }
        async with superuser(data_template.server, name) as su:
            for day, payload in broken.items():
                await su.execute(
                    text(f"UPDATE data.records SET payload = {payload} WHERE payload->>'day' = :d"),
                    {"d": day},
                )
            with pytest.raises(
                RuntimeError, match=f"source {env.source} .* has 2 stored days"
            ) as stopped:
                await migrate(data_template, name, "upgrade", data_template.revision)
            # Row security hides the days from the logins the operator otherwise uses.
            assert "as a database superuser" in str(stopped.value)
            assert (
                "Nobody can read it until you publish it again, and then each room only once its "
                f"own copy is done: `daimon sources publish --guild {GUILD}`."
            ) in str(stopped.value)
            await su.execute(
                text(
                    "DELETE FROM data.records WHERE NOT payload ? 'channel' OR payload->>'day' = 'x'"
                )
            )
            await migrate(data_template, name, "upgrade", data_template.revision)
            version = await su.execute(text("SELECT version_num FROM alembic_version"))
            assert version.scalar() == data_template.revision
    finally:
        await app.dispose()
        await owner.dispose()
        await drop_database(data_template, name)
