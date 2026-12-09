"""The Discord copy, through the real store, `DiscordRun` and Discord's fixed address, against
the stand-in: the oracle of what Discord answers and nothing more.

Each test replays one of `formal/data_copy`'s counterexamples or a kill at a model step. Runs
are held or killed at the named boundaries, never by sleeping; the schedule's clock is
injected and a lease lapses by SQL. Discord's own clock (an archive time) is the real one, as
the database's is. After each, the store equals what a reader of the stand-in sees now.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Mapping
from datetime import UTC, date, datetime, time, timedelta

import pytest
import pytest_asyncio
from daimon.core.ids import discord_room
from daimon.data.connectors.discord import NoAccess, Refused, planning_client
from daimon.data.connectors.discord.wire import Message
from daimon.data.copy import NEW_EVERY
from daimon.data.sources import commands
from daimon.data.sources.commands import Place
from daimon.testing.copy_env import SETTINGS, TOKEN, Killed
from daimon.testing.data_world import DataDb
from daimon.testing.discord_copy import END, At, DiscordEnv, discord_env
from daimon.testing.discord_standin import (
    GUILD,
    OLD_THREAD,
    Extra,
    WorldServer,
    day_of_id,
    snowflake,
)

ROOM = "201"  # #team: a text channel the bot reads
GENERAL = "202"  # #general: it holds the archived thread


@pytest_asyncio.fixture
async def env(data_db: DataDb) -> AsyncIterator[DiscordEnv]:
    async with discord_env(data_db) as env:
        yield env


def a_message(server: WorldServer, cid: str, nth_day: int = 0) -> tuple[str, date]:
    days = sorted({day_of_id(m.id) for m in server.messages[cid]})
    m = next(m for m in server.messages[cid] if day_of_id(m.id) == days[nth_day])
    return m.id, days[nth_day]


def thread_of(env: DiscordEnv, nth: int = 0) -> str:
    return [t.id for ts in env.server.archived.values() for t in ts][nth]


def room_is(suffix: str) -> Callable[[Mapping[str, object]], bool]:
    def when(info: Mapping[str, object]) -> bool:
        return str(info.get("room", "")).endswith(suffix)

    return when


async def test_a_clean_copy_equals_the_stand_in(env: DiscordEnv) -> None:
    """Mentions by name, files by name and link, and only kept message types."""
    at = END - timedelta(hours=5)
    env.server.add_message(
        ROOM, at, "see <@1002>", extra=Extra(mentions=("bob",), files=("plan.pdf",))
    )
    env.server.add_message(ROOM, at + timedelta(minutes=1), "joined", extra=Extra(type=7))
    await env.until_done()
    stored = await env.stored()
    assert stored == env.server.expected()
    day = stored[f"{discord_room(GUILD, ROOM)}@{at.date().isoformat()}"]
    assert "see @bob [file: plan.pdf] https://discord.com/channels/" in day
    assert "joined" not in day and "cdn.discordapp.com" not in day
    assert (await env.debts()).none()


async def test_found_threads_survive_a_kill_around_the_listing_mark(env: DiscordEnv) -> None:
    """ThreadNeverLost (MarkFirst): killed after the listing wrote its mark and before any
    found thread was read, the threads are still pending."""
    archived = {t.id for ts in env.server.archived.values() for t in ts}
    kill = At("request", kill=True, when=lambda i: str(i["room"]).rsplit("/", 1)[-1] in archived)
    with pytest.raises(Killed):
        await env.once(env.worker("A", pause=kill))
    assert await env.value(
        "SELECT bool_and(full_listed) FROM data.parent_listings WHERE source_id = :s"
    )
    assert (await env.debts()).pending > 0
    await env.until_done()
    assert await env.stored() == env.server.expected()


async def test_absence_from_a_listing_deletes_nothing(env: DiscordEnv) -> None:
    """NoDeleteWithoutEvidence (AbsenceDeletes): a copied archived thread missing from the
    next listing keeps its days."""
    await env.until_done()
    tid = thread_of(env)
    held = {k for k in await env.stored() if f"/{tid}@" in k}
    assert held
    env.server.unlisted.add(tid)
    env.clock.advance(timedelta(days=1, minutes=1))
    await env.until_done()
    assert held <= set(await env.stored())


async def test_a_deleted_thread_refused_keeps_its_mark_and_holds(env: DiscordEnv) -> None:
    """GoneRefused, DeletedThreadHidden: a 403 to the check of a deleted thread is no answer:
    the mark stays, refused, and the run holds. A 200 reads the thread again, then consumes
    it; 10003 deletes the days."""
    await env.until_done()
    tid = thread_of(env)
    days = {k for k in await env.stored() if f"/{tid}@" in k}
    assert days
    env.server.fail[tid] = 403
    await env.mark(tid, "thread_gone")
    assert await env.until_done() == ["held"]
    assert await env.marks() == [(tid, "thread_gone", True)]
    assert days <= set(await env.stored())
    later = await env.value("SELECT continue_at FROM data.source_work WHERE source_id = :s")
    assert isinstance(later, datetime) and later >= env.clock.now() + NEW_EVERY
    del env.server.fail[tid]
    last = max(env.server.messages[tid], key=lambda m: int(m.id))
    env.server.edit(tid, last.id, "changed while the bot could not see it")
    env.clock.at = later
    assert await env.until_done() == ["done"]
    assert await env.marks() == [] and days <= set(await env.stored())
    assert await env.stored() == env.server.expected()
    env.server.fail[tid] = 10003
    await env.mark(tid, "thread_gone")
    await env.until_done()
    assert not days & set(await env.stored()) and await env.marks() == []


def _new_day_in_archived_thread(env: DiscordEnv) -> str:
    """The copied archived thread gains a message on a new day and is archived again now, by
    the stand-in's archive clock (Discord's)."""
    new_day = END + timedelta(days=1, hours=2)
    env.server.add_message(OLD_THREAD, new_day, "after the thread came back")
    env.server.rearchive(OLD_THREAD)
    return f"/{OLD_THREAD}@{new_day.date().isoformat()}"


async def test_a_known_thread_archived_again_with_a_new_day_is_read_again(
    env: DiscordEnv,
) -> None:
    """NoHistorySkipped (KnownSkipped): the daily listing finds a copied thread whose head
    moved since its scan; it is pending again and its new day copied."""
    await env.until_done()
    new = _new_day_in_archived_thread(env)
    env.clock.advance(timedelta(days=1, minutes=1))
    await env.until_done()
    assert any(k.endswith(new) for k in await env.stored())
    assert await env.stored() == env.server.expected()


async def test_a_refused_listing_holds_until_it_is_listed_again(env: DiscordEnv) -> None:
    """ListRefused and GlobalMark: #general's daily listing is refused while its archived
    thread has a new day; then #general drops out of the readable rooms while another daily
    tick lists every other parent. Its own mark, debt and reason stay throughout; readable
    again, it is listed from its own mark and the new day copied."""
    await env.until_done()
    new = _new_day_in_archived_thread(env)
    before = await env.parent(GENERAL)
    assert before is not None
    env.server.refuse_listing.add(GENERAL)
    env.clock.advance(timedelta(days=1, minutes=1))
    assert "held" in await env.until_done()
    row = await env.parent(GENERAL)
    assert row is not None
    assert (row.listed_through, row.due, row.held_reason) == (
        before.listed_through,
        True,
        "refused",
    )
    assert not any(k.endswith(new) for k in await env.stored())
    env.server.refuse_listing.clear()
    env.server.hide_from_bot(GENERAL)
    env.clock.advance(timedelta(days=1, minutes=1))
    await env.until_done()
    other = await env.parent(ROOM)
    assert other is not None and other.listed_through is not None
    assert before.listed_through is not None and other.listed_through > before.listed_through
    row = await env.parent(GENERAL)
    assert row is not None
    assert (row.listed_through, row.due, row.held_reason) == (
        before.listed_through,
        True,
        "not_readable",
    )
    env.server.show_to_bot(GENERAL)
    env.clock.advance(NEW_EVERY)
    await env.until_done()
    row = await env.parent(GENERAL)
    assert row is not None and row.listed_through is not None
    assert row.listed_through > before.listed_through and not row.due and not row.held_reason
    assert await env.stored() == env.server.expected()
    assert (await env.debts()).none()


async def test_a_parent_readable_only_later_is_listed_in_full(env: DiscordEnv) -> None:
    """NewFromMark: a forum first readable after the first copy owes a full listing (never
    "listed through now"). Killed before it completes, it still owes it; the full listing
    then finds its post archived long before."""
    env.server.add_forum("250", "ideas")
    old = END - timedelta(days=20)
    env.server.add_archived_thread("250", "350", "old-idea", old, [(old, "an old idea")])
    await env.until_done()
    assert await env.parent("250") is None
    env.server.show_to_bot("250")
    env.clock.advance(NEW_EVERY)
    kill = At("listing_done", kill=True, when=lambda i: i["parent"] == "250")
    await env.lapse()
    with pytest.raises(Killed):
        await env.once(env.worker("A", pause=kill))
    row = await env.parent("250")
    assert row is not None and not row.full_listed and row.listed_through is None
    assert not (await env.debts()).none()
    await env.until_done()
    row = await env.parent("250")
    assert row is not None and row.full_listed
    assert any("/350@" in k for k in await env.stored())
    assert await env.stored() == env.server.expected()


async def test_forum_posts_are_held_by_the_forum(env: DiscordEnv) -> None:
    """A forum's and a media channel's posts are copied as threads held by the channel; the
    channels have no days of their own."""
    for cid, name, media in (("260", "ideas", False), ("261", "gallery", True)):
        env.server.add_forum(cid, name, media=media, hidden=False)
        env.server.add_thread(cid, f"36{cid[-1]}", f"post-{name}")
        env.server.add_message(f"36{cid[-1]}", END - timedelta(hours=3), f"a {name} post")
    await env.until_done()
    stored = await env.stored()
    assert stored == env.server.expected()
    for cid in ("260", "261"):
        posts = [k for k in stored if k.startswith(discord_room(GUILD, cid) + "/")]
        assert posts and not [k for k in stored if k.startswith(discord_room(GUILD, cid) + "@")]
    holders = await env.value(
        "SELECT string_agg(DISTINCT a.clauses::text, ' ') FROM data.records r "
        "JOIN data.access_exprs a ON a.id = r.acl WHERE r.source_id = :s "
        "AND r.payload->>'room' LIKE :k",
        k=f"{discord_room(GUILD, '260')}/%",
    )
    assert isinstance(holders, str) and discord_room(GUILD, "260") in holders
    assert "/36" not in holders


async def test_a_refused_rewalk_day_is_marked_and_read_once_discord_answers(
    env: DiscordEnv,
) -> None:
    """RefusedDay: an edit the chat process missed (no mark, the head unchanged) on a day the
    daily re-check reads; that read answers 403. The day gets a refused mark in the write that
    moves the re-check past it, and stays owed until Discord answers."""
    await env.until_done()
    mid, day = a_message(env.server, ROOM, 2)
    env.server.edit(ROOM, mid, "edited while the chat process was down")
    env.server.refuse_messages.add(ROOM)
    env.clock.advance(timedelta(days=1, minutes=1))
    assert await env.until_done() == ["held"]
    assert await env.value("SELECT rewalk_room IS NULL FROM data.source_work WHERE source_id = :s")
    refused = await env.marks()
    assert refused and set(refused) == {(ROOM, "edit", True)}
    assert day in {m.day for m in (await env.debts()).marks}
    env.clock.advance(NEW_EVERY + timedelta(minutes=1))
    assert await env.until_done() == ["held"]
    assert await env.marks() == refused
    env.server.refuse_messages.clear()
    env.clock.advance(NEW_EVERY + timedelta(minutes=1))
    assert await env.until_done() == ["done"]
    assert await env.marks() == [] and await env.stored() == env.server.expected()


async def test_a_refused_room_writes_and_deletes_nothing(env: DiscordEnv) -> None:
    """A room whose messages Discord refuses, its source unread or copied: no day is written
    or deleted, and only the refusal is recorded (a refused mark at the day it was to read)."""
    env.server.refuse_messages.add(ROOM)
    assert "held" in await env.until_done()
    assert not [k for k in await env.stored() if k.startswith(discord_room(GUILD, ROOM) + "@")]
    assert [(c, k, r) for c, k, r in await env.marks() if c == ROOM] == [(ROOM, "edit", True)]
    env.server.refuse_messages.clear()
    env.clock.advance(NEW_EVERY + timedelta(minutes=1))
    await env.until_done()
    kept = await env.stored()
    assert kept == env.server.expected()
    env.server.add_message(ROOM, END + timedelta(hours=1, minutes=30), "a new line")
    env.server.refuse_messages.add(ROOM)
    env.clock.advance(NEW_EVERY + timedelta(minutes=1))
    assert "held" in await env.until_done()
    assert await env.stored() == kept


@pytest.mark.parametrize(
    "body",
    [("text/html", b"<html>403 Forbidden</html>"), ("application/json", b'{"message": "no"}')],
    ids=["html", "json-no-code"],
)
async def test_a_refusal_without_a_no_access_code_keeps_the_first_copy_owed(
    env: DiscordEnv, body: tuple[str, bytes]
) -> None:
    """Only a 403 whose body says 50001 or 50013 is no access; any other 403 is an ordinary
    refusal, and the first copy stays owed."""
    client = planning_client(env.store(), env.tenant, TOKEN, transport=env.transport)
    env.server.refuse_messages.add(ROOM)
    path = f"/channels/{ROOM}/messages"
    try:
        with pytest.raises(NoAccess):
            _ = await client.fetch_all(path, Message)
        env.server.refusal_body = body
        with pytest.raises(Refused) as refused:
            _ = await client.fetch_all(path, Message)
        assert not isinstance(refused.value, NoAccess)
    finally:
        await client.aclose()
    assert "held" in await env.until_done()
    assert (await env.debts()).first_copy


async def test_skip_by_last_message_asks_only_changed_rooms(env: DiscordEnv) -> None:
    """The pass for new messages reads only rooms whose last message moved."""
    await env.until_done()
    env.server.log.clear()
    env.server.add_message(ROOM, END + timedelta(hours=1, minutes=5), "one more")
    env.clock.advance(NEW_EVERY + timedelta(minutes=1))
    await env.until_done()
    read = {r for _t, r, _c in env.server.log if r.startswith("messages:")}
    assert read == {f"messages:{ROOM}"}
    assert await env.stored() == env.server.expected()


async def test_a_parent_missing_from_the_list_is_kept_unless_gone(env: DiscordEnv) -> None:
    """A parent that owes a listing and is missing from the rooms is asked for by id: hidden
    (403) keeps its days and its debt as not readable; deleted (10003) removes its days and
    its listing row."""
    await env.until_done()
    general = [k for k in await env.stored() if k.startswith(discord_room(GUILD, GENERAL))]
    assert general
    env.server.hide_from_bot(GENERAL)
    env.clock.advance(timedelta(days=1, minutes=1))
    assert "held" in await env.until_done()
    row = await env.parent(GENERAL)
    assert row is not None and row.held_reason == "not_readable"
    assert set(general) <= set(await env.stored())
    env.server.delete_channel(GENERAL)
    env.server.delete_channel(OLD_THREAD)
    env.clock.advance(NEW_EVERY + timedelta(minutes=1))
    await env.until_done()
    assert await env.parent(GENERAL) is None
    assert not [k for k in await env.stored() if k.startswith(discord_room(GUILD, GENERAL))]
    assert (await env.debts()).none()


async def test_the_listing_mark_uses_database_time_at_listing_start(env: DiscordEnv) -> None:
    """The worker's clock runs ahead of the database's. During #general's daily listing, after
    its page was answered, its thread gains a message and is archived again. The mark is the
    database's clock read just before that listing's first request, so the next listing finds
    the thread; the worker's clock would skip it."""
    env.clock.at = datetime.now(UTC) + timedelta(minutes=9)
    await env.until_done()
    seen = await _daily(env, "while being listed")
    row = await env.parent(GENERAL)
    assert row is not None and row.listed_through == seen["started"]
    assert not await _copied(env, "while being listed")
    await _daily(env)
    assert await _copied(env, "while being listed")
    assert await env.stored() == env.server.expected()


async def test_a_thread_archived_by_a_clock_behind_the_databases_is_still_found(
    env: DiscordEnv,
) -> None:
    """NoMargin: Discord's archive clock is 3 minutes behind the database's. During the daily
    listing the copied thread gains a day and is archived again, stamped before the listing's
    start; the next listing asks back to the mark less the margin and finds it."""
    env.clock.at = datetime.now(UTC)
    env.server.archive_behind = timedelta(minutes=3)
    await env.until_done()
    seen = await _daily(env, "archived behind")
    row = await env.parent(GENERAL)
    assert row is not None
    assert seen["archived"] < seen["started"] == row.listed_through
    assert not await _copied(env, "archived behind")
    await _daily(env)
    assert await _copied(env, "archived behind")
    assert await env.stored() == env.server.expected()


async def _daily(env: DiscordEnv, words: str | None = None) -> dict[str, datetime]:
    """One run of the daily listing and re-check, made due by SQL. With `words`, at
    #general's listing's end its thread gains them on a new day and is archived again."""
    seen: dict[str, datetime] = {}

    async def archive(info: Mapping[str, object]) -> None:
        started = info["started"]
        assert isinstance(started, datetime) and words is not None
        seen["started"] = started
        env.server.add_message(OLD_THREAD, END + timedelta(days=1, hours=2), words)
        env.server.rearchive(OLD_THREAD)
        seen["archived"] = env.server.archive_now()

    hold = At("listing_done", when=lambda i: i["parent"] == GENERAL, then=archive)
    hold.go.set()
    await env.lapse()
    await env.sql(
        "UPDATE data.source_work SET rewalk_due_at = :t WHERE source_id = :s",
        t=env.clock.now() - timedelta(minutes=1),
    )
    worker = env.worker("W") if words is None else env.worker("W", pause=hold)
    assert await env.once(worker) == "done"
    return seen


async def _copied(env: DiscordEnv, words: str) -> bool:
    return any(words in body for body in (await env.stored()).values())


async def test_more_than_a_page_archived_at_one_instant_stops_without_moving_the_mark(
    env: DiscordEnv,
) -> None:
    """Discord pages the archived listing by time: 101 threads archived at one instant cannot
    be paged past. The listing stops there; #general's mark stays empty with `paging_stuck`,
    and the status names the room and why, before and after a restart. Each run is killed at
    its first found thread's read."""
    at = END - timedelta(days=2)
    for i in range(101):
        env.server.add_archived_thread(GENERAL, str(400 + i), f"t{i}", at)
    for restart in (0, 1):
        kill = At(
            "request", kill=True, when=lambda i: str(i["room"]).rsplit("/", 1)[-1].startswith("4")
        )
        await env.lapse()
        with pytest.raises(Killed):
            await env.once(env.worker(f"w{restart}", pause=kill))
        pages = [r for _t, r, _c in env.server.log if r == f"archived:{GENERAL}"]
        assert len(pages) == 2 * (1 + restart), "the second page repeats the first instant"
        row = await env.parent(GENERAL)
        assert row is not None
        assert (row.full_listed, row.listed_through, row.held_reason) == (
            False,
            None,
            "paging_stuck",
        )
        owed = await env.debts()
        assert owed.pending == 100 and owed.first_copy
        p = Place(env.tenant, GUILD, env.clock.now())
        said = commands.status_text(p, await commands.status(SETTINGS, p, env.app))
        assert said == [
            f"Server {GUILD}: copying, not yet readable. The first copy is running. Part of it "
            "is waiting on Discord.",
            "  #general: more than 100 of its threads were archived at the same moment, and "
            "Discord's paging cannot get past them. Its older archived threads are not copied.",
        ]


async def test_a_thread_deleted_between_answer_and_commit(env: DiscordEnv) -> None:
    """A thread-deleted event while its scan holds Discord's answer: the scan commits, then
    the mark removes every day of the thread."""
    tid = thread_of(env)
    hold = At("commit", when=room_is(f"/{tid}"))
    task = asyncio.create_task(env.once(env.worker("A", pause=hold)))
    await hold.reached.wait()
    env.server.delete_channel(tid)
    await env.mark(tid, "thread_gone")
    hold.go.set()
    _ = await task
    await env.until_done()
    assert not [k for k in await env.stored() if f"/{tid}@" in k]
    assert await env.stored() == env.server.expected()


async def test_a_delete_mid_copy_is_reread(env: DiscordEnv) -> None:
    """A message deleted while the first copy holds its day: the delete mark reads it again."""
    mid, day = a_message(env.server, ROOM, 2)
    hold = At("commit", when=lambda i: room_is(f":{ROOM}")(i) and i["day"] == day)
    task = asyncio.create_task(env.once(env.worker("A", pause=hold)))
    await hold.reached.wait()
    env.server.delete_message(ROOM, mid)
    await env.mark(ROOM, "delete", day)
    hold.go.set()
    _ = await task
    await env.until_done()
    assert await env.stored() == env.server.expected()


async def test_an_empty_scan_keeps_a_mark_that_landed_while_it_asked(env: DiscordEnv) -> None:
    """A scan whose answer holds nothing commits under the number taken before it asked: a
    message posted and marked on that day while the request was out is read again."""
    await env.until_done()
    day = max(day_of_id(m.id) for m in env.server.messages[ROOM])
    for m in [m for m in env.server.messages[ROOM] if day_of_id(m.id) == day]:
        env.server.delete_message(ROOM, m.id)
    env.server.last_id[ROOM] = str(snowflake(END + timedelta(hours=1), 0))

    async def post_and_mark(info: Mapping[str, object]) -> None:
        del info
        env.server.add_message(ROOM, datetime.combine(day, time(12), UTC), "while it asked")
        await env.mark(ROOM, "edit", day)

    hold = At("response", when=room_is(f":{ROOM}"), then=post_and_mark)
    hold.go.set()
    env.clock.advance(NEW_EVERY)
    assert await env.once(env.worker("A", pause=hold)) == "done"
    await env.until_done()
    assert await env.stored() == env.server.expected()


async def test_a_page_that_does_not_advance_is_refused(env: DiscordEnv) -> None:
    for i in range(150):
        env.server.add_message(ROOM, END - timedelta(hours=2, seconds=-i), f"m {i}")
    env.server.repeat_page.add(ROOM)
    assert await env.once() == "refused_page"
    later = await env.value("SELECT continue_at FROM data.source_work WHERE source_id = :s")
    assert isinstance(later, datetime) and later > env.clock.now()
