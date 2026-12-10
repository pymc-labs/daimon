"""The Discord copy, through the real store, `DiscordRun` and Discord's fixed address, against
the stand-in: the oracle of what Discord answers and nothing more.

Each test replays one of `formal/data_copy`'s counterexamples or a kill at a model step. Runs
are held or killed at the named boundaries, never by sleeping; the schedule's clock is
injected and a lease lapses by SQL. Discord's own clock (an archive time) is the real one, as
the database's is. After each, the store equals what a reader of the stand-in sees now.

Each test names the refusal it means. Each runs on a narrow world, #team and #general with
their threads (or less); the whole world is copied once, by the sources' start test.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Mapping
from datetime import UTC, date, datetime, time, timedelta

import httpx
import pytest
import pytest_asyncio
from daimon.core.errors import DaimonError
from daimon.core.ids import discord_room
from daimon.data.connectors.discord import (
    Gone,
    Malformed,
    Missing,
    NoAccess,
    Refused,
    parsed,
    refusal,
)
from daimon.data.connectors.discord.wire import Message
from daimon.data.copy import NEW_EVERY, REWALK_DAYS, SWEEP_GAP, day_id, remove_days
from daimon.data.sources import commands
from daimon.data.sources.commands import Place
from daimon.testing.copy_env import SETTINGS, Killed
from daimon.testing.data_world import DataDb
from daimon.testing.discord_copy import END, At, DiscordEnv, discord_env
from daimon.testing.discord_standin import (
    GENERIC_403,
    GUILD,
    HTML_403,
    MALFORMED,
    MISSING_ACCESS,
    MISSING_PERMISSIONS,
    NO_CODE_403,
    NOT_FOUND,
    OLD_THREAD,
    UNKNOWN_CHANNEL,
    Answer,
    Extra,
    WorldServer,
    day_of_id,
    snowflake,
)
from pydantic import TypeAdapter

ROOM = "201"  # #team: a text channel the bot reads
GENERAL = "202"  # #general: it holds the archived thread
NARROW = (ROOM, GENERAL)


@pytest_asyncio.fixture
async def env(data_db: DataDb) -> AsyncIterator[DiscordEnv]:
    """#team and #general, with their threads."""
    async with discord_env(data_db, rooms=NARROW) as env:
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
    """GoneRefused, DeletedThreadHidden: a refused check of a deleted thread is no answer: the
    mark stays, refused, and the run holds. A 200 reads the thread again, then consumes it."""
    await env.until_done()
    tid = thread_of(env)
    days = {k for k in await env.stored() if f"/{tid}@" in k}
    assert days
    env.server.answers[tid] = GENERIC_403
    await env.mark(tid, "thread_gone")
    assert await env.until_done() == ["held"]
    assert await env.marks() == [(tid, "thread_gone", True)]
    assert days <= set(await env.stored())
    later = await env.value("SELECT continue_at FROM data.source_work WHERE source_id = :s")
    assert isinstance(later, datetime) and later >= env.clock.now() + NEW_EVERY
    del env.server.answers[tid]
    last = max(env.server.messages[tid], key=lambda m: int(m.id))
    env.server.edit(tid, last.id, "changed while the bot could not see it")
    env.clock.at = later
    assert await env.until_done() == ["done"]
    assert await env.marks() == [] and days <= set(await env.stored())
    assert await env.stored() == env.server.expected()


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


@pytest.mark.parametrize(
    ("route", "answer", "end", "stopped"),
    [
        ("guild", MISSING_ACCESS, "held", "missing_access"),
        ("member", MISSING_ACCESS, "held", "missing_access"),
        ("channels", MISSING_PERMISSIONS, "held", "missing_permissions"),
        ("channels", GENERIC_403, "continue", None),
        ("threads", MALFORMED, "continue", None),
    ],
)
async def test_a_server_wide_refusal_stops_the_whole_source(
    env: DiscordEnv, route: str, answer: Answer, end: str, stopped: str | None
) -> None:
    """The server, the bot's own member, the channel list and the active threads speak for
    every room. No access stops the source; any other refusal, an answer that lacks what the
    question asked included, holds the run. Either way nothing is copied or
    discharged, and the copy runs once Discord answers, which lifts the stop."""
    env.server.answers[route] = answer
    assert await env.once() == end
    owed = await env.debts()
    assert (owed.server_cannot_read, owed.first_copy) == (stopped, True)
    assert await env.stored() == {}
    del env.server.answers[route]
    env.clock.advance(NEW_EVERY)
    await env.until_done()
    assert (await env.debts()).server_cannot_read is None
    assert await env.stored() == env.server.expected()


@pytest.mark.parametrize(
    ("answer", "end", "stopped"),
    [(MISSING_ACCESS, "held", "missing_access"), (MALFORMED, "continue", None)],
)
async def test_the_bots_own_member_refused_just_before_the_end_keeps_the_first_copy(
    env: DiscordEnv, answer: Answer, end: str, stopped: str | None
) -> None:
    """The bot's own member is asked again before a room's no-access answer is taken as the
    room's own: no access then stops the source, an answer without the member holds the run,
    and the first copy stays owed; answered, it ends."""
    env.server.answers[f"messages:{GENERAL}"] = MISSING_ACCESS

    async def refuse(info: Mapping[str, object]) -> None:
        del info
        env.server.answers["member"] = answer

    hold = At("inventory", then=refuse)
    hold.go.set()
    assert await env.once(env.worker("A", pause=hold)) == end
    owed = await env.debts()
    assert (owed.server_cannot_read, owed.first_copy) == (stopped, True)
    del env.server.answers["member"], env.server.answers[f"messages:{GENERAL}"]
    env.clock.advance(NEW_EVERY)
    await env.until_done()
    assert (await env.debts()).first_copy is False


async def test_a_room_that_leaves_the_listing_keeps_the_first_copy_owed(env: DiscordEnv) -> None:
    """A room the first copy recorded, refused, then gone from the listing (its overwrite
    denies the bot): it is asked for by its id and keeps the first copy owed until it is
    read."""
    env.server.answers[f"messages:{GENERAL}"] = GENERIC_403
    assert await env.once() == "held"
    del env.server.answers[f"messages:{GENERAL}"]
    env.server.hide_from_bot(GENERAL, GENERIC_403)
    env.clock.advance(NEW_EVERY)
    await env.until_done()
    assert (await env.debts()).first_copy
    env.server.show_to_bot(GENERAL)
    env.clock.advance(NEW_EVERY)
    await env.until_done()
    assert (await env.debts()).first_copy is False
    assert await env.stored() == env.server.expected()


async def test_a_room_whose_newest_message_moved_after_its_scan_is_read_again(
    env: DiscordEnv,
) -> None:
    """#team is scanned while #general is refused; a message lands in #team. The next run's
    first copy finds #team short of its listed newest message and reads it again before it
    ends, the pass for new messages not yet due."""
    env.server.answers[f"messages:{GENERAL}"] = GENERIC_403
    assert await env.once() == "held"
    del env.server.answers[f"messages:{GENERAL}"]
    env.server.add_message(ROOM, END + timedelta(hours=1), "after its scan")
    env.clock.advance(NEW_EVERY + timedelta(minutes=1))
    assert await env.once() == "done"
    assert (await env.debts()).first_copy is False
    assert await env.stored() == env.server.expected()


async def test_a_scan_records_the_newest_message_it_read(env: DiscordEnv) -> None:
    """A message posted after the listing and before the scan: the scan's last write records
    that message as the room's newest, never the listing's."""
    posted: list[str] = []

    async def post(info: Mapping[str, object]) -> None:
        del info
        posted.append(env.server.add_message(ROOM, END + timedelta(hours=1), "after the list"))

    hold = At("inventory", then=post)
    hold.go.set()
    _ = await env.once(env.worker("A", pause=hold))
    head = await env.value(
        "SELECT scanned_head FROM data.copy_positions WHERE source_id = :s AND channel_id = :c",
        c=ROOM,
    )
    assert head == posted[0]


async def test_a_deleted_newest_message_lets_the_first_copy_end_in_one_run(
    env: DiscordEnv,
) -> None:
    """#team's newest message is deleted before the first copy; Discord still lists its id as
    the channel's newest. The scan reads #team to its end after the listing, so it reached
    that head: the first copy ends in one run."""
    newest = max(env.server.messages[ROOM], key=lambda m: int(m.id))
    env.server.delete_message(ROOM, newest.id)
    assert await env.once() == "done"
    assert (await env.debts()).first_copy is False
    assert await env.stored() == env.server.expected()


async def test_a_found_thread_active_again_with_its_newest_deleted_is_read_once(
    env: DiscordEnv,
) -> None:
    """A found thread whose read was refused is active again, its newest message deleted, so
    this run's inventory lists a newer head than its listing saw. Read to its end, it reached
    that head: the next pass for new messages does not read it again."""
    env.server.answers[f"messages:{OLD_THREAD}"] = GENERIC_403
    assert await env.once() == "held"
    del env.server.answers[f"messages:{OLD_THREAD}"]
    env.server.unarchive(OLD_THREAD)
    newest = env.server.add_message(OLD_THREAD, END + timedelta(hours=1), "then deleted")
    env.server.delete_message(OLD_THREAD, newest)
    env.clock.advance(NEW_EVERY + timedelta(minutes=1))
    assert await env.once() == "done"
    env.server.log.clear()
    env.clock.advance(NEW_EVERY + timedelta(minutes=1))
    assert await env.once() == "done"
    assert f"messages:{OLD_THREAD}" not in {r for _t, r, _c in env.server.log}
    assert await env.stored() == env.server.expected()


async def test_the_pass_for_new_messages_reads_a_room_once_a_run(env: DiscordEnv) -> None:
    """A message lands in #team after the pass's listing: the pass reads #team once, through
    that message, and ends, though the newest message it read is not the one it listed."""
    await env.until_done()
    env.server.add_message(ROOM, END + timedelta(hours=1), "new")

    async def post(info: Mapping[str, object]) -> None:
        del info
        env.server.add_message(ROOM, END + timedelta(hours=2), "after the list")

    hold = At("inventory", then=post)
    hold.go.set()
    env.clock.advance(NEW_EVERY + timedelta(minutes=1))
    assert await env.once(env.worker("A", pause=hold)) == "done"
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
    env.server.answers[f"archived:{GENERAL}"] = GENERIC_403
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
    del env.server.answers[f"archived:{GENERAL}"]
    env.server.hide_from_bot(GENERAL, GENERIC_403)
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


async def test_a_forum_whose_listing_was_refused_is_never_read_as_a_room(
    env: DiscordEnv,
) -> None:
    """No access to a forum's archived posts leaves its listing owed; the bot then loses the
    server just before the first copy ends. Once both are answered the forum is listed, never
    asked for messages (it has none), and nothing says the bot cannot read it."""
    env.server.add_forum("260", "ideas", hidden=False)
    env.server.add_archived_thread(
        "260", "360", "post", END - timedelta(days=1), [(END - timedelta(days=2), "a post")]
    )
    env.server.answers["archived:260"] = MISSING_ACCESS

    async def lose(info: Mapping[str, object]) -> None:
        del info
        env.server.answers["member"] = MISSING_ACCESS

    hold = At("inventory", then=lose)
    hold.go.set()
    assert await env.once(env.worker("A", pause=hold)) == "held"
    del env.server.answers["member"], env.server.answers["archived:260"]
    env.clock.advance(NEW_EVERY)
    await env.until_done()
    owed = await env.debts()
    assert "260" not in {c.channel_id for c in owed.cannot_read}
    assert not [r for _t, r, _c in env.server.log if r == "messages:260"]
    assert await env.stored() == env.server.expected()


async def test_a_hidden_forum_checked_by_id_is_never_read_as_a_room(env: DiscordEnv) -> None:
    """A forum copied once is hidden from the bot, so its next listing asks for it by id and
    hears no access: its listing stays owed. Deleted as a whole room in the same run, whose
    walk's end asks for it first, it is asked for once in that run. Shown again, it is listed,
    never asked for messages (it has none), and nothing says the bot cannot read it."""
    env.server.add_forum("260", "ideas", hidden=False)
    env.server.add_archived_thread(
        "260", "360", "post", END - timedelta(days=1), [(END - timedelta(days=2), "a post")]
    )
    await env.until_done()
    env.server.hide_from_bot("260", MISSING_ACCESS)
    await env.mark("260", "room_delete")
    env.clock.advance(timedelta(days=1, minutes=1))
    env.server.log.clear()
    await env.once()
    assert [r for _t, r, _c in env.server.log].count("channel:260") == 1
    await env.until_done()
    env.server.show_to_bot("260")
    env.clock.advance(NEW_EVERY)
    await env.until_done()
    owed = await env.debts()
    assert "260" not in {c.channel_id for c in owed.cannot_read}
    assert not [r for _t, r, _c in env.server.log if r == "messages:260"]
    assert await env.stored() == env.server.expected()


async def test_a_refused_rewalk_day_is_marked_and_read_once_discord_answers(
    env: DiscordEnv,
) -> None:
    """RefusedDay: an edit the chat process missed (no mark, the head unchanged) on a day the
    daily re-check reads; the room's reads answer 403. The first day refused gets a refused mark
    in the write that moves the re-check past it, and stays owed until Discord answers; the
    room's other days wait for the next re-check, which reads the edit."""
    await env.until_done()
    mid, day = a_message(env.server, ROOM, 2)
    env.server.edit(ROOM, mid, "edited while the chat process was down")
    env.server.answers[f"messages:{ROOM}"] = GENERIC_403
    env.clock.advance(timedelta(days=1, minutes=1))
    assert await env.until_done() == ["held"]
    assert await env.value("SELECT rewalk_room IS NULL FROM data.source_work WHERE source_id = :s")
    refused = await env.marks()
    assert refused and set(refused) == {(ROOM, "edit", True)}
    first = env.clock.at.date() - timedelta(days=REWALK_DAYS)  # the re-check's first day
    assert [m.day for m in (await env.debts()).marks] == [first] and first < day
    env.clock.advance(NEW_EVERY + timedelta(minutes=1))
    assert await env.until_done() == ["held"]
    assert await env.marks() == refused
    del env.server.answers[f"messages:{ROOM}"]
    env.clock.advance(timedelta(days=1, minutes=1))
    assert await env.until_done() == ["done"]
    assert await env.marks() == [] and await env.stored() == env.server.expected()


async def test_the_sweep_copies_again_an_old_day_the_copy_lacks(env: DiscordEnv) -> None:
    """An old stored day removed while Discord still shows it (a removal whose day came back)
    is copied again by the sweep, whose read of the stored day before it goes on to the
    room's next stored day."""
    await env.until_done()
    env.clock.advance(timedelta(days=30))  # every stored day is older than the re-check's
    days = sorted({day_of_id(m.id) for m in env.server.messages[ROOM]})
    assert len(days) >= 3
    rid = day_id(env.lease_source(), discord_room(GUILD, ROOM), days[1])
    async with env.app.begin() as conn:
        assert await remove_days(conn, env.tenant, env.lease_source(), [rid]) == 1
    assert await env.stored() != env.server.expected()
    for _ in range(60):
        await env.until_done()
        if await env.stored() == env.server.expected():
            return
        env.clock.advance(SWEEP_GAP)
    raise AssertionError("the sweep did not copy the day again")


async def test_a_thread_the_recheck_cannot_read_is_read_again_once_it_can(
    env: DiscordEnv,
) -> None:
    """An archived thread copied once; the daily re-check hears that the bot has no access to
    it, so it waits as a found thread. Readable again with no new message (still archived, so
    no listing from the mark finds it), a run reads it again."""
    await env.until_done()
    thread = thread_of(env)
    env.server.answers[f"messages:{thread}"] = MISSING_ACCESS
    env.clock.advance(timedelta(days=1, minutes=1))
    await env.until_done()
    assert [c.channel_id for c in (await env.debts()).cannot_read] == [thread]
    del env.server.answers[f"messages:{thread}"]
    env.clock.advance(NEW_EVERY + timedelta(minutes=1))
    await env.until_done()
    assert (await env.debts()).cannot_read == ()
    assert await env.stored() == env.server.expected()


async def test_a_refused_room_writes_and_deletes_nothing(env: DiscordEnv) -> None:
    """A room whose messages Discord refuses, its source unread or copied: no day is written
    or deleted, and only the refusal is recorded (a refused mark at the day it was to read)."""
    env.server.answers[f"messages:{ROOM}"] = GENERIC_403
    assert "held" in await env.until_done()
    assert not [k for k in await env.stored() if k.startswith(discord_room(GUILD, ROOM) + "@")]
    assert [(c, k, r) for c, k, r in await env.marks() if c == ROOM] == [(ROOM, "edit", True)]
    del env.server.answers[f"messages:{ROOM}"]
    env.clock.advance(NEW_EVERY + timedelta(minutes=1))
    await env.until_done()
    kept = await env.stored()
    assert kept == env.server.expected()
    env.server.add_message(ROOM, END + timedelta(hours=1, minutes=30), "a new line")
    env.server.answers[f"messages:{ROOM}"] = GENERIC_403
    env.clock.advance(NEW_EVERY + timedelta(minutes=1))
    assert "held" in await env.until_done()
    assert await env.stored() == kept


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


@pytest.mark.parametrize("clock", ["worker_ahead", "archive_behind"])
async def test_the_daily_listing_finds_a_thread_archived_during_it(
    env: DiscordEnv, clock: str
) -> None:
    """During #general's daily listing, after its page was answered, its thread gains a day
    and is archived again. The mark is the database's clock read just before the listing's
    first request, so the next listing finds the thread: with the worker's clock 9 minutes
    ahead, which the mark never uses; and (NoMargin) with Discord's archive clock 3 minutes
    behind, so the thread is stamped before the mark and found by asking back the margin."""
    env.clock.at = datetime.now(UTC)
    if clock == "worker_ahead":
        env.clock.at += timedelta(minutes=9)
    else:
        env.server.archive_behind = timedelta(minutes=3)
    await env.until_done()
    seen = await _daily(env, "while being listed")
    row = await env.parent(GENERAL)
    assert row is not None and row.listed_through == seen["started"]
    if clock == "archive_behind":
        assert seen["archived"] < seen["started"]
    assert not await _copied(env, "while being listed")
    await _daily(env)
    assert await _copied(env, "while being listed")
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
        # one listing, its second page the first instant again; the next run goes on past it
        assert len(pages) == 2, "the second page repeats the first instant"
        row = await env.parent(GENERAL)
        assert row is not None
        assert (row.full_listed, row.listed_through, row.held_reason) == (
            False,
            None,
            "paging_stuck",
        )
        owed = await env.debts()
        # the 100 found, and the older thread, scanned a day a unit, not finished at the kill
        assert owed.pending == 101 and owed.first_copy
        p = Place(env.tenant, GUILD, env.clock.now())
        said = commands.status_text(p, await commands.status(SETTINGS, p, env.app))
        assert said == [
            f"Server {GUILD}: copying, not yet readable. The first copy is running. Part of it "
            "is waiting on Discord.",
            "  No copy worker has reported. Check that it is running.",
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


async def test_a_429_to_the_bots_own_id_continues_when_discord_says(env: DiscordEnv) -> None:
    """`/users/@me` is asked before the budget, which its answer keys: a global 429 there is
    waited out by the run, which continues when Discord said, not sooner."""
    env.server.global_429_until = env.server.clock() + 600
    assert await env.once() == "continue"
    later = await env.value("SELECT continue_at FROM data.source_work WHERE source_id = :s")
    assert isinstance(later, datetime) and later >= env.clock.now() + timedelta(minutes=9)


#: Each answer a test may name in place of a room's, and the error the client makes of it,
#: read from the body: only 10003 says a room is gone.
INCONSISTENT = Answer(200, b'{"threads": [], "has_more": true}')
KINDS: dict[str, tuple[Answer, type[DaimonError]]] = {
    "generic_403": (GENERIC_403, Refused),
    "html_403": (HTML_403, Refused),
    "no_code_403": (NO_CODE_403, Refused),
    "missing_access": (MISSING_ACCESS, NoAccess),
    "missing_permissions": (MISSING_PERMISSIONS, NoAccess),
    "not_found": (NOT_FOUND, Missing),
    "malformed": (MALFORMED, Malformed),
    "inconsistent_page": (INCONSISTENT, Malformed),
    "unknown_channel": (UNKNOWN_CHANNEL, Gone),
}


@pytest.mark.parametrize("kind", list(KINDS))
def test_each_answer_is_classified_from_its_body(kind: str) -> None:
    """No access is a 403 whose body says 50001 or 50013, and gone is 10003; every other 403,
    404 or 200 that is not the answer asked for is an ordinary refusal."""
    answer, error = KINDS[kind]
    path = f"/channels/{ROOM}/messages"
    got = refusal(path, httpx.Response(answer.status, content=answer.body))
    if got is None:
        with pytest.raises(DaimonError) as raised:
            _ = parsed(path, TypeAdapter(tuple[Message, ...]), answer.body)
        got = raised.value
    assert type(got) is error


async def _ask(env: DiscordEnv, path: str, answer: Answer) -> tuple[str, str | None]:
    """Make `path` ask about #general (or its archived thread) and get `answer`: a day mark's
    reread, the daily listing, the check by id of a parent missing from the rooms, the check
    of a deleted thread, or the end of a whole-room delete's walk, whose thread still holds
    days. The room's days, and the refusal it leaves when it holds."""
    day = min(day_of_id(m.id) for m in env.server.messages[GENERAL])
    match path:
        case "reread":
            env.server.answers[f"messages:{GENERAL}"] = answer
            await env.mark(GENERAL, "edit", day)
            return f"{discord_room(GUILD, GENERAL)}@", "edit"
        case "listing":
            env.server.answers[f"archived:{GENERAL}"] = answer
            env.clock.advance(timedelta(days=1, minutes=1))
            return f"{discord_room(GUILD, GENERAL)}@", "refused"
        case "check":
            env.server.hide_from_bot(GENERAL, answer)
            env.clock.advance(timedelta(days=1, minutes=1))
            return f"{discord_room(GUILD, GENERAL)}@", "not_readable"
        case "walk_end":
            env.server.answers[f"channel:{GENERAL}"] = answer
            await env.mark(GENERAL, "room_delete")
            return discord_room(GUILD, GENERAL), "room_delete"
        case _:
            env.server.answers[f"channel:{OLD_THREAD}"] = answer
            await env.mark(OLD_THREAD, "thread_gone")
            return f"/{OLD_THREAD}@", "thread_gone"


@pytest.mark.parametrize("kind", list(KINDS))
@pytest.mark.parametrize("path", ["reread", "listing", "check", "thread_check", "walk_end"])
async def test_only_10003_ends_a_room_every_other_answer_holds_it(
    data_db: DataDb, path: str, kind: str
) -> None:
    """Over each path that asks about a room by id, each answer: 10003 deletes the room's
    days; no access keeps them and makes the room cannot-read, with Discord's reason (to a
    listing or a parent's check, it is a refusal like any other); any other keeps them and
    leaves its refusal owed (a refused mark, or the parent's row held), and nothing is
    published past it."""
    async with discord_env(data_db, rooms=[GENERAL]) as env:
        await env.until_done()
        answer, _ = KINDS[kind]
        prefix, refusal = await _ask(env, path, answer)
        days = {k for k in await env.stored() if prefix in k}
        assert days
        await env.until_done()
        stored = set(await env.stored())
        if answer is UNKNOWN_CHANNEL:
            assert not days & stored
            return
        assert days <= stored
        owed = await env.debts()
        if kind in ("missing_access", "missing_permissions") and path in ("reread", "thread_check"):
            room = OLD_THREAD if path == "thread_check" else GENERAL
            assert (room, kind) in {(c.channel_id, c.reason) for c in owed.cannot_read}
            return
        assert owed.held()
        if refusal in ("refused", "not_readable"):
            row = await env.parent(GENERAL)
            assert row is not None and row.held_reason == refusal
        else:
            assert (OLD_THREAD if path == "thread_check" else GENERAL, refusal, True) in [
                (c, k, r) for c, k, r in await env.marks()
            ]
