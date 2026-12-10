"""`daimon sources start | publish | status` over the real store and the stand-in: copy first,
publish later, Demo chat checked before any request, and the bot's token sent only to
Discord's fixed address.

`start` and the worker reach the stand-in through an `httpx` transport behind Discord's
address; the schedule's clock is injected. What the commands print is asserted whole where the
page gives it.
"""

from __future__ import annotations

import asyncio
import sys
import uuid
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from typing import NoReturn

import click
import httpx
import pytest
import pytest_asyncio
import typer
from daimon.adapters.cli.commands import sources as sources_cli
from daimon.adapters.discord.data_changes import store_writer
from daimon.core import ma_identity
from daimon.core.config import DiscordSettings
from daimon.core.ids import TenantId, discord_room
from daimon.core.ma_identity import discord_workspace
from daimon.data.beats import beat
from daimon.data.copy import Debts, Mark, ParentListing, Store, Worker
from daimon.data.copy import review as review_rule
from daimon.data.marks import MarkIn
from daimon.data.sources import (
    HeldRoom,
    SourceState,
    commands,
    lifecycle,
    state_of,
    words,
)
from daimon.data.sources import status as source_status
from daimon.data.sources.commands import Place
from daimon.testing.copy_env import SETTINGS
from daimon.testing.data_world import DataDb
from daimon.testing.discord_copy import END, At, DiscordEnv, discord_env, name_internal_roles
from daimon.testing.discord_standin import (
    BOT,
    GENERIC_403,
    GUILD,
    MISSING_ACCESS,
    MISSING_PERMISSIONS,
    Answer,
    day_of_id,
)
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from typer.testing import CliRunner

ROOM = "201"  # #team
LATE_JOINERS = "212"
NARROW = (ROOM, "202")
SECRET = "configured-bot-token-for-this-test"
ON = SETTINGS.model_copy(update={"discord": DiscordSettings(bot_token=SecretStr(SECRET))})
UP = [f"Server {GUILD}: up to date."]
READY = [
    f"Server {GUILD}: copying, not yet readable. Nothing is owed. Publish it: "
    f"daimon sources publish --guild {GUILD}"
]
PUBLISHED = [
    f"Server {GUILD} is published. People can read each room once its copy has ended, as "
    "Discord lets each of them read the room."
]
CATCHING_UP = [
    f"Server {GUILD} is not published yet: it is catching up with recent changes.",
    f"See how far it got: daimon sources status --guild {GUILD}",
]


@pytest_asyncio.fixture
async def env(data_db: DataDb) -> AsyncIterator[DiscordEnv]:
    """#team and #general, with their threads, and their source started."""
    async with discord_env(data_db, rooms=NARROW) as env:
        yield env


@pytest_asyncio.fixture
async def bare(data_db: DataDb) -> AsyncIterator[DiscordEnv]:
    """A workspace with Demo chat on and no source yet."""
    async with discord_env(data_db, publication=None) as env:
        yield env


def place(env: DiscordEnv) -> Place:
    return Place(env.tenant, GUILD, env.clock.now())


async def say_status(env: DiscordEnv) -> list[str]:
    """`status`, with a copy worker reporting as one runs beside these commands."""
    await beat(env.app, "worker-beside", 0, failed_steps=0, release="test")
    p = place(env)
    return commands.status_text(p, await commands.status(ON, p, env.app))


async def say_publish(env: DiscordEnv) -> list[str]:
    # Publication that waits for the whole copy (`complete`), which these tests are of.
    return await commands.publish(ON, place(env), env.app, complete=True)


async def say_start(env: DiscordEnv, *exclude: str) -> list[str]:
    out = await commands.start(
        ON, place(env), env.app, list(exclude), transport=env.transport, sleep=env.budget_sleep
    )
    if env.source is None:
        found = await commands.status(ON, place(env), env.app)
        env.source = found[0].source if found else None
    return out


async def publication(env: DiscordEnv) -> object:
    return await env.value("SELECT publication FROM data.sources WHERE id = :s")


async def test_start_lists_rooms_and_copies_unreadably_until_publish(
    bare: DiscordEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`start` names the rooms and starts the copy, readable by nobody; `publish` is refused
    while the first copy runs and succeeds once nothing is owed (CopyDebt ShadowIdle). While
    Discord refuses one room, the first copy runs on and status says how many rooms and
    threads it read and the days stored; a count that fails costs only that line. Once the
    first copy ends, the line is gone."""
    out = await say_start(bare)
    assert out[0] == f"Example Co ({GUILD}): 11 of 12 rooms will be copied"
    assert "  #team  (private)" in out and "  #announce" in out
    assert "  #staffonly  (private, the bot cannot read it)" in out
    assert out[-2:] == [
        "Copying now. Nobody can read the copy until you publish it.",
        f"See how far it got: daimon sources status --guild {GUILD}",
    ]
    assert await say_status(bare) == [
        f"Server {GUILD}: copying, not yet readable. The first copy is running."
    ]
    assert await say_publish(bare) == [
        f"Server {GUILD} is not published yet: the first copy is still running.",
        f"See how far it got: daimon sources status --guild {GUILD}",
    ]
    bare.server.answers[f"messages:{LATE_JOINERS}"] = GENERIC_403
    assert await bare.until_done() == ["held"]
    head = (
        f"Server {GUILD}: copying, not yet readable. The first copy is running. Part of it is "
        "waiting on Discord. Tried again at 01:25 UTC."
    )
    refused = "  #late-joiners: Discord refused to read 01 Jan 2015 again."
    now = "  1 change to read now."
    progress = "  12 of 13 rooms and threads read. 36 days stored."
    assert await say_status(bare) == [head, refused, progress, now]
    report = await commands.status(ON, place(bare), bare.app)
    assert ("progress.first_copy", "note") in [(x.key, x.severity) for x in report[0].lines]
    monkeypatch.setattr(source_status, "_PROGRESS", "SELECT * FROM data.no_such_table")
    failed = "  Part of this status could not be read (progress). The log says why."
    assert await say_status(bare) == [head, failed, refused, now]
    monkeypatch.undo()
    del bare.server.answers[f"messages:{LATE_JOINERS}"]
    bare.clock.advance(timedelta(minutes=16))
    await bare.until_done()
    assert await bare.stored() == bare.server.expected()
    assert await publication(bare) == "started"
    assert await say_status(bare) == READY
    assert await say_publish(bare) == PUBLISHED
    assert await say_publish(bare) == [f"Server {GUILD} is already published."]
    assert await say_status(bare) == UP


@pytest.mark.parametrize("publication_now", ["published", "started"])
async def test_starting_again_with_a_room_left_out_never_leaves_its_days(
    env: DiscordEnv, publication_now: str
) -> None:
    """A copy holds Discord's answer for #team's second day (its first is stored); `start`
    again leaves #team out: the copy commits nothing more and no day of #team stays, then or
    later, readable yet or not. The command is its own approval: it says what it removed, and
    nothing is left held for review."""
    await env.sql("UPDATE data.sources SET publication = :p WHERE id = :s", p=publication_now)
    team = discord_room(GUILD, ROOM)
    hold = At("commit", nth=2, when=lambda i: str(i["room"]).endswith(f":{ROOM}"))
    task = asyncio.create_task(env.once(env.worker("A", pause=hold)))
    await hold.reached.wait()
    assert [k for k in await env.stored() if k.startswith(team + "@")]
    stored = len([k for k in await env.stored() if k.startswith(team)])
    out = await say_start(env, "team")
    assert "  #team  (private, left out)" in out
    assert words.removed_line("team", stored) in out
    assert not [k for k in await env.stored() if k.startswith(team)]
    assert await env.value("SELECT count(*) FROM data.review_candidates WHERE source_id = :s") == 0
    hold.go.set()
    assert await task == "lost"
    await env.until_done()
    left = {k: v for k, v in env.server.expected(["team"]).items() if not k.startswith(team)}
    assert await env.stored() == left
    assert await publication(env) == publication_now


async def test_start_says_when_the_bot_cannot_list_members(data_db: DataDb) -> None:
    """With Server Members off, Discord refuses the bot the member list: `start` still starts
    the copy, and says people cannot read it until that setting is on."""
    async with discord_env(data_db, publication=None, rooms=NARROW) as env:
        env.server.answers["members"] = MISSING_ACCESS
        out = await say_start(env)
    assert out[-3:-2] == [
        "People cannot read the copy until the bot has Server Members turned on in the "
        "Discord developer portal."
    ]


async def test_an_exclude_that_names_no_room_starts_nothing(bare: DiscordEnv) -> None:
    out = await say_start(bare, "no-such-room")
    assert out[0] == f"Server {GUILD} has no room named no-such-room. Nothing was started."
    assert await say_status(bare) == [
        f"Server {GUILD}: not copying. Start it: daimon sources start --guild {GUILD}"
    ]


async def test_with_demo_chat_off_start_and_publish_ask_and_write_nothing(
    bare: DiscordEnv,
) -> None:
    await bare.feature("off")
    off = [words.OFF, f"Turn it on: daimon features set demo_workspace on --guild {GUILD}"]
    assert await say_start(bare) == off and bare.server.log == []
    assert await say_publish(bare) == off
    assert await bare.value("SELECT count(*) FROM data.sources") == 0
    await bare.add_source()
    assert await say_publish(bare) == off
    assert await publication(bare) == "started"
    assert (await say_status(bare))[0].startswith(f"Server {GUILD}: {words.OFF}")


async def test_start_asks_discord_through_the_shared_budget(bare: DiscordEnv) -> None:
    """`start` has no lease (no source exists yet) but the copy's own client: with the shared
    budget cooling after another process's global 429, it asks nothing past the bot's id."""
    async with bare.owner.begin() as conn:
        await conn.execute(
            text(
                "INSERT INTO public.discord_rate_cooldowns (bot_id, scope, until) "
                "VALUES (:b, 'global', now() + interval '1 hour') ON CONFLICT (bot_id, scope) "
                "DO UPDATE SET until = EXCLUDED.until"
            ),
            {"b": BOT},
        )
    try:
        out = await say_start(bare)
    finally:
        async with bare.owner.begin() as conn:
            await conn.execute(
                text("DELETE FROM public.discord_rate_cooldowns WHERE bot_id = :b"), {"b": BOT}
            )
    assert out[0].startswith("Discord asked us to wait. Try again after ")
    assert [route for _t, route, _c in bare.server.log] == ["users/@me"]
    assert await bare.value("SELECT count(*) FROM data.sources") == 0


async def test_publish_is_refused_while_a_listing_or_the_daily_recheck_is_owed(
    env: DiscordEnv,
) -> None:
    """CopyDebt Publishable: the first copy completes while #general's archived listing is
    refused; `publish` is refused naming the room, the reason and the way out, and `status`
    says so. Discord answers; `publish` is refused again while the daily re-check is due and
    not started; after that run it publishes."""
    env.server.answers["archived:202"] = GENERIC_403
    assert "held" in await env.until_done()
    assert await env.value("SELECT data.still_copying(:s)") is False
    refused = "  #general: Discord refused the list of its archived threads."
    assert await say_publish(env) == [
        f"Server {GUILD} is not published yet: part of it is waiting on Discord.",
        refused,
        "Publish once Discord answers, or leave those rooms out first: "
        f"daimon sources start --guild {GUILD} --exclude <room>",
    ]
    state = await say_status(env)
    assert state[0].startswith(
        f"Server {GUILD}: copying, not yet readable. Not up to date. Part of it is waiting "
        "on Discord. Tried again at "
    )
    assert state[1:] == [refused]
    del env.server.answers["archived:202"]
    env.clock.advance(timedelta(minutes=16))
    await env.until_done()
    assert await say_status(env) == READY
    env.clock.advance(timedelta(days=1, minutes=1))
    assert await say_publish(env) == CATCHING_UP
    await env.until_done()
    assert await say_publish(env) == PUBLISHED
    assert await env.stored() == env.server.expected() and await say_status(env) == UP


async def test_a_found_thread_discord_refuses_is_named_until_it_is_read(env: DiscordEnv) -> None:
    """A thread the daily listing finds whose read Discord refuses: `publish` and `status`
    name it, from what is stored; once Discord answers, it is copied and the source publishes."""
    await env.until_done()
    tid = "399"
    at = END - timedelta(hours=2)
    env.server.add_archived_thread("202", tid, "late", env.server.archive_now(), [(at, "late")])
    env.server.answers[tid] = GENERIC_403
    env.clock.advance(timedelta(days=1, minutes=1))
    await env.until_done()
    line = "  a thread in #general: Discord refused to read it. It is copied once Discord answers."
    assert (await say_publish(env))[:2] == [
        f"Server {GUILD} is not published yet: part of it is waiting on Discord.",
        line,
    ]
    assert (await say_status(env))[1:] == [line]
    del env.server.answers[tid]
    env.clock.advance(timedelta(minutes=16))
    await env.until_done()
    assert await say_publish(env) == PUBLISHED
    assert await env.stored() == env.server.expected()


STOPPED = f"Server {GUILD}: copying, not yet readable. Stopped."
NOT_YET = f"Server {GUILD} is not published yet:"
NO_SERVER = "The bot cannot see this server, so nothing is copied or published until it can."
NO_ROOM = "The bot can read no room here, so the copy is not published until it can read one."
WHAT_WAS = "What was copied from it stays hidden until the bot can read it again."


@pytest.mark.parametrize(
    ("rooms", "route", "answer", "status", "publish"),
    [
        pytest.param(
            NARROW,
            "channels",
            MISSING_ACCESS,
            [STOPPED, f"  {NO_SERVER}"],
            [f"{NOT_YET} t{NO_SERVER[1:]}"],
            id="server",
        ),
        pytest.param(
            (ROOM,),
            ROOM,
            MISSING_ACCESS,
            [
                STOPPED,
                f"  {NO_ROOM}",
                f"  #team: the bot cannot see this channel, so it is not copied. {WHAT_WAS}",
                "  #team: Discord refused the list of its archived threads.",
            ],
            [
                f"{NOT_YET} t{NO_ROOM[1:]}",
                f"  #team: the bot cannot see this channel, so it is not copied. {WHAT_WAS}",
            ],
            id="no_room",
        ),
        pytest.param(
            NARROW,
            "messages:202",
            MISSING_PERMISSIONS,
            [
                *READY,
                "  #general: the bot is not allowed to read this channel, so it is not copied. "
                + WHAT_WAS,
            ],
            PUBLISHED,
            id="one_room",
        ),
    ],
)
async def test_status_and_publish_say_what_the_bot_cannot_read(
    data_db: DataDb,
    rooms: tuple[str, ...],
    route: str,
    answer: Answer,
    status: list[str],
    publish: list[str],
) -> None:
    """Discord's no access, to the whole server or to rooms: `status` says why the source
    waits and names each room the bot cannot read; `publish` refuses a stopped source or one
    that read no room, and publishes past a room the bot cannot read."""
    async with discord_env(data_db, rooms=rooms) as env:
        env.server.answers[route] = answer
        await env.until_done()
        assert await say_status(env) == status
        assert await say_publish(env) == publish


@pytest.mark.parametrize(
    ("rooms", "excluded", "status", "publish"),
    [
        pytest.param((ROOM,), False, [STOPPED, f"  {NO_ROOM}"], None, id="all_hidden"),
        pytest.param((ROOM,), True, [*READY, f"  {words.ALL_EXCLUDED}"], PUBLISHED, id="excluded"),
        pytest.param((), False, READY, PUBLISHED, id="no_channel"),
    ],
)
async def test_a_server_the_bot_reads_no_room_of_is_published_only_without_channels(
    data_db: DataDb,
    rooms: tuple[str, ...],
    excluded: bool,
    status: list[str],
    publish: list[str] | None,
) -> None:
    """The server's own count of channels that hold messages, readable or not, less those the
    operator left out: rooms the bot sees listed but may not read hold the copy back; a server
    with no such channel publishes, and status says when that is because every channel is
    left out."""
    async with discord_env(data_db, rooms=rooms) as env:
        if excluded:
            await env.sql("UPDATE data.sources SET excluded = :x WHERE id = :s", x=list(rooms))
        for cid in () if excluded else rooms:
            env.server.hide_from_bot(cid, MISSING_ACCESS, listed=True)
        await env.until_done()
        assert await say_status(env) == status
        if publish is not None:
            assert await say_publish(env) == publish


async def test_an_old_day_deleted_while_unreadable_is_owed_before_publish(
    data_db: DataDb,
) -> None:
    """CopyDebt DropUnpublished: the first copy of a started source stores a day older than
    the daily re-check's window. A message on it is deleted and the chat process marks it.
    `publish` is refused while the mark is owed, and `status` counts the day it hides; the
    copy reads it again, and only then is it published, without the deleted words."""
    async with discord_env(data_db, days=10, per_day=2, rooms=NARROW) as env:
        await env.until_done()
        assert await say_status(env) == READY
        first = min(env.server.messages[ROOM], key=lambda m: int(m.id))
        day = day_of_id(first.id)
        assert day < (env.clock.now() - timedelta(days=7)).date(), "outside the re-check"
        env.server.delete_message(ROOM, first.id)
        await env.mark(ROOM, "delete", day)
        assert await say_publish(env) == CATCHING_UP and await publication(env) == "started"
        assert await say_status(env) == [
            f"Server {GUILD}: copying, not yet readable. Catching up with recent changes.",
            "  1 day is hidden until read again.",
            "  1 change to read now.",
        ]
        env.clock.advance(timedelta(minutes=16))
        await env.until_done()
        assert await env.marks() == []
        assert await say_publish(env) == PUBLISHED and await publication(env) == "published"
        assert await env.stored() == env.server.expected()
        assert first.content not in "".join((await env.stored()).values())


async def test_status_says_what_may_be_read_now_what_waits_and_what_is_late(
    env: DiscordEnv,
) -> None:
    """With no worker running for an hour: a change to read now, one Discord refused three
    times that waits, the pass for new messages overdue, and a daily re-check begun two days
    ago; then a re-check that never began, overdue. Times are UTC."""
    await env.until_done()
    env.clock.advance(timedelta(hours=1))
    now = env.clock.now()
    day = (now - timedelta(days=2)).date()
    await env.mark(ROOM, "edit", day)
    await env.mark(ROOM, "delete", day)
    await env.sql(
        "UPDATE data.day_marks SET refusals = 3, refused_at = :a "
        "WHERE source_id = :s AND kind = 'delete'",
        a=now,
    )
    await env.sql(
        "UPDATE data.source_work SET rewalk_room = '', rewalk_since = :d WHERE source_id = :s",
        d=(now - timedelta(days=9)).date(),
    )
    due = await env.value("SELECT new_due_at FROM data.source_work WHERE source_id = :s")
    assert isinstance(due, datetime)
    began = (now - timedelta(days=2)).date()
    assert (await say_status(env))[-4:] == [
        "  1 change Discord refused waits before the next try.",
        f"  The pass for new messages was due {due:%d %b %H:%M} UTC.",
        f"  The daily re-check began {began:%d %b} and is not finished.",
        "  1 change to read now.",
    ]
    await env.sql(
        "UPDATE data.source_work SET rewalk_room = NULL, rewalk_since = NULL, "
        "rewalk_due_at = :a WHERE source_id = :s",
        a=now - timedelta(minutes=30),
    )
    assert (await say_status(env))[-2] == (
        f"  The daily re-check was due {now - timedelta(minutes=30):%d %b %H:%M} UTC."
    )


async def test_a_first_day_deleted_while_retired_is_gone_once_resumed(env: DiscordEnv) -> None:
    """A room's first stored day is deleted at Discord while the source is retired, when no
    mark is collected. The resumed copy reads the room from its start and deletes that day:
    the copy holds what Discord holds."""
    await env.until_done()
    await lifecycle.retire(env.app, env.tenant, GUILD)
    msgs = env.server.messages[ROOM]
    first = min(day_of_id(m.id) for m in msgs)
    for m in [m for m in msgs if day_of_id(m.id) == first]:
        env.server.delete_message(ROOM, m.id)
    await lifecycle.resume(env.app, env.tenant, GUILD, say=print)
    await env.until_done()
    assert await env.stored() == env.server.expected()


# --- what status says, worked out from what is owed --------------------------------------

_NOW = datetime(2026, 12, 1, tzinfo=UTC)
_NONE = Debts(False, (), (), 0, False, False, (), 0, None, False)
_HELD_PARENT = ParentListing(
    parent_id="202",
    name="general",
    full_listed=True,
    listed_through=_NOW,
    due=True,
    held_reason="refused",
    held_since=_NOW,
)
_OWED_PARENT = _HELD_PARENT.model_copy(update={"held_reason": None, "held_since": None})
_REFUSED = Mark(channel_id=ROOM, day=date(2026, 11, 30), kind="edit", seq=1, refused_at=_NOW)
_MARK = _REFUSED.model_copy(update={"refused_at": None, "kind": "delete"})


def test_status_is_worked_out_from_what_is_owed() -> None:
    """Each pair that can hold at once: a source an operator stopped over all, then off, a
    first copy lists its held rooms, waiting over catching up, a running re-check is not up to
    date, a started source says "not yet readable" over each state, and no stored run result
    changes the answer. A bot token Discord refused is `stopped` over days held for review.
    Kept, as this release keeps them, held days change no state (status gives them a line);
    while they may be deleted they are `waiting` over what is owed."""
    held = replace(_NONE, parents=(_HELD_PARENT,))
    first = replace(held, first_copy=True)
    never = replace(_NONE, first_copy=None)
    both = replace(_NONE, parents=(_HELD_PARENT, _OWED_PARENT), marks=(_MARK,))
    for closed in ("retired", "purging", "purged"):
        assert state_of(closed, True, first) == closed
    assert state_of("started", True, first) == "off"
    assert state_of("started", True, never) == "off"
    assert state_of("started", False, never) == "not_started"
    assert state_of("started", False, first) == "first_copy"
    assert state_of("started", False, both) == "waiting"
    assert state_of("started", False, replace(_NONE, marks=(_REFUSED,))) == "waiting"
    assert state_of("started", False, replace(_NONE, marks=(_MARK,))) == "catching_up"
    assert state_of("started", False, replace(_NONE, rewalking=True)) == "catching_up"
    assert state_of("started", False, replace(_NONE, recheck_due=True)) == "catching_up"
    assert state_of("started", False, replace(_NONE, pending=1)) == "catching_up"
    assert state_of("started", False, _NONE) == "up_to_date"
    assert state_of("started", False, replace(_NONE, refused_threads=("399",))) == "waiting"
    in_review = replace(_NONE, marks=(_MARK,), in_review=3)
    assert state_of("started", False, in_review, credential_stopped=True) == "stopped"
    assert state_of("started", False, in_review) == "catching_up"
    assert state_of("started", False, replace(_NONE, in_review=3)) == "up_to_date"
    with pytest.MonkeyPatch.context() as deletion:
        deletion.setattr(review_rule, "HELD_DELETION", True)
        assert state_of("started", False, in_review) == "waiting"
        assert state_of("started", False, replace(in_review, in_review=0)) == "catching_up"
        assert state_of("started", False, replace(_NONE, in_review=3)) == "waiting"
    unknown = replace(_NONE, unknown_kinds=("held",))
    assert state_of("started", False, unknown) == "stopped" and not unknown.publishable()
    assert unknown.stop_line() == (
        "Some changes waiting here are of a kind this copy worker does not know, so nothing is "
        "published until it is upgraded."
    )

    def head(
        state: SourceState, readable: bool, *, held: bool = False, at: datetime | None = None
    ) -> str:
        return words.head(GUILD, state, readable, held=held, continue_at=at)

    room = HeldRoom("#general", "refused")
    assert head("first_copy", False, held=True, at=_NOW) == (
        f"Server {GUILD}: copying, not yet readable. The first copy is running. Part of it is "
        "waiting on Discord. Tried again at 00:00 UTC."
    )
    assert head("waiting", True, held=True) == (
        f"Server {GUILD}: not up to date. Part of it is waiting on Discord."
    )
    assert words.held_line(room) == "#general: Discord refused the list of its archived threads."
    assert head("catching_up", True) == f"Server {GUILD}: catching up with recent changes."
    assert words.progress(212, 316, 41300) == (
        "212 of 316 rooms and threads read. 41,300 days stored."
    )
    assert words.progress(0, 1, 1) == "0 of 1 room or thread read. 1 day stored."
    assert words.hidden(12, 2) == "12 days and 2 whole rooms are hidden until read again."
    assert words.hidden(0, 0) is None
    assert [head("up_to_date", True)] == UP
    assert [head("up_to_date", False)] == READY
    for state in ("first_copy", "waiting", "catching_up"):
        assert head(state, False).startswith(f"Server {GUILD}: copying, not yet readable. "), state
    assert head("off", False) == (
        f"Server {GUILD}: {words.OFF} Turn it on: daimon features set demo_workspace on "
        f"--guild {GUILD}"
    )
    assert head("not_started", False) == (
        f"Server {GUILD}: not copying. Start it: daimon sources start --guild {GUILD}"
    )


# --- the bot's token ---------------------------------------------------------------------


class Recording(httpx.AsyncBaseTransport):
    """Every request's host, credential and address, then the inner transport's answer."""

    def __init__(self, inner: httpx.AsyncBaseTransport) -> None:
        self.inner = inner
        self.seen: list[tuple[str, str | None, str]] = []

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.seen.append((request.url.host, request.headers.get("Authorization"), str(request.url)))
        return await self.inner.handle_async_request(request)


async def test_a_configured_token_is_only_ever_sent_to_discord(env: DiscordEnv) -> None:
    """The deployment's worker and `start` send every request to discord.com with its token."""
    seen = Recording(env.transport)
    store = Store(env.app, ON, now=env.clock.now)
    worker = replace(Worker.for_deployment(store, ON, env.runners), transport=seen)
    assert await env.once(worker) == "done"
    _ = await commands.start(ON, place(env), env.app, [], transport=seen, sleep=env.budget_sleep)
    assert seen.seen
    assert {(h, a) for h, a, _u in seen.seen} == {("discord.com", f"Bot {SECRET}")}


_EVERY_ROW = "SELECT string_agg(t::text, ' ') FROM (SELECT * FROM data.{table}) t"
_TABLES = (
    "sources",
    "source_work",
    "records",
    "copy_positions",
    "day_marks",
    "pending_threads",
    "parent_listings",
)


async def test_the_token_is_never_in_a_log_or_a_row(
    env: DiscordEnv, capsys: pytest.CaptureFixture[str], caplog: pytest.LogCaptureFixture
) -> None:
    """A copy and a `start` with the deployment's token, a refusal, a route's 429 and a global
    one that says so only in its header among them: the token is in no log line and no row of
    the copy or the bot's budget."""
    env.server.answers[f"messages:{ROOM}"] = GENERIC_403
    env.server.route_429["channels"] = 1
    store = Store(env.app, ON, now=env.clock.now)
    worker = Worker.for_deployment(store, ON, env.runners)
    worker = replace(worker, transport=env.transport)
    assert await env.once(worker) == "held"
    env.server.global_by_header = True
    env.server.global_429_next = 1
    env.clock.advance(timedelta(minutes=16))
    assert await env.once(worker) == "held"
    _ = await commands.start(
        ON, place(env), env.app, [], transport=env.transport, sleep=env.budget_sleep
    )
    assert {"channels", "guild"} <= {r for _t, r, code in env.server.log if code == 429}
    printed = capsys.readouterr()
    assert SECRET not in printed.out + printed.err + caplog.text
    async with env.owner.begin() as conn:
        for table in _TABLES:
            got = await conn.scalar(text(_EVERY_ROW.format(table=table)))
            assert SECRET not in str(got), table
        for table in ("discord_rate_buckets", "discord_rate_cooldowns", "discord_rate_refusals"):
            got = await conn.scalar(text(f"SELECT string_agg(t::text, ' ') FROM public.{table} t"))
            assert SECRET not in str(got), table


def _move_server(monkeypatch: pytest.MonkeyPatch, workspace: TenantId) -> None:
    """`discord_workspace` places the stand-in's server in `workspace`, wherever a module
    took the function. A module that works the workspace out another way, or calls the
    function and drops its answer, still finds the server's usual one."""
    usual = ma_identity.discord_workspace

    def moved(guild_id: int | str) -> TenantId:
        return workspace if str(guild_id) == GUILD else usual(guild_id)

    for module in list(sys.modules.values()):
        if vars(module).get("discord_workspace") is usual:
            monkeypatch.setattr(module, "discord_workspace", moved)


async def test_the_sources_command_prints_status_and_publish(
    data_db: DataDb, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """`daimon sources` through the command line's own path: the deployment's settings and
    main's database for the workspace, the server's own by `--guild`, or by `--tenant` beside
    it or alone. The chat process's writer marks the source those commands act on. The
    server's workspace is moved to another one, as `discord_workspace` would place a server
    living in a chosen workspace: every command and the writer follow it, so each takes the
    workspace that function gives. The store's login check at open is core's, tested there;
    here the store is the test's login."""
    async with discord_env(data_db, publication=None) as bare:
        _move_server(monkeypatch, bare.tenant)
        main = bare.owner.url.render_as_string(hide_password=False)
        store = bare.app.url.render_as_string(hide_password=False)
        settings = SETTINGS.model_validate(
            {"database": {"url": main}, "data_store": {"url": store}}
        )

        async def opened(_settings: object, _main: object) -> AsyncEngine:
            return create_async_engine(store)

        acted_in: list[TenantId] = []

        async def start(_s: object, place: Place, _store: object, _ex: object) -> list[str]:
            acted_in.append(place.tenant)  # the rest of `start` asks Discord: tested above
            return []

        async def act(_store: AsyncEngine, workspace: TenantId) -> list[str]:
            acted_in.append(workspace)
            return []

        monkeypatch.setattr(sources_cli, "load_settings", lambda: settings)
        monkeypatch.setattr(sources_cli, "open_data_store", opened)
        monkeypatch.setattr(sources_cli, "start", start)
        tenant = str(bare.tenant)
        await sources_cli.run_status(None, GUILD, as_json=False)
        await sources_cli.run_start(None, GUILD, [])
        await sources_cli.run_lifecycle(None, GUILD, act)
        assert acted_in == [bare.tenant, bare.tenant]
        await bare.add_source()
        await sources_cli.run_publish(tenant, GUILD, complete=True)
        await sources_cli.run_status(tenant, None, as_json=True)
        write = store_writer(bare.app, settings, lock_wait_ms=200)
        assert await write(int(GUILD), [MarkIn(ROOM, "delete", date(2026, 1, 1))]) == 1
    out = capsys.readouterr().out
    lines = out.splitlines()
    assert f"Server {GUILD}: not copying. Start it: daimon sources start --guild {GUILD}" in lines
    assert f"Server {GUILD} is not published yet: the first copy is still running." in lines
    assert '"state": "first_copy"' in out and '"readable": false' in out


CLOSED_LINES = {
    "retired": f"Server {GUILD} is retired: nobody can read it and it is not copying. "
    f"Resume it: daimon sources resume --guild {GUILD}",
    "purging": f"Server {GUILD} is being purged. Finish it: daimon sources purge --guild {GUILD}",
    "purged": f"Server {GUILD} was purged. Its copy is gone for good and cannot be started again.",
}


async def sources_of_the_server(env: DiscordEnv) -> object:
    return await env.value("SELECT count(*) FROM data.sources WHERE connection = :g", g=GUILD)


@pytest.mark.parametrize("state", ["retired", "purging"])
async def test_start_publish_and_status_name_a_retired_or_purging_source(
    env: DiscordEnv, state: str
) -> None:
    """A server whose source an operator stopped is told so, with the next step, by `start`,
    `publish` and `status`, in that one line: what it still owes, a stop and every channel
    left out are not listed. `start` makes no second source beside it and publish opens
    nothing."""
    await env.mark(ROOM, "delete", date(2026, 1, 1))
    await env.sql(
        "UPDATE data.source_work SET server_cannot_read = 'missing_access', all_excluded = true "
        "WHERE source_id = :s"
    )
    await env.sql("UPDATE data.sources SET publication = :p WHERE id = :s", p=state)
    for said in (await say_start(env), await say_publish(env), await say_status(env)):
        assert said == [CLOSED_LINES[state]]
    assert (await publication(env), await sources_of_the_server(env)) == (state, 1)


async def test_every_command_refuses_a_purged_source(env: DiscordEnv) -> None:
    """Each command on a purged server says so in its own line and changes nothing."""
    await lifecycle.retire(env.app, env.tenant, GUILD)
    gen = await env.value("SELECT lifecycle_gen FROM data.sources WHERE id = :s")
    assert isinstance(gen, int)
    await lifecycle.purge(env.app, env.tenant, GUILD, say=print, confirm=gen)
    purged = [CLOSED_LINES["purged"]]
    assert await say_start(env) == purged
    assert await say_publish(env) == purged
    assert await say_status(env) == purged
    assert await lifecycle.resume(env.app, env.tenant, GUILD, say=print) == [
        f"Server {GUILD} is being purged or was purged; it cannot be resumed."
    ]
    assert await lifecycle.retire(env.app, env.tenant, GUILD) == [
        f"Server {GUILD} is already purged; nothing changed."
    ]
    assert await lifecycle.purge(env.app, env.tenant, GUILD, say=print) == [
        f"Server {GUILD} was purged. Nothing is left to delete."
    ]
    assert (await publication(env), await sources_of_the_server(env)) == ("purged", 1)


def _commands_with_guild_and_tenant() -> list[str]:
    group = typer.main.get_command(sources_cli.sources_app)
    assert isinstance(group, click.Group)
    found = sorted(
        name
        for name, command in group.commands.items()
        if {"--guild", "--tenant"} <= {flag for param in command.params for flag in param.opts}
    )
    assert found, "the sources commands take --guild and --tenant"
    return found


#: What a command needs besides its options.
_ARGUMENTS: dict[str, list[str]] = {
    "word-handling": ["plain"],
    "scrub": ["--user", "1"],
    "approve-delete": ["--set", "0123456789abcdef"],
    "retry": ["--room", "1"],
}


class _Opened(Exception):
    """The command went on to read the deployment's settings."""


def _opened() -> NoReturn:
    raise _Opened


@pytest.mark.parametrize("name", _commands_with_guild_and_tenant())
def test_a_sources_command_refuses_a_workspace_that_is_not_the_servers_own(
    name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A server's copy lives in the server's own workspace, the one the chat process marks it
    in. Each `daimon sources` command that takes `--guild` and `--tenant` refuses a `--tenant`
    naming another workspace before it opens anything, saying what to do, and takes the
    server's own."""
    monkeypatch.setattr(sources_cli, "load_settings", _opened)
    own, other = discord_workspace(GUILD), uuid.uuid4()
    run, given = CliRunner().invoke, [name, *_ARGUMENTS.get(name, [])]
    refused = run(sources_cli.sources_app, [*given, "--guild", GUILD, "--tenant", str(other)])
    assert refused.exit_code == 1
    assert refused.output == (
        f"✗ Server {GUILD} is copied only into its own team, {own}, not {other}. "
        "Leave out --tenant to use the server's own team.\n"
    )
    taken = run(sources_cli.sources_app, [*given, "--guild", GUILD, "--tenant", str(own).upper()])
    assert isinstance(taken.exception, _Opened)


async def test_start_publish_and_status_say_nobody_can_read_without_room_permissions(
    data_db: DataDb,
) -> None:
    """With no internal roles named, `start` and `publish` end by saying so, with the command
    that names them, and `status` says it first. Named, with main's room facts withdrawn, the
    status says so only past the limit, with how long and what to look at."""
    async with discord_env(data_db, rooms=NARROW, publication=None, permissions=False) as env:
        no_roles = words.no_internal_roles(GUILD)
        started = await say_start(env)
        published = await commands.publish(ON, place(env), env.app)
        status = await say_status(env)
        assert (started[-1], published[-1], status[1]) == (no_roles, no_roles, f"  {no_roles}")

        await name_internal_roles(env.owner, env.tenant)
        said: list[list[str]] = []
        for minutes in (9, 11):
            async with env.owner.begin() as conn:
                await conn.execute(
                    text(
                        "INSERT INTO discord_audience_state (tenant_id, complete, updated_at) "
                        "VALUES (:t, false, :at) ON CONFLICT (tenant_id) DO UPDATE "
                        "SET complete = false, updated_at = :at"
                    ),
                    {"t": env.tenant, "at": env.clock.now() - timedelta(minutes=minutes)},
                )
            said.append(await say_status(env))
        assert all(no_roles not in line for status in said for line in status)
        assert said[0][1:] == status[2:]
        assert said[1][1] == f"  {words.permissions_unusable(11)}"
