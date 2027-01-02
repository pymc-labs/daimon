"""Each request discord.py makes is asked about first, its repeats too; its pauses stay its own."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from contextlib import suppress
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord import message_lifecycle
from daimon.adapters.discord.bot import _Marker  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.discord.lifecycle import DiscordTurnLifecycle
from daimon.adapters.discord.request_guard import NoLongerWanted, while_wanted
from daimon.core.turn.state import TextBlock, TurnState
from daimon.core.turn.thread_queue import QUEUE_NOTICE_AFTER_S
from daimon.testing.hang_limit import hang_limit
from sqlalchemy.ext.asyncio import AsyncEngine

from .discord_wire import wired
from .recorded_room import ALICE, CHANNEL, Room, Turn, open_room, refused
from .test_recorded_turns import Busy

OWED = (True, "failed", False, True)
TOLD = (True, "failed", True, True)
PAUSE_S = 0.2


async def _owed(room: Room, *messages: Any) -> None:
    for message in messages:
        await room.left_by("writer", message, handled=True, ending="failed")
    await room.sql(
        "UPDATE discord_message_admissions SET owner_key = :me, decided_at = now()", me=room.me
    )


# --- Discord's limits stay with discord.py ---


@pytest.mark.parametrize("mode", ["writer", "reader"])
async def test_a_notice_waits_out_a_global_rate_limit_and_is_sent_once(
    db_committing_engine: AsyncEngine, db_clean: None, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    async with (
        open_room(db_committing_engine, mode=mode) as room,
        wired(room.bot, monkeypatch) as wire,
        hang_limit("the notice"),
    ):
        message = room.message()
        room.channel.send = AsyncMock(side_effect=wire.send)
        await _owed(room, message)
        wire.failures, wire.global_s = [429], PAUSE_S
        await room.pass_once()
        await room.pass_once()
        assert await room.row(message) == TOLD
        assert len(wire.at) == 2 and wire.at[1] >= wire.at[0] + PAUSE_S


@pytest.mark.parametrize("mode", ["writer", "reader"])
async def test_a_notice_cut_off_in_a_global_pause_leaves_the_next_send_possible(
    db_committing_engine: AsyncEngine, db_clean: None, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    async with (
        open_room(db_committing_engine, mode=mode) as room,
        wired(room.bot, monkeypatch) as wire,
        hang_limit("the next send"),
    ):
        message = room.message()
        room.channel.send = AsyncMock(side_effect=wire.send)
        await _owed(room, message)
        wire.failures, wire.global_s = [429], PAUSE_S
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(message_lifecycle, "SAY_S", PAUSE_S / 4)
            await room.pass_once()
        assert await room.row(message) == OWED and wire.asked == ["POST"]
        await wire.ask("PUT", channel_id=6)
        assert wire.asked == ["POST", "PUT"] and wire.at[1] >= wire.at[0] + PAUSE_S
        await room.pass_once()
        assert await room.row(message) == TOLD


@pytest.mark.parametrize("status", [429, 502])
async def test_a_typed_stop_is_answered_after_a_short_limit_and_stops_once(
    db_committing_engine: AsyncEngine, db_clean: None, monkeypatch: pytest.MonkeyPatch, status: int
) -> None:
    """Its row is already closed: nobody else would ever send this answer."""

    class Cancel(asyncio.Event):
        times = 0

        def set(self) -> None:
            self.times += 1
            super().set()

    async with open_room(db_committing_engine) as room, wired(room.bot, monkeypatch) as wire:
        thread, cancel = room.thread(), Cancel()
        busy, stop = Busy(room, thread), room.message("<@999> stop", where=thread)

        async def watched(turn: Turn) -> None:
            room.bot._typed_stops.watch(thread.id, cancel=cancel, requester_id=ALICE)  # pyright: ignore[reportPrivateUsage]
            await turn.card()

        busy.begins = watched  # type: ignore[method-assign]
        async with busy:
            posts, thread.send.side_effect = thread.send.side_effect, wire.send
            wire.failures = [status]
            await room.bot.on_message(stop)
            thread.send.side_effect = posts
            assert wire.asked == ["POST", "POST"] and cancel.times == 1
            assert await room.row(stop) == (True, "refused", True, True)


@pytest.mark.parametrize("mode", ["writer", "reader"])
@pytest.mark.parametrize("place", ["the thread", "the archived thread", "the parent channel"])
async def test_a_notice_is_not_repeated_into_a_thread_that_is_gone_or_its_parent(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    monkeypatch: pytest.MonkeyPatch,
    place: str,
    mode: str,
) -> None:
    async with (
        open_room(db_committing_engine, mode=mode) as room,
        wired(room.bot, monkeypatch) as wire,
    ):
        where = room.channel if place == "the parent channel" else room.thread()
        message = room.message(where=where)
        sends: list[Any] = [refused(50083)] if place == "the archived thread" else []

        async def send(**_: object) -> Any:
            if sends:
                raise sends.pop()
            return await wire.send()

        where.send = AsyncMock(side_effect=send)
        await _owed(room, message)
        # A thread opened on a message has that message's id.
        gone = message.id if where is room.channel else where.id
        wire.failures = [429]
        wire.then = lambda: room.bot._thread_stops.signal(  # pyright: ignore[reportPrivateUsage]
            gone, reason="gone", code=10003, phase="gateway"
        )
        await room.pass_once()
        await room.pass_once()
        assert wire.asked == ["POST"] and not sends


# --- What is asked again ---


async def _marker(room: Room, message: Any) -> None:
    marker = room.bot._markers[id(message)] = _Marker()  # pyright: ignore[reportPrivateUsage]
    await room.bot._show_marker(message, marker, "⌛")  # pyright: ignore[reportPrivateUsage]


async def _reading(room: Room, message: Any) -> None:
    await room.bot._add_mention_reaction(message, "👀")  # pyright: ignore[reportPrivateUsage]


async def _offer(room: Room, message: Any) -> None:
    # Its caller takes this for an offer that could not be posted.
    with suppress(NoLongerWanted), room.bot._while_may_say():  # pyright: ignore[reportPrivateUsage]
        await message.add_reaction("an offer's post")


async def _queued(room: Room, message: Any) -> None:
    thread = room.thread()
    follow_up = room.message("more", where=thread)
    async with Busy(room, thread):
        started = room.bot._processing._started  # pyright: ignore[reportPrivateUsage]
        started[thread.id] -= QUEUE_NOTICE_AFTER_S
        posts, thread.send.side_effect = thread.send.side_effect, message.add_reaction.side_effect
        await room.bot.on_message(follow_up)
        thread.send.side_effect = posts


async def _protected(room: Room, message: Any) -> None:
    async def shows(*_args: Any, **_given: Any) -> bool:
        return True

    room.bot._message_feature_on = shows  # type: ignore[method-assign]
    await room.protect(CHANNEL)
    await room.bot.on_message(message)


async def _protected_told(room: Room, message: Any) -> None:
    put, message.add_reaction.side_effect = message.add_reaction.side_effect, None

    async def send(**_: object) -> None:
        await put("the direct message")

    message.author.send = AsyncMock(side_effect=send)
    await _protected(room, message)


async def _protected_opens(room: Room, message: Any) -> None:
    """discord.py opens the direct message by itself before it sends the words."""
    put, message.add_reaction.side_effect = message.add_reaction.side_effect, None

    async def opens() -> None:
        await put("opening it")

    message.author.create_dm = AsyncMock(side_effect=opens)

    async def send(**_: object) -> None:
        await message.author.create_dm()

    message.author.send = AsyncMock(side_effect=send)
    await _protected(room, message)


async def _card_fails(room: Room, message: Any) -> None:
    async def script(turn: Turn) -> None:
        await turn.open(room.thread())
        await turn.card()
        turn.given["failure_surface"].end_card = edit
        raise RuntimeError("the turn broke")

    edit = message.add_reaction.side_effect
    message.add_reaction.side_effect = None  # the reaction as the turn starts is not it
    room.script = script
    await room.bot.on_message(message)


def _with_card(room: Room, message: Any) -> DiscordTurnLifecycle:
    shown = MagicMock(spec=discord.Message)
    shown.id = 6

    async def edit(_message: object, **_: object) -> None:
        await message.add_reaction("the card's edit")

    return DiscordTurnLifecycle(
        send=AsyncMock(),
        edit=edit,
        agent_name="Daimon",
        model_id="",
        turn_id=uuid.uuid4(),
        adopt_message_ref=shown,
        may_show_failure=room.bot.may_show_failure,
    )


async def _run_fails(room: Room, message: Any) -> None:
    """The run itself turns its card into the failure."""
    with suppress(NoLongerWanted):
        await _with_card(room, message).on_terminal_failure(TurnState(), RuntimeError("broke"))


async def _run_says_nothing(room: Room, message: Any) -> None:
    """The run succeeds, but there is no answer to show: its card says so as a failure."""
    call = TextBlock(kind="text", text="<tool_call>read()</tool_call>")
    with suppress(NoLongerWanted):
        await _with_card(room, message).on_terminal_success(TurnState(content=[call]))


@pytest.mark.parametrize("status", [429, 502])
@pytest.mark.parametrize("lost", [True, False])
@pytest.mark.parametrize(
    "shows",
    [
        _marker,
        _reading,
        _offer,
        _queued,
        _protected,
        _protected_told,
        _protected_opens,
        _card_fails,
        _run_fails,
        _run_says_nothing,
    ],
)
async def test_what_discord_repeats_by_itself_ends_where_the_messages_are_lost(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    monkeypatch: pytest.MonkeyPatch,
    shows: Callable[[Room, Any], Awaitable[None]],
    lost: bool,
    status: int,
) -> None:
    async with (
        open_room(db_committing_engine) as room,
        wired(room.bot, monkeypatch) as wire,
        hang_limit("the repeated request"),
    ):
        message = room.message()
        message.add_reaction.side_effect = wire.react
        wire.failures = [status]
        if lost:
            wire.then = room.heartbeat.lost.set
        await shows(room, message)
        assert wire.asked == ["PUT"] * (1 if lost else 2)


async def test_a_marker_is_not_repeated_once_its_turn_came(
    db_committing_engine: AsyncEngine, db_clean: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with (
        open_room(db_committing_engine) as room,
        wired(room.bot, monkeypatch) as wire,
    ):
        message = room.message()
        message.add_reaction.side_effect = wire.react
        wire.failures = [429]
        wire.then = lambda: room.bot._retire_marker(message)  # pyright: ignore[reportPrivateUsage]
        await _marker(room, message)
        assert wire.asked == ["PUT"]


async def test_what_is_asked_outside_counts_inside_too(
    db_committing_engine: AsyncEngine, db_clean: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with (
        open_room(db_committing_engine) as room,
        wired(room.bot, monkeypatch) as wire,
    ):
        for outer, inner in ((False, True), (True, False)):
            with (
                while_wanted(lambda answer=outer: answer),
                while_wanted(lambda answer=inner: answer),
                pytest.raises(NoLongerWanted),
            ):
                await wire.send()
        assert wire.asked == []


async def test_a_reader_repeats_as_discord_does(
    db_committing_engine: AsyncEngine, db_clean: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with (
        open_room(db_committing_engine, mode="reader") as room,
        wired(room.bot, monkeypatch) as wire,
    ):
        message = room.message()
        message.add_reaction.side_effect = wire.react
        wire.failures, wire.then = [429, 429], room.heartbeat.lost.set
        await _reading(room, message)
        assert wire.asked == ["PUT"] * 3
