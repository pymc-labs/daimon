"""One process stops, the next one starts: who answers a recorded message, and who is told."""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord import bot as discord_bot
from daimon.adapters.discord import message_lifecycle
from daimon.adapters.discord.__main__ import stop_on_signal
from daimon.adapters.discord.bot import DaimonBot
from daimon.core.stores.discord_message_admissions import release_unposted_messages
from daimon.core.stores.domain import TurnCardIntentRow
from daimon.core.stores.thread_sessions import list_orphaned_turns, mark_turn_active
from daimon.core.stores.turn_card_intents import (
    create_turn_card_intent,
    get_turn_card_intent,
    record_turn_card_message,
    retire_turn_card_intent,
)
from daimon.core.turn import running
from daimon.core.turn.notices import FAILED_NOTICE, UNSURE_NOTICE
from daimon.testing.builders import new_thread_session
from daimon.testing.eventually import eventually
from daimon.testing.hang_limit import hang_limit
from daimon.testing.message_processes import LONG_DEAD_S
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from mux.testing.drivers.anthropic.ma_models import ma_session
from sqlalchemy.ext.asyncio import AsyncEngine

from .recorded_room import ALICE, BOB, CHANNEL, GUILD, TENANT, Room, Turn, open_room, snowflake

CLAIM = "INSERT INTO discord_message_admissions"
CARD = (True, "card", False, True)
TOLD = (True, "failed", True, True)
WAITS = (False, None, False, True)
DEAD = {"silent_for_s": LONG_DEAD_S}
LONGEST = (
    discord_bot._DRAIN_GRACE_S,  # pyright: ignore[reportPrivateUsage]
    discord_bot._DRAIN_NOTICES_S,  # pyright: ignore[reportPrivateUsage]
    discord_bot._DRAIN_CLEANUP_S,  # pyright: ignore[reportPrivateUsage]
    discord_bot._DRAIN_CARD_EDITS_S,  # pyright: ignore[reportPrivateUsage]
)


async def _drain(room: Room, *, cleanup_s: float = 1.0) -> None:
    """The process gets its signal and ends; no step waits out what never ends by itself."""
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(discord_bot, "_DRAIN_GRACE_S", 0.05)
        patch.setattr(discord_bot, "_DRAIN_NOTICES_S", 0.05)
        patch.setattr(discord_bot, "_DRAIN_CLEANUP_S", cleanup_s)
        patch.setattr(discord_bot, "_DRAIN_CARD_EDITS_S", 0.05)
        async with hang_limit("the drain"):
            await room.bot._drain_and_close()  # pyright: ignore[reportPrivateUsage]
    assert room.bot._messages.message_pass.closed  # pyright: ignore[reportPrivateUsage]


async def _stop(room: Room, *, cleanup_s: float = 1.0) -> None:
    """A drain, and the database sees that the process is gone."""
    room.bot.close = AsyncMock()  # type: ignore[method-assign]
    await _drain(room, cleanup_s=cleanup_s)
    room.bot.close.assert_awaited_once()
    await room.sql(
        "UPDATE message_workers SET last_seen_at = NULL WHERE owner_key = :key", key=room.me
    )


async def _scan(room: Room) -> None:
    await room.bot._replay_missed_messages()  # pyright: ignore[reportPrivateUsage]
    await room.settle()


# --- The stop ---


@pytest.mark.parametrize("replay", [0, 15])
async def test_a_stop_ends_or_leaves_what_waits_behind_a_running_turn(
    db_committing_engine: AsyncEngine, db_clean: None, replay: int
) -> None:
    async with open_room(db_committing_engine, replay_minutes=replay) as old:
        thread, running = old.thread(), asyncio.Event()

        async def script(turn: Turn) -> None:
            await turn.card()
            running.set()
            await asyncio.Event().wait()

        old.script = script
        first, queued = (old.message(words, where=thread) for words in ("first", "queued"))
        task = asyncio.create_task(old.bot.on_message(first))
        async with hang_limit("the running turn"):
            await running.wait()
        await old.bot.on_message(queued)
        await _stop(old)
        await asyncio.gather(task, return_exceptions=True)
        assert len(old.turns) == 1 and await old.row(first) == CARD
        assert await old.row(queued) == (WAITS if replay else TOLD)
        assert old.told(thread) == ["card", *([] if replay else [FAILED_NOTICE])]

        async with open_room(db_committing_engine, replay_minutes=replay) as new:
            new.channels[thread.id] = thread
            new.history_is(first, queued)
            await _scan(new)
            await new.pass_once()
            assert [turn.text for turn in new.turns] == (["queued"] if replay else [])
            assert await new.row(queued) == (CARD if replay else (True, "failed", True, False))
            assert len(new.told(thread)) == 2


@pytest.mark.parametrize("replay", [0, 15])
async def test_an_opening_mention_in_a_thread_that_went_away_is_closed_by_the_stop(
    db_committing_engine: AsyncEngine, db_clean: None, replay: int
) -> None:
    """The next process would open a new thread for it, or write into the parent channel."""
    async with open_room(db_committing_engine, replay_minutes=replay) as old:
        thread, running = old.thread(), asyncio.Event()
        opener = old.message("<@999> opener")

        async def script(turn: Turn) -> None:
            if turn.message is opener:
                await turn.open(thread)
            await turn.card()
            running.set()
            await asyncio.Event().wait()

        old.script = script
        first, queued = (old.message(words, where=thread) for words in ("first", "queued"))
        task = asyncio.create_task(old.bot.on_message(first))
        async with hang_limit("the running turn"):
            await running.wait()
        await old.bot.on_message(queued)
        await old.bot.on_message(opener)
        old.bot._thread_stops.signal(thread.id, reason="gone", code=10003, phase="event")  # pyright: ignore[reportPrivateUsage]
        await _stop(old)
        await asyncio.gather(task, return_exceptions=True)
        gone = (True, "refused", True, True)
        assert [await old.row(m) for m in (queued, opener)] == [gone, gone]
        assert old.told() == [] and old.told(thread) == ["card"]


async def test_a_mention_during_the_stop_is_stored_for_the_next_process(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as old:
        old.bot.draining = True
        old.bot._messages.stop()  # pyright: ignore[reportPrivateUsage]
        plain, stop = old.message(), old.message("<@999> stop")
        await old.bot.on_message(plain)
        await old.bot.on_message(stop)
        await old.bot.on_message(old.message(), startup_replay=True)
        assert await old.row(plain) == WAITS and await old.row(stop) is None
        assert old.told() == [] and old.turns == []
        await _stop(old)
        late = old.message()
        await old.bot.on_message(late)
        assert await old.row(late) is None, "nobody would be left to finish storing it"
        async with open_room(db_committing_engine) as new:
            await new.pass_once()
            await new.pass_once()
            assert new.told() == [FAILED_NOTICE] and await new.row(plain) == TOLD


async def test_a_mention_while_the_stop_cancels_its_turns_is_not_stored(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """It arrives too late to be joined, so its claim could outlive the database's client."""
    async with open_room(db_committing_engine) as room:
        running, late = asyncio.Event(), room.message(author=BOB)

        async def script(turn: Turn) -> None:
            await turn.open(room.thread())
            await turn.card()
            running.set()
            try:
                await asyncio.Event().wait()
            finally:
                await room.bot.on_message(late)

        room.script = script
        task = asyncio.create_task(room.bot.on_message(room.message()))
        async with hang_limit("the running turn"):
            await running.wait()
        await _stop(room)
        await asyncio.gather(task, return_exceptions=True)
        assert await room.row(late) is None and room.told() == []


async def test_a_mention_for_a_workflow_is_not_stored_as_chat_during_the_stop(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine, replay_minutes=15) as old:
        await old.workflow_listens()
        old.bot.draining = True
        anchor, known, unknown = old.message(), old.message(), old.message(author=BOB)
        people = "SELECT count(*) FROM platform_principals"
        before = await old.sql(people)
        await old.bot.on_message(known)
        await old.bot.on_message(unknown)
        assert await old.row(known) is None and await old.row(unknown) is None
        assert await old.workflow_starts() == 0 and await old.sql(people) == before
        await old.left_by("writer", anchor, handled=True, ending="card")
        async with open_room(db_committing_engine, replay_minutes=15) as new:
            new.channels[CHANNEL] = known.channel
            new.history_is(known)
            await _scan(new)
            assert await new.workflow_starts() == 1 and new.turns == []


async def test_a_look_for_workflows_that_fails_during_the_stop_stores_nothing(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        room.bot.draining = True
        message = room.message()
        room.faults.fail_statement("workflow_trigger")
        await room.bot.on_message(message)
        assert room.faults.broken == 1 and await room.row(message) is None


async def test_what_no_workflow_takes_is_stored_although_one_listens_to_everything(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """A button's message and another bot's are never a workflow's, so they are chat."""
    async with open_room(db_committing_engine) as room:
        await room.workflow_listens()
        by_a_bot = room.message()
        by_a_bot.author.bot = True
        assert not await room.bot._workflow_would_take(by_a_bot, mentioned=True)  # pyright: ignore[reportPrivateUsage]
        assert await room.bot._workflow_would_take(room.message(), mentioned=True)  # pyright: ignore[reportPrivateUsage]


async def test_a_reader_that_stops_asks_the_database_nothing(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine, mode="reader") as room:
        room.bot.draining = True
        room.faults.away = True
        await room.bot.on_message(room.message())
        assert room.told() == []


async def test_a_claim_that_waits_when_admissions_are_cut_off_says_nothing(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        message = room.message()
        await room.left_by("writer", message)
        async with room.row_locked(message):
            arriving = asyncio.create_task(room.bot.on_message(message))
            await room.waits_for_a_lock()
            await _stop(room, cleanup_s=5.0)
            assert arriving.done(), "the stop joined it"
        assert room.told() == [] and room.turns == []
        row = await room.row(message)
        assert row is not None and row[:3] == (False, None, False)


async def test_a_second_caller_waits_for_the_same_stop(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        closing, go_on = asyncio.Event(), asyncio.Event()

        async def close() -> None:
            closing.set()
            await go_on.wait()

        room.bot.close = AsyncMock(side_effect=close)  # type: ignore[method-assign]
        first = asyncio.create_task(_drain(room))
        async with hang_limit("the client's close"):
            await closing.wait()
        second = asyncio.create_task(room.bot._drain_and_close())  # pyright: ignore[reportPrivateUsage]
        first.cancel()
        await asyncio.gather(first, return_exceptions=True)
        assert first.cancelled() and not second.done()
        go_on.set()
        await second
        room.bot.close.assert_awaited_once()
        assert room.bot._messages.message_pass.closed  # pyright: ignore[reportPrivateUsage]


async def test_the_record_closes_before_the_client_also_when_the_queue_fails_to(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        messages = room.bot._messages  # pyright: ignore[reportPrivateUsage]
        closed: list[bool] = []
        assert messages.queue is not None
        real = messages.queue.close

        async def fails(**_: Any) -> None:
            await real(within_s=0.1)
            raise RuntimeError("the queue broke")

        messages.queue.close = fails  # type: ignore[method-assign]

        async def close() -> None:
            closed.append(messages.message_pass.closed)

        end = room.bot.close
        room.bot.close = AsyncMock(side_effect=close)  # type: ignore[method-assign]
        await _drain(room)
        messages.queue.close = real  # type: ignore[method-assign]
        assert closed == [True]
        await end()
        assert room.bot.is_closed(), "that failure does not keep the client open"


async def test_a_turn_that_fails_after_the_record_closed_says_nothing(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        thread = room.thread()

        async def script(_turn: Turn) -> None:
            await room.bot._messages.close()  # pyright: ignore[reportPrivateUsage]
            raise RuntimeError("the turn broke")

        room.script = script
        message = room.message(where=thread)
        await room.bot.on_message(message)
        assert room.told(thread) == [] and await room.row(message) == WAITS


async def test_the_longest_stop_fits_before_the_kill() -> None:
    """Docker kills after 90 s. The record closes beside the card edits, and can need one second
    more to roll back what its queue had under way. Then the runtime waits for late turns."""
    before, cards = sum(LONGEST[:3]), LONGEST[3]
    record = message_lifecycle.CLOSE_QUEUE_S + 1.0 + message_lifecycle.CLOSE_PASS_S
    late = running._CLOSE_S  # pyright: ignore[reportPrivateUsage]
    assert (before + cards, before + max(cards, record) + late) == (80.0, 88.0)


@pytest.mark.parametrize("mode", ["writer", "reader"])
async def test_a_close_without_a_drain_ends_the_pass(
    db_committing_engine: AsyncEngine, db_clean: None, mode: str
) -> None:
    """A gateway that gives up closes its client, and no signal ever comes."""
    async with open_room(db_committing_engine, mode=mode) as room:
        messages = room.bot._messages  # pyright: ignore[reportPrivateUsage]
        messages.start_pass()
        loops = messages.loops()
        async with hang_limit("the client's close"):
            closing = asyncio.gather(room.bot.close(), room.bot.close())
            turns = room.bot.runtime.turn_deps.running_turns
            await asyncio.sleep(0)  # each runs up to its first wait
            assert turns.shutting_down, "a turn cut short from here on keeps its marker"
            await closing
        assert len(loops) == 1 and all(loop.done() for loop in loops)
        assert messages.message_pass.closed and room.bot.is_closed()
        assert room.bot.draining, "nothing new is taken either"


@pytest.mark.parametrize("mode", ["writer", "reader"])
async def test_a_close_that_is_given_up_before_its_first_step_still_ends_the_record(
    db_committing_engine: AsyncEngine, db_clean: None, mode: str
) -> None:
    async with open_room(db_committing_engine, mode=mode) as room:
        messages: Any = room.bot._messages  # pyright: ignore[reportPrivateUsage]
        messages.start_pass()
        given_up = asyncio.create_task(room.bot.close_record())
        await asyncio.sleep(0)  # up to its first wait
        assert not messages._close_task.done() and not messages.message_pass.closed
        given_up.cancel()  # the task that closes exists, and has not run yet
        await asyncio.gather(given_up, return_exceptions=True)
        assert given_up.cancelled()
        async with hang_limit("the close"):  # as `main()` asks before the owner key goes back
            await room.bot.close_record()
        assert messages._close_task.done() and not messages._close_task.cancelled()
        assert messages.message_pass.closed and not messages.loops()


async def test_a_close_without_a_drain_waits_for_a_round_that_still_ends(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        messages = room.bot._messages  # pyright: ignore[reportPrivateUsage]
        asks, unwound = asyncio.Event(), asyncio.Event()

        async def hangs() -> None:
            asks.set()
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.Event().wait()
            while not messages.message_pass.closed:
                await asyncio.sleep(0)
            for _ in range(200):
                await asyncio.sleep(0)
            unwound.set()

        messages.message_pass.run_once = hangs  # type: ignore[method-assign]
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(message_lifecycle, "PASS_INTERVAL_S", 0.0)
            messages.start_pass()
            (loop,) = messages.loops()
            async with hang_limit("the round"):
                await asks.wait()
        await room.bot.close()
        assert unwound.is_set() and loop.done()


async def test_a_round_that_hangs_ends_at_the_stop_and_is_joined_with_the_turns(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        messages = room.bot._messages  # pyright: ignore[reportPrivateUsage]
        asks, unwound = asyncio.Event(), asyncio.Event()

        async def hangs() -> None:
            asks.set()
            for _ in range(2):  # cancelled at the stop, and still ending at the last wait
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.Event().wait()
            for _ in range(50):
                await asyncio.sleep(0)
            unwound.set()

        messages.message_pass.run_once = hangs  # type: ignore[method-assign]
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(message_lifecycle, "PASS_INTERVAL_S", 0.0)
            messages.start_pass()
            (loop,) = messages.loops()
            async with hang_limit("the round"):
                await asks.wait()
        joined: list[bool] = []
        finish = messages.close

        async def close() -> None:
            joined.append(unwound.is_set() and loop.done())
            await finish()

        messages.close = close  # type: ignore[method-assign]
        await _stop(room)
        assert joined == [True], "it was over before the record began to close"


async def test_a_signal_ends_the_intake_in_its_own_step(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """Whatever the loop runs next, the drain's task or a message, finds the process stopping."""
    async with open_room(db_committing_engine) as room:
        bot, stop, started = room.bot, asyncio.Event(), asyncio.Event()
        bot._drain_and_close = AsyncMock()  # type: ignore[method-assign]
        for connected in (False, True):
            bot.draining = False
            turns = bot.runtime.turn_deps.running_turns
            turns._shutting_down = False  # pyright: ignore[reportPrivateUsage]
            if connected:
                started.set()
            stop_on_signal(bot, stop, started)
            assert bot.draining and not bot._messages.may_act() and stop.is_set()  # pyright: ignore[reportPrivateUsage]
            assert turns.shutting_down, "before the drain's task first runs"
            await asyncio.sleep(0)
            assert bot._drain_and_close.await_count == int(connected)


@pytest.mark.parametrize("workflow", [True, False])
@pytest.mark.parametrize("how", ["arrives", "scanned"])
async def test_a_stop_during_an_arrivals_first_look_starts_nothing(
    db_committing_engine: AsyncEngine, db_clean: None, workflow: bool, how: str
) -> None:
    async with open_room(db_committing_engine, replay_minutes=15) as room:
        if workflow:
            await room.workflow_listens()
        look = room.bot._routed_as_chat  # pyright: ignore[reportPrivateUsage]

        async def stops(*args: Any, **given: Any) -> bool:
            found = await look(*args, **given)
            room.bot.stop_intake()
            return found

        room.bot._routed_as_chat = stops  # type: ignore[method-assign]
        message = room.message()
        await room.bot.on_message(message, startup_replay=how == "scanned")
        await room.settle()
        stored = how == "arrives" and not workflow
        assert await room.row(message) == (WAITS if stored else None)
        assert await room.workflow_starts() == 0 and room.turns == [] and room.told() == []


async def test_a_stop_before_a_turns_admission_leaves_the_message_waiting(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine, replay_minutes=15) as room:

        async def script(turn: Turn) -> None:
            room.bot.stop_intake()
            await DaimonBot._orchestrate(  # pyright: ignore[reportPrivateUsage]
                room.bot, turn.message, str(GUILD), TENANT, **turn.given
            )

        room.script = script
        opening, in_thread = room.message(), room.message(where=room.thread())
        await room.bot.on_message(opening)
        assert await room.row(opening) == WAITS and room.told() == []
        assert len(room.turns) == 1
        await room.bot.on_message(in_thread)
        assert await room.row(in_thread) == WAITS and len(room.turns) == 1


async def test_a_scan_reads_no_channel_once_the_process_stops(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine, replay_minutes=15) as room:
        message = room.message()
        await room.left_by("writer", message, **DEAD)
        room.history_is(message)
        room.bot.stop_intake()
        await _scan(room)
        message.channel.history.assert_not_called()


@pytest.mark.parametrize(
    "stops",
    ["fetching the channel", "reading the first server", "reading a server with no channels"],
)
async def test_a_scan_that_waits_when_the_process_stops_reads_nothing_more(
    db_committing_engine: AsyncEngine, db_clean: None, stops: str
) -> None:
    async with open_room(db_committing_engine, replay_minutes=15) as room:
        message, other = room.message(), MagicMock(spec=discord.Guild)
        other.id = GUILD + 1
        empty = stops == "reading a server with no channels"
        if not empty:
            await room.left_by("writer", message, **DEAD)
        room.history_is(message)
        bot: Any = room.bot
        asked: list[int] = []
        fetched: list[int] = []
        bot._connection._guilds[other.id] = other

        async def serves_now(guild_id: int) -> bool:
            asked.append(guild_id)
            if stops != "fetching the channel":
                bot.stop_intake()
            return guild_id == GUILD

        async def fetch(channel_id: int) -> Any:
            fetched.append(channel_id)
            bot.stop_intake()
            return message.channel

        bot.serves_now, bot.get_channel, bot.fetch_channel = serves_now, lambda _id: None, fetch
        await _scan(room)
        message.channel.history.assert_not_called()
        assert asked == [GUILD]
        assert len(fetched) == (1 if stops == "fetching the channel" else 0)
        assert await room.row(message) == (None if empty else (False, None, False, False))


async def test_a_mention_whose_workflow_would_start_during_the_stop_starts_none(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """Nor is it stored as chat: the next process's replay can start the workflow."""
    async with open_room(db_committing_engine, replay_minutes=15) as room:
        await room.workflow_listens()
        events = "INSERT INTO workflow_trigger_events"
        room.faults.at_statement(events, room.bot.stop_intake)
        message = room.message(author=ALICE)
        await room.bot.on_message(message)
        assert room.bot.draining, "the stop came while the event was written"
        assert await room.sql("SELECT count(*) FROM workflow_trigger_events") == 0
        assert await room.row(message) is None and room.turns == [] and room.told() == []


async def test_talk_during_the_stop_costs_no_look_for_workflows(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """Only what would be stored as chat is asked about: a mention, or a reply to the bot."""
    async with open_room(db_committing_engine) as room:
        asked: list[Any] = []

        async def takes(message: Any, *, mentioned: bool) -> bool:
            asked.append(message)
            return True

        room.bot._workflow_would_take = takes  # type: ignore[method-assign]
        room.bot.stop_intake()
        talk = room.message("just talking", where=room.thread(), mentions=False)
        mention = room.message()
        await room.bot.on_message(talk)
        await room.bot.on_message(mention)
        assert asked == [mention]
        assert await room.row(talk) is None and await room.row(mention) is None


@pytest.mark.parametrize("closes", ["before", "during the last look"])
@pytest.mark.parametrize("fails", ["the look", "the claim"])
async def test_a_failure_that_ends_after_the_record_closed_tells_nobody(
    db_committing_engine: AsyncEngine, db_clean: None, fails: str, closes: str
) -> None:
    async with open_room(db_committing_engine) as room:
        name = "_end_prologue_failure" if fails == "the look" else "_claim_in_doubt"
        handler, closed = getattr(room.bot, name), list[bool]()
        messages: Any = room.bot._messages  # pyright: ignore[reportPrivateUsage]
        ask = room.bot._may_send_once  # pyright: ignore[reportPrivateUsage]

        async def last_look(*args: Any) -> Any:
            allowed = await ask(*args)
            closed.append(True)
            messages.closing = True
            return allowed

        async def too_late(*args: Any, **given: Any) -> None:
            if closes == "before":
                closed.append(True)
                messages.closing = room.faults.away = True
            else:
                room.bot._may_send_once = last_look  # type: ignore[method-assign]
                if fails == "the claim":
                    room.faults.fail_statement(CLAIM)
            await handler(*args, **given)

        setattr(room.bot, name, too_late)
        if fails == "the look":
            room.faults.fail_statement("SELECT tenants.id,", after=1)  # the workflows look first
        else:
            room.faults.fail_statement(CLAIM)
        await room.bot.on_message(room.message())
        assert closed == [True] and room.told() == [] and room.turns == []


# --- The start ---


async def test_a_start_that_fails_before_its_scan_keeps_nothing_back(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine, replay_minutes=15) as room:
        assert await _holds(room, 1)
        bot: Any = room.bot
        bot._remember_served_channels = AsyncMock(side_effect=RuntimeError("no answer"))
        with pytest.raises(RuntimeError):
            await bot.on_ready()
        assert await _holds(room, 0)


@pytest.mark.parametrize("second", ["scans", "fails"])
async def test_a_ready_that_is_overtaken_leaves_the_hold_to_the_one_that_scans(
    db_committing_engine: AsyncEngine, db_clean: None, second: str
) -> None:
    async with open_room(db_committing_engine, replay_minutes=15) as room:
        bot: Any = room.bot
        slow, go_on, scanned = asyncio.Event(), asyncio.Event(), asyncio.Event()
        calls: list[int] = []

        async def remember() -> None:
            calls.append(1)
            if len(calls) == 1:
                slow.set()
                await go_on.wait()
            elif second == "fails":
                raise RuntimeError("no answer")

        bot._remember_served_channels = remember
        bot._replay_missed_messages = scanned.wait
        bot._start_room_write_card_recovery = AsyncMock()
        bot._retire_orphaned_turns = AsyncMock()

        async def ready() -> None:
            # What follows the scan's start is not faked here.
            with contextlib.suppress(Exception):
                await bot.on_ready()

        overtaken = asyncio.create_task(ready())
        async with hang_limit("the two ready events"):
            await slow.wait()
            await ready()
            assert await _holds(room, 1), "the other one failed, or its scan reads"
            go_on.set()
            await overtaken
            assert await _holds(room, 1), "the scan still reads"
            scanned.set()
            await room.settle()
        assert await _holds(room, 0)


async def test_a_second_ready_event_starts_no_second_pass_and_no_second_scan(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """The scan's hold stays in force until that one scan is over."""
    async with open_room(db_committing_engine, replay_minutes=15) as room:
        waiting = room.message(where=room.thread())
        await room.left_by("writer", waiting, **DEAD)
        reading, go_on, scans = asyncio.Event(), asyncio.Event(), list[int]()

        async def scan() -> None:
            scans.append(1)
            reading.set()
            await go_on.wait()

        bot: Any = room.bot
        bot._replay_missed_messages = scan
        bot._remember_served_channels = AsyncMock()
        bot._start_room_write_card_recovery = AsyncMock()
        bot._retire_orphaned_turns = AsyncMock(side_effect=lambda: None)
        bot._audience_sync = SimpleNamespace(connected=lambda: None)
        bot._start_audience_renewal = lambda: None
        bot._member_reload = SimpleNamespace(done=lambda: False)

        async def ready() -> None:
            # What follows the scan's start is not faked here.
            with contextlib.suppress(Exception):
                await room.bot.on_ready()

        events = [asyncio.create_task(ready()) for _ in range(2)]
        async with hang_limit("the scan"):
            await reading.wait()
        loops = {bot._messages._loop_task}
        await asyncio.sleep(0)
        loops.add(bot._messages._loop_task)
        await room.pass_once()
        assert room.told(waiting.channel) == [], "the scan may still answer it"
        assert scans == [1] and len(loops) == 1
        go_on.set()
        await asyncio.gather(*events)
        assert await eventually(lambda: _hold_is_open(room))
        await room.pass_once()
        assert room.told(waiting.channel) == [FAILED_NOTICE]


async def _hold_is_open(room: Room) -> bool:
    return not room.bot._messages._holds  # pyright: ignore[reportPrivateUsage]


async def test_a_start_hold_opens_by_itself_when_its_scan_never_ends(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine, replay_minutes=15) as room:
        messages = room.bot._messages  # pyright: ignore[reportPrivateUsage]
        start, other = room.bot._start_hold, messages.hold_back(limit_s=None)  # pyright: ignore[reportPrivateUsage]
        assert start is not None
        start.limit(0.0)
        assert await eventually(lambda: _holds(room, 1)), "only its own"
        start.open()
        assert messages._holds == {other}  # pyright: ignore[reportPrivateUsage]


async def _holds(room: Room, number: int) -> bool:
    return len(room.bot._messages._holds) == number  # pyright: ignore[reportPrivateUsage]


async def test_a_scan_answers_what_it_fetched_and_the_pass_tells_the_rest(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine, replay_minutes=15) as room:
        thread = room.thread()
        fetched = [room.message(words, where=thread, author=ALICE) for words in ("one", "two")]
        missed = room.message("missed", where=thread)
        for message in (*fetched, missed):
            await room.left_by("writer", message, **DEAD)
        room.history_is(*fetched)
        room.bot._start_hold.open()  # type: ignore[union-attr]
        seen: list[list[str]] = []

        async def script(turn: Turn) -> None:
            await room.pass_once()
            seen.append(room.told(thread))
            await turn.card()

        room.script = script
        await _scan(room)
        assert [turn.text for turn in room.turns] == ["one", "two"]
        assert seen == [[FAILED_NOTICE], [FAILED_NOTICE, "card"]], "the other fetched one is kept"
        assert [await room.row(m) for m in (*fetched, missed)] == [CARD, CARD, TOLD]


async def test_a_fetched_message_that_fails_leaves_the_next_one_its_turn(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine, replay_minutes=15) as room:
        thread = room.thread()
        one, two = (room.message(words, where=thread) for words in ("one", "two"))
        await room.left_by("writer", room.message(where=thread, minutes_ago=5), **DEAD)
        room.history_is(one, two)
        look = room.bot._routed_as_chat  # pyright: ignore[reportPrivateUsage]

        async def fails_for_one(message: Any, guild_id: int, **given: Any) -> bool:
            assert message is not one, "its delivery breaks"
            return await look(message, guild_id, **given)

        room.bot._routed_as_chat = fails_for_one  # type: ignore[method-assign]
        await _scan(room)
        assert [turn.text for turn in room.turns] == ["two"]
        assert await room.row(one) is None and await room.row(two) == CARD


NOTHING: list[str] = []
UNSURE = (True, "unknown", True, True)
_OLD = (False, None, False, False)
_REOPENED = (False, "failed", True, False)


@pytest.mark.parametrize(
    ("by", "left", "reader", "reader_scans", "writer", "writer_scans"),
    [
        ("writer", {}, *[([FAILED_NOTICE], TOLD)] * 3, (["card"], CARD)),
        ("writer", {"offered_intent_id": uuid.uuid4()}, *[([UNSURE_NOTICE], UNSURE)] * 4),
        ("writer", {"ending": "failed", "handled": True}, *[([FAILED_NOTICE], TOLD)] * 4),
        ("writer", {"ending": "card"}, *[([FAILED_NOTICE], TOLD)] * 3, (["card"], CARD)),
        ("writer", {"ending": "failed", "shown": True}, *[(NOTHING, _REOPENED)] * 3, (["card"], CARD)),
        ("writer", {"ending": "taken", "handled": True}, *[(NOTHING, (True, "taken", False, False))] * 4),
        ("reader", {"handled": True}, *[(NOTHING, (True, None, False, False))] * 4),
        ("reader", {}, (NOTHING, _OLD), (["turn"], (True, None, False, True)), (NOTHING, _OLD), (["card"], CARD)),
        (None, {}, (NOTHING, _OLD), (["turn"], (True, None, False, True)), (NOTHING, _OLD), (["card"], CARD)),
    ],
    ids=["waiting", "offered", "failed", "its card reopened by an old release",
         "a told failure reopened by an old release", "taken", "answered by a reader",
         "waiting for a reader", "waiting for an old release"],
)  # fmt: skip
async def test_who_finishes_what_a_dead_process_left(
    db_committing_engine: AsyncEngine, db_clean: None, by: str | None, left: dict[str, Any],
    reader: Any, reader_scans: Any, writer: Any, writer_scans: Any,
) -> None:  # fmt: skip
    """One message of each kind, met by this release with the switch off and on."""
    shown = {"shown_at": discord.utils.utcnow()} if left.get("shown") else {}
    columns = {name: value for name, value in left.items() if name != "shown"} | shown
    for mode, replay, (said, row) in (
        ("reader", 0, reader), ("reader", 15, reader_scans),
        ("writer", 0, writer), ("writer", 15, writer_scans),
    ):  # fmt: skip
        async with open_room(db_committing_engine, mode=mode, replay_minutes=replay) as room:
            thread = room.thread()
            message = room.message(where=thread)
            await room.left_by(by, message, **({} if by is None else DEAD), **columns)
            room.history_is(message)
            if replay:
                await _scan(room)
                if (hold := room.bot._start_hold) is not None:  # pyright: ignore[reportPrivateUsage]
                    hold.open()  # as the end of the start's scan does
            await room.pass_once()
            await room.settle()
            told = room.told(thread) or ["turn" for _ in room.turns]
            assert (mode, replay, told, await room.row(message)) == (mode, replay, said, row)


async def test_a_fetched_message_that_grows_too_old_goes_back_to_the_pass(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine, replay_minutes=60) as room:
        thread = room.thread()
        young, old = (room.message(words, where=thread) for words in ("young", "old"))
        # The bot reads its age once more when its turn comes; this one is 60 minutes then.
        old.id = snowflake(minutes_ago=60) + (1 << 22) * 200
        young.id = snowflake()
        for message in (young, old):
            await room.left_by("writer", message, **DEAD)
        fetched = discord_bot.Fetched(
            room.bot._messages.held,  # pyright: ignore[reportPrivateUsage]
            [young, old],
            too_old_s=3600,
        )
        assert room.holds(young) and room.holds(old)
        assert await eventually(lambda: _let_go(room, old))
        assert not fetched.begin(old) and fetched.begin(young)
        fetched.clear()
        assert not room.holds(young)


async def _let_go(room: Room, message: Any) -> bool:
    return not room.holds(message)


async def test_cancelling_one_channels_replay_keeps_the_messages_of_the_others(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine, replay_minutes=15) as room:
        one, two = (room.message(where=room.thread()) for _ in range(2))
        for message in (one, two):
            await room.left_by("writer", message, **DEAD)
        room.history_is(one, two)
        room.bot._start_hold.open()  # type: ignore[union-attr]
        before = set(room.bot._bg_tasks)  # pyright: ignore[reportPrivateUsage]
        await room.bot._replay_missed_messages()  # pyright: ignore[reportPrivateUsage]
        dispatches = [t for t in room.bot._bg_tasks if t not in before]  # pyright: ignore[reportPrivateUsage]
        assert room.holds(one) and room.holds(two)
        first = next(t for t in dispatches if not t.done())
        first.cancel()
        await asyncio.gather(first, return_exceptions=True)
        assert [room.holds(one), room.holds(two)].count(True) <= 1
        await room.settle()
        assert not room.holds(one) and not room.holds(two)
        await room.pass_once()
        rows = sorted([str(await room.row(one)), str(await room.row(two))])
        assert rows == sorted([str(CARD), str(TOLD)])


async def test_messages_of_a_card_that_never_went_up_are_answered_once(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """Recovery reopens them; until the scan is over the pass must not tell their sender."""
    async with open_room(db_committing_engine, replay_minutes=15) as room:
        thread = room.thread()
        lost, other = (room.message(words, where=thread) for words in ("lost", "other"))
        room.bot._start_hold.open()  # type: ignore[union-attr]
        intent = await _unposted_intent(room, str(thread.id))
        await room.left_by(
            "writer", lost, **DEAD, handled=True, ending="card", turn_card_intent_id=intent.id
        )
        await room.left_by("writer", other, **DEAD)
        rounds: list[list[str]] = []
        bot: Any = room.bot
        bot.wait_until_ready = AsyncMock()

        async def reconcile(_intent: TurnCardIntentRow, *, restarted: bool) -> None:
            assert restarted
            await room.sql(
                "UPDATE discord_message_admissions SET handled = false, ending = NULL"
                " WHERE message_id = :id",
                id=str(lost.id),
            )
            await room.pass_once()
            rounds.append(room.told(thread))

        bot._reconcile_turn_card_intent = reconcile
        room.history_is(lost)
        await bot._reconcile_boot_turn_cards([intent])
        await room.settle()
        assert rounds == [[FAILED_NOTICE]], "only the other dead writer's message"
        assert [turn.text for turn in room.turns] == ["lost"]
        assert room.told(thread) == [FAILED_NOTICE, "card"]
        assert await room.row(lost) == CARD and await room.row(other) == TOLD
        assert not bot._messages._holds


@pytest.mark.parametrize("left", ["card unknown", "card known", "by a reader"])
async def test_a_card_that_cannot_be_looked_for_still_leaves_its_sender_told(
    db_committing_engine: AsyncEngine, db_clean: None, left: str
) -> None:
    """Discord may have accepted the card just before its process died, and the bot may not
    read that thread now: nobody can close the card, and no turn ran."""
    async with open_room(db_committing_engine, replay_minutes=15) as room:
        bot: Any = room.bot
        bot.wait_until_ready = AsyncMock()
        bot._start_hold.open()
        message = room.message(where=(thread := room.thread()))
        denied = MagicMock(status=403, reason="Forbidden")
        thread.history = MagicMock(
            side_effect=discord.Forbidden(denied, {"code": 50001, "message": "Missing Access"})
        )
        intent = await _unposted_intent(room, str(thread.id))
        ending = {} if left == "by a reader" else {"ending": "card"}
        await room.left_by(
            "reader" if left == "by a reader" else "writer",
            message,
            **DEAD,
            **ending,
            handled=True,
            turn_card_intent_id=intent.id,
        )
        if left == "card known":  # then its turn ran, or may have
            async with room.sessions.begin() as session:
                await record_turn_card_message(session, id=intent.id, message_id="77")
                found = await get_turn_card_intent(session, id=intent.id)
            assert found is not None
            intent = found
        await bot._reconcile_boot_turn_cards([intent])
        await room.pass_once()
        await room.settle()
        told = left == "card unknown"
        assert room.told(thread) == ([FAILED_NOTICE] if told else [])
        assert (await room.row(message) == TOLD) is told
        # A later start that can read the thread finds no card: the message stays ended.
        async with room.sessions.begin() as session:
            await retire_turn_card_intent(
                session, id=intent.id, expected_message_id=intent.message_id
            )
            await release_unposted_messages(session, intent_id=intent.id)
        assert (await room.row(message) == TOLD) is told
        assert room.turns == []


async def test_an_answer_that_was_shown_stays_the_only_one_after_a_crash(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """The process died right after the answer, with its marker, its card and the next message
    still open. The next start closes what the answer ended, and nothing of it reaches the
    person again; the message behind it is still owed an ending, and gets one."""
    async with open_room(db_committing_engine, replay_minutes=15) as room:
        bot: Any = room.bot
        router = MARouter()
        router.add_session(ma_session(id="sesn_answered", status="idle"))
        router.add("GET", r"/v1/sessions/sesn_answered/events", lambda _r, _m: list_response([]))
        bot.runtime = replace(bot.runtime, anthropic=build_fake_anthropic(router.dispatch))
        thread = room.thread()
        answered, behind = (room.message(words, where=thread) for words in ("asked", "behind"))
        reply = room.message("The answer", where=thread, author=999, mentions=False)
        reply.embeds, reply.components, reply.edit = [], [], AsyncMock()
        thread.fetch_message = AsyncMock(return_value=reply)
        intent = await _unposted_intent(room, str(thread.id))
        dead = await room.left_by(
            "writer", answered, **DEAD, handled=True, ending="card", turn_card_intent_id=intent.id
        )
        await room.left_by("writer", behind, **DEAD)
        async with room.sessions.begin() as session:
            await record_turn_card_message(session, id=intent.id, message_id=str(reply.id))
            ran = await new_thread_session(
                session, tenant_id=TENANT, thread_id=str(thread.id), ma_session_id="sesn_answered"
            )
            await mark_turn_active(
                session,
                id=ran.id,
                active_turn_message_id=str(reply.id),
                now=discord.utils.utcnow(),
                owner_key=dead,
            )
        room.history_is(answered, reply)  # the scan does not see the one behind

        bot.wait_until_ready = AsyncMock()
        bot._turn_card_periodic_started = True
        bot.start_orphan_recovery()
        await room.settle()
        bot._start_hold.open()
        await _scan(room)
        await room.pass_once()
        await room.settle()

        reply.edit.assert_not_awaited()
        assert room.turns == [] and room.told(thread) == [FAILED_NOTICE], "for the one behind"
        assert await room.row(answered) == (True, "card", False, False), "ended by its card"
        assert await room.row(behind) == TOLD
        async with room.sessions() as session:
            assert await list_orphaned_turns(session, platform="discord") == []
            closed = await get_turn_card_intent(session, id=intent.id)
        assert closed is not None and closed.status == "retired"


async def _unposted_intent(room: Room, thread_id: str) -> TurnCardIntentRow:
    async with room.sessions.begin() as session:
        return await create_turn_card_intent(
            session,
            tenant_id=TENANT,
            platform="discord",
            thread_id=thread_id,
            turn_token=uuid.uuid4(),
            channel_id="789",
            owner_key=5,
        )


@pytest.mark.parametrize("member", [True, False])
async def test_debts_are_given_up_only_with_a_server_the_bot_left(
    db_committing_engine: AsyncEngine, db_clean: None, member: bool
) -> None:
    async with open_room(db_committing_engine) as room:
        anchor, debt = room.message(), room.message()
        day_ago = discord.utils.utcnow() - timedelta(hours=25)
        decided = {"handled": True, "decided_at": day_ago, "created_at": day_ago}
        await room.left_by("writer", anchor, **DEAD, **decided, ending="card")
        await room.left_by("writer", debt, **DEAD, **decided, ending="failed")
        bot: Any = room.bot
        bot.is_ready = lambda: True
        if not member:
            bot._connection._guilds.clear()
        await bot._prune_message_admissions()
        assert (await room.row(debt) is None) is (not member)
        bot._connection._guilds[room.guild.id] = room.guild
        await room.pass_once()
        assert room.told() == ([FAILED_NOTICE] if member else [])
