"""Where messages are recorded: a turn, its refusals and its failures, from the claim on.

Each test ends with the whole row and with what Slack was asked to show; where a notice is due
it also runs the pass once more, to see that nobody is told twice.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator
from typing import Any

import pytest
from daimon.adapters.slack import app as app_module
from daimon.adapters.slack import message_lifecycle
from daimon.core.turn.notices import FAILED_NOTICE, REFUSED_NOTICE, UNSURE_NOTICE
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from .recorded_slack import (
    ALICE,
    BOB,
    CHANNEL,
    Call,
    Room,
    mention,
    open_room,
    press,
    refusal,
    until,
)

INTENT = "INSERT INTO turn_card_intents"
DECIDE = "UPDATE slack_event_dedup"
TRY_AGAIN = "Something went wrong handling that."


@pytest.fixture
async def room(db_committing_engine: AsyncEngine, db_clean: None) -> AsyncIterator[Room]:
    async with open_room(db_committing_engine) as opened:
        yield opened


ENDINGS = "SELECT ending FROM slack_event_dedup"


async def _intents(room: Room) -> int:
    return await room.sql("SELECT count(*) FROM turn_card_intents")


async def test_an_answered_mention_is_recorded_as_its_cards(room: Room) -> None:
    process, asked = await room.process(), mention()
    await process.hear(asked)
    await process.idle()
    assert await process.row(asked) == (True, "card", False, True)
    assert room.slack.notices() == []
    assert "the answer" in " ".join(room.slack.posts())
    assert not process.holds(asked)


# --- Endings without a turn ---


async def test_an_unreadable_requester_is_refused_and_told(room: Room) -> None:
    process, asked = await room.process(), mention()
    room.slack.refuse("users.info", "user_not_found", always=True)
    await process.hear(asked)
    assert await process.row(asked) == (True, "refused", True, True)
    (notice,) = room.slack.notices(thread=asked["ts"])
    assert "Couldn't check your workspace role" in notice
    assert await _intents(room) == 0
    await process.round()
    assert len(room.slack.notices()) == 1


async def test_a_refusal_that_slack_did_not_take_is_repeated_by_the_pass(room: Room) -> None:
    process, asked = await room.process(), mention()
    room.slack.refuse("users.info", "user_not_found", always=True)
    room.slack.refuse("chat.postMessage", "internal_error")
    await process.hear(asked)
    assert await process.row(asked) == (True, "refused", False, True)
    await process.round()
    assert room.slack.notices(thread=asked["ts"])[1:] == [REFUSED_NOTICE]
    assert await process.row(asked) == (True, "refused", True, True)


async def test_a_full_queue_is_told_to_the_sender_alone(room: Room) -> None:
    process, asked = await room.process(cap=0), mention()
    process.app.turn_queue.max_queued_per_tenant = 0
    await process.hear(asked)
    assert await process.row(asked) == (True, "refused", True, True)
    (told,) = room.slack.of("chat.postEphemeral")
    assert (told.args["user"], told.args["channel"]) == (ALICE, CHANNEL)
    assert "too many chats" in told.text
    assert room.slack.posts() == []


async def test_a_refusal_that_cannot_be_written_is_not_said_and_left_to_the_pass(
    room: Room,
) -> None:
    process, asked = await room.process(), mention()
    room.slack.refuse("users.info", "user_not_found", always=True)
    room.faults.fail_commit(DECIDE)
    await process.hear(asked)
    await process.idle()
    assert room.slack.notices() == []
    assert await process.row(asked) == (False, None, False, True)
    assert not process.holds(asked)
    await process.round()
    assert room.slack.notices(thread=asked["ts"]) == [FAILED_NOTICE]
    assert await process.row(asked) == (True, "failed", True, True)


async def test_a_channel_that_closed_meanwhile_hears_nothing(room: Room) -> None:
    """Protected once its turn was under way: the card is refused, and nobody is told."""
    process, asked = await room.process(), mention()

    async def closes(_: Call) -> dict[str, Any]:
        await room.protect(CHANNEL)
        return {"ok": False, "error": "is_archived"}

    room.slack.on("chat.postMessage", closes)
    await process.hear(asked)
    await process.idle()
    assert room.slack.notices() == []
    assert await process.row(asked) == (True, "failed", True, True)


# --- The hand-over to the card ---


async def test_a_failure_before_the_hand_over_is_told_with_its_cause(room: Room) -> None:
    process, asked = await room.process(), mention()
    room.faults.fail_statement(INTENT)
    await process.hear(asked)
    await process.idle()
    assert await process.row(asked) == (True, "failed", True, True)
    assert len(room.slack.notices(thread=asked["ts"])) == 1
    assert await _intents(room) == 0
    await process.round()
    assert len(room.slack.notices()) == 1


@pytest.mark.parametrize("landed", [False, True])
async def test_a_hand_over_without_an_answer_is_told_once(room: Room, landed: bool) -> None:
    """A process that owns its messages knows that nobody else can answer one, so it does not
    say that it is unsure, however long ago its last heartbeat was."""
    process, asked = await room.process(), mention()
    process.heartbeat.confirmed_at = time.monotonic() - 130
    room.faults.fail_commit(INTENT, landed=landed)
    await process.hear(asked)
    await process.idle()
    (notice,) = room.slack.notices(thread=asked["ts"])
    assert notice != UNSURE_NOTICE
    assert await process.row(asked) == (True, "failed", True, True)
    assert "the answer" not in " ".join(room.slack.posts())
    await process.round()
    assert len(room.slack.notices()) == 1


async def test_a_hand_over_that_takes_too_long_never_commits(
    room: Room, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Its row is locked past the limit; the lock then goes, and no card appears."""
    process, asked = await room.process(), mention()
    reached, go_on = room.slack.hold("users.info")
    running = process.hears(asked)
    await reached.wait()
    with monkeypatch.context() as limits:
        limits.setattr(app_module, "STORE_S", 0.2)
        async with room.row_locked(asked):
            go_on.set()
            await room.waits_for_a_lock()
            await asyncio.sleep(0.3)  # sleep-ok: the lock must outlast the 0.2 s limit
    await running
    await process.idle()
    assert await _intents(room) == 0
    assert await process.row(asked) == (True, "failed", True, True)
    assert len(room.slack.notices()) == 1


async def test_a_decision_that_outlives_its_time_never_commits(
    room: Room, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Its cancel does not stop it: it goes on as soon as nobody waits for it any more."""
    process, asked = await room.process(), mention()
    real, outlived = app_module.decide_at_card, asyncio.Event()

    async def decide(*given: Any, **named: Any) -> Any:
        lost = await real(*given, **named)
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            outlived.set()
        return lost

    monkeypatch.setattr(app_module, "decide_at_card", decide)
    with monkeypatch.context() as limits:
        limits.setattr(app_module, "STORE_S", 1.0)
        await process.hear(asked)
    await process.idle()
    assert outlived.is_set()
    assert await _intents(room) == 0
    assert await process.row(asked) == (True, "failed", True, True)
    assert len(room.slack.notices()) == 1


@pytest.mark.parametrize("side", ["before the write", "after the write"])
async def test_a_stop_during_the_hand_over_takes_it_back(
    room: Room, monkeypatch: pytest.MonkeyPatch, side: str
) -> None:
    """Intent and message go back together, and the message is not read as somebody else's."""
    process, asked = await room.process(), mention()
    real, written = app_module.decide_at_card, list[Any]()

    async def decide(session: AsyncSession, *given: Any, **named: Any) -> Any:
        lost = await real(session, *given, **named)
        written.append((lost, (await session.execute(text(ENDINGS))).scalars().all()))
        if side == "after the write":  # Nothing is committed yet.
            process.app.begin_stop()
        return lost

    monkeypatch.setattr(app_module, "decide_at_card", decide)
    reached, go_on = room.slack.hold("users.info")
    running = process.hears(asked)
    await reached.wait()
    if side == "before the write":
        async with room.row_locked(asked):
            go_on.set()
            await room.waits_for_a_lock()
            process.app.begin_stop()
    else:
        go_on.set()
    await running
    await process.idle()
    if side == "after the write":
        assert written == [(set(), ["card"])], "the write had matched the message"
    else:
        assert [endings for _, endings in written] == [[None]], "nothing was written"
    assert await _intents(room) == 0
    assert await process.row(asked) == (True, "failed", True, True)
    assert room.slack.notices(thread=asked["ts"]) == [FAILED_NOTICE]


async def test_a_message_somebody_else_took_gets_no_card(room: Room) -> None:
    process, asked = await room.process(), mention()
    reached, go_on = room.slack.hold("users.info")
    running = process.hears(asked)
    await reached.wait()
    await room.sql(
        "UPDATE slack_event_dedup SET handled = true, ending = 'failed', shown_at = now()"
    )
    go_on.set()
    await running
    await process.idle()
    assert await _intents(room) == 0
    assert room.slack.posts() == []


async def test_a_refused_card_is_told_once_and_recorded(room: Room) -> None:
    process, asked = await room.process(), mention()
    room.slack.refuse("chat.postMessage")
    await process.hear(asked)
    await process.idle()
    assert await process.row(asked) == (True, "failed", True, True)
    assert len(room.slack.notices(thread=asked["ts"])) == 1
    await process.round()
    assert len(room.slack.notices()) == 1


async def test_a_failure_after_the_commit_is_recorded_also_once_ownership_is_lost(
    room: Room,
) -> None:
    """The process that lost its messages says nothing; the next one tells, once."""
    process, asked = await room.process(), mention()

    async def lost(_: Call) -> dict[str, Any]:
        process.heartbeat.lost.set()
        return {"ok": False, "error": "is_archived"}

    room.slack.on("chat.postMessage", lost)
    await process.hear(asked)
    await process.idle()
    assert room.slack.notices() == []
    assert await process.row(asked) == (True, "failed", False, True)
    await process.gone()
    following = await room.process()
    await following.round()
    await following.round()
    assert room.slack.notices(thread=asked["ts"]) == [FAILED_NOTICE]
    assert await following.row(asked) == (True, "failed", True, True)


async def test_ownership_lost_between_the_commit_and_the_post_is_recorded(room: Room) -> None:
    process, asked = await room.process(), mention()
    real = process.app._post_recorded_card  # pyright: ignore[reportPrivateUsage]

    async def lost_first(*given: Any) -> None:
        process.heartbeat.lost.set()
        await real(*given)

    process.app._post_recorded_card = lost_first  # type: ignore[method-assign]
    await process.hear(asked)
    await process.idle()
    assert room.slack.posts() == []
    assert await process.row(asked) == (True, "failed", False, True)
    await process.gone()
    following = await room.process()
    await following.round()
    assert room.slack.notices(thread=asked["ts"]) == [FAILED_NOTICE]


@pytest.mark.parametrize("how", ["raises", "finds no intent"])
async def test_a_card_whose_id_is_not_saved_shows_the_failure_itself(room: Room, how: str) -> None:
    process, asked = await room.process(), mention()

    async def breaks(_: Call) -> None:
        if how == "raises":
            room.faults.fail_statement("UPDATE turn_card_intents")
        else:
            await room.sql("DELETE FROM turn_card_intents")

    room.slack.on("chat.postMessage", breaks)
    with contextlib.suppress(RuntimeError):  # As on main, it is for the listener to log.
        await process.hear(asked)
    await process.idle()
    assert room.slack.notices() == []
    assert len(room.slack.posts()) == 1
    assert "went wrong" in room.slack.of("chat.update")[-1].text
    assert await process.row(asked) == (True, "failed", True, True)
    assert process.app._cancel_registry == {}  # pyright: ignore[reportPrivateUsage]


async def test_a_card_that_cannot_be_edited_leaves_its_notice_to_the_pass(room: Room) -> None:
    process, asked = await room.process(), mention()

    async def breaks(_: Call) -> None:
        room.faults.fail_statement("UPDATE turn_card_intents")

    room.slack.on("chat.postMessage", breaks)
    room.slack.refuse("chat.update", always=True)
    await process.hear(asked)
    await process.idle()
    assert await process.row(asked) == (True, "failed", False, True)
    await process.round()
    assert room.slack.notices(thread=asked["ts"]) == [FAILED_NOTICE]
    assert await process.row(asked) == (True, "failed", True, True)


async def test_a_turn_that_waited_for_a_slot_starts_nothing_after_a_stop(room: Room) -> None:
    process, first = await room.process(cap=1), mention()
    running = await process.busy_with(first)
    second = mention("another thread", user=BOB)
    waiting = process.hears(second)
    await until(lambda: len(room.slack.posts(thread=second["ts"])) == 1)
    process.app.begin_stop()
    room.agents.may_answer.set()
    await asyncio.gather(running, waiting)
    await process.idle()
    assert len(room.agents.asked) == 1
    assert "restarted before this request" in room.slack.of("chat.update")[-1].text
    assert room.slack.notices() == []
    assert await process.row(second) == (True, "card", False, True)


# --- A press of the Hand over button ---


@pytest.mark.parametrize("fault", ["refused", "edit refused", "notice refused"])
async def test_a_press_keeps_its_live_error_after_slack_refused(room: Room, fault: str) -> None:
    """Nobody saw a press as a message, so no later process can tell about it."""
    process = await room.process()
    pressed = press(mention()["ts"])
    if fault != "edit refused":
        room.slack.refuse("chat.postMessage")
    if fault == "notice refused":
        room.slack.refuse("chat.postMessage")
    if fault == "edit refused":

        async def breaks(_: Call) -> None:
            room.faults.fail_statement("UPDATE turn_card_intents")

        room.slack.on("chat.postMessage", breaks)
        room.slack.refuse("chat.update", always=True)
    await process.hear(pressed)
    await process.idle()
    tries = 2 if fault == "notice refused" else 1  # The refused one counts here as well.
    assert len(room.slack.notices(thread=pressed["thread_ts"])) == tries
    assert await process.row(pressed) == (True, "failed", True, True)
    await process.round()
    assert len(room.slack.notices()) == tries


async def test_the_two_notices_of_a_press_share_one_limit(room: Room) -> None:
    """Slack refuses the first when the time is nearly up, and never answers the second."""
    process, pressed = await room.process(), press(mention()["ts"])
    room.faults.fail_statement("INSERT INTO slack_event_dedup")

    async def slow_no(_: Call) -> dict[str, Any]:
        await asyncio.sleep(0.4)  # sleep-ok: most of the limit
        room.slack.hold("chat.postMessage")
        return refusal()

    room.slack.on("chat.postMessage", slow_no)
    begun = asyncio.get_running_loop().time()
    with pytest.MonkeyPatch.context() as limits:
        limits.setattr(message_lifecycle, "SAY_PRESS_S", 0.6)
        await process.hear(pressed)
    await process.idle()
    assert len(room.slack.posts()) == 2
    assert asyncio.get_running_loop().time() - begun < 0.95, "one limit, and not a second one"


async def test_a_press_whose_refusal_cannot_be_written_is_told_at_once(room: Room) -> None:
    process = await room.process()
    pressed = press(mention()["ts"])
    room.slack.refuse("users.info", "user_not_found", always=True)
    room.faults.fail_commit(DECIDE)
    await process.hear(pressed)
    await process.idle()
    (notice,) = room.slack.notices(thread=pressed["thread_ts"])
    assert "Couldn't check your workspace role" in notice
    await process.round()
    assert len(room.slack.notices()) == 1
    assert await process.row(pressed) == (True, "refused", True, True)


async def test_a_dead_process_press_is_closed_without_a_word(room: Room) -> None:
    pressed = press(mention()["ts"])
    await room.left_by("writer", pressed, visible=False)
    process = await room.process()
    await process.round()
    assert room.slack.posts() == []
    assert await process.row(pressed) == (True, "refused", True, True)
