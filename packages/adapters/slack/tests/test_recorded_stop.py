"""Where messages are recorded: a stop, and the process that follows it."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import suppress
from typing import Any

import pytest
from daimon.adapters.slack import app as app_module
from daimon.adapters.slack import message_lifecycle
from daimon.adapters.slack.blockkit import INTERRUPTED_NOTICE
from daimon.adapters.slack.thread_handoff import HAND_OVER_ACTION_ID
from daimon.core.turn import message_endings
from daimon.core.turn.notices import FAILED_NOTICE
from daimon.testing.hang_limit import hang_limit
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

from .recorded_slack import (
    ALICE,
    BOB,
    CHANNEL,
    TEAM,
    Call,
    Process,
    Room,
    Socket,
    mention,
    open_room,
    press,
    refusal,
    stop_soon,
    until,
)


@pytest.fixture
async def room(db_committing_engine: AsyncEngine, db_clean: None) -> AsyncIterator[Room]:
    async with open_room(db_committing_engine) as opened:
        yield opened


async def _followed(room: Room, process: Process) -> Process:
    """The next process, once it has started."""
    await process.gone()
    following = await room.process()
    await following.starts_up()
    return following


async def test_the_answer_under_way_arrives_and_who_waits_is_told(room: Room) -> None:
    process, first = await room.process(), mention()
    await process.busy_with(first)
    second = mention("and this", user=BOB, thread=first["ts"])
    await process.hear(second)
    stopping = asyncio.create_task(stop_soon(process, grace_s=20.0))
    await until(lambda: process.messages.stopping)
    room.agents.may_answer.set()
    await stopping
    assert "the answer" in " ".join(room.slack.posts())
    assert len(room.agents.asked) == 1
    assert await process.row(first) == (True, "card", False, True)
    assert await process.row(second) == (True, "failed", True, True)
    assert len(room.slack.notices()) == 1
    await _followed(room, process)
    assert len(room.slack.notices()) == 1


async def _interrupted_once(room: Room, process: Process, asked: dict[str, Any]) -> None:
    """The next process marks the card, and only that."""
    (card,) = room.slack.of("chat.postMessage")
    before = len(room.slack.of("chat.update"))
    following = await _followed(room, process)
    (edit,) = room.slack.of("chat.update")[before:]
    assert edit.text == INTERRUPTED_NOTICE and edit.args["channel"] == CHANNEL
    assert await room.sql("SELECT message_id FROM turn_card_intents") == edit.args["ts"]
    assert await room.sql("SELECT status FROM turn_card_intents") == "retired"
    assert room.slack.of("chat.postMessage") == [card]
    assert await following.row(asked) == (True, "card", False, False)


async def test_a_turn_with_a_card_is_left_to_the_card_recovery(room: Room) -> None:
    process, first = await room.process(), mention()
    room.slack.remembers = True
    await process.busy_with(first)
    await stop_soon(process)
    assert await process.row(first) == (True, "card", False, True)
    await _interrupted_once(room, process, first)


@pytest.mark.parametrize("cut", ["the turn unwinds", "the turn does not end"])
@pytest.mark.parametrize("second", ["lands", "fails"])
async def test_a_card_whose_save_was_cut_off_is_found_by_the_next_process(
    room: Room, monkeypatch: pytest.MonkeyPatch, second: str, cut: str
) -> None:
    """Slack has the card, and the stop comes before its id is stored. It is stored then. When
    that fails too, the next start finds the card by its button."""
    process, asked = await room.process(), mention()
    room.slack.remembers = True
    real, reached, go_on = app_module.record_turn_card_message, asyncio.Event(), asyncio.Event()

    async def saves(*given: Any, **named: Any) -> bool:
        if not reached.is_set():
            reached.set()
            while cut == "the turn does not end" and not (go_on.is_set() or room.over):
                with suppress(asyncio.CancelledError):
                    await go_on.wait()
            await go_on.wait()
        if second == "fails":
            raise OperationalError("", {}, ConnectionResetError())
        return await real(*given, **named)

    monkeypatch.setattr(app_module, "record_turn_card_message", saves)  # patch-ok: a slow save
    running = process.hears(asked)
    await reached.wait()
    await stop_soon(process)
    go_on.set()
    async with hang_limit("the turn"):
        await asyncio.wait({running})
    assert room.agents.asked == [] and room.slack.notices() == []
    stored = await room.sql("SELECT message_id IS NOT NULL FROM turn_card_intents")
    assert stored is (second == "lands")
    monkeypatch.undo()
    assert await process.row(asked) == (True, "card", False, True)
    await _interrupted_once(room, process, asked)


async def test_an_answer_that_was_shown_is_not_given_or_taken_back_by_the_next_process(
    room: Room, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The process dies after the answer, before it could write that its turn is over."""
    process, asked = await room.process(), mention()

    async def dies(*_: Any, **__: Any) -> None:
        raise OperationalError("", {}, ConnectionResetError())

    with monkeypatch.context() as crash:
        crash.setattr(app_module, "release_turn_marker", dies)  # patch-ok: it never got there
        await process.hear(asked)
        await process.idle()
    assert await room.sql("SELECT count(*) FROM thread_sessions WHERE active_turn_message_id > ''")
    assert "the answer" in " ".join(room.slack.posts())
    shown = len(room.slack.posts()) + len(room.slack.of("chat.update"))
    await process.gone()
    following = await room.process()
    await following.starts_up()
    await following.round()
    assert len(room.slack.posts()) + len(room.slack.of("chat.update")) == shown
    assert len(room.agents.asked) == 1
    assert await following.row(asked) == (True, "card", False, False)
    marked = "SELECT count(*) FROM thread_sessions WHERE active_turn_message_id IS NOT NULL"
    assert await room.sql(marked) == 0


async def test_a_turn_cut_before_its_hand_over_is_told_by_this_process(room: Room) -> None:
    process, first = await room.process(), mention()
    reached, _ = room.slack.hold("users.info")
    process.hears(first)
    await reached.wait()
    await stop_soon(process)
    assert await process.row(first) == (True, "failed", True, True)
    assert len(room.slack.notices(thread=first["ts"])) == 1
    await _followed(room, process)
    assert len(room.slack.notices()) == 1


async def test_a_turn_cut_while_its_card_is_posted_is_told_by_the_next_process(room: Room) -> None:
    """Nobody knows whether Slack took the card, so this process says nothing."""
    process, first = await room.process(), mention()
    reached, _ = room.slack.hold("chat.postMessage")
    process.hears(first)
    await reached.wait()
    await stop_soon(process)
    assert room.slack.notices() == []
    assert await process.row(first) == (True, "failed", False, True)
    following = await _followed(room, process)
    assert room.slack.notices(thread=first["ts"]) == [FAILED_NOTICE]
    assert await following.row(first) == (True, "failed", True, True)


async def test_a_turn_that_ignores_its_cancel_is_ended_once(room: Room) -> None:
    """It comes back after the stop is over: nothing more is written, sent or started."""
    process, first = await room.process(), mention()
    reached, go_on = asyncio.Event(), asyncio.Event()

    async def deaf(_: Call) -> None:
        reached.set()
        while not (go_on.is_set() or room.over):
            try:
                await go_on.wait()
            except asyncio.CancelledError:
                continue

    room.slack.on("chat.postMessage", deaf)
    running = process.hears(first)
    await reached.wait()
    await stop_soon(process)
    assert await process.row(first) == (True, "failed", False, True)
    calls = len(room.slack.calls)
    go_on.set()
    async with hang_limit("the deaf turn"):
        await asyncio.wait({running})
    assert len(room.slack.calls) == calls
    assert await process.row(first) == (True, "failed", False, True)
    assert room.agents.asked == []


async def test_intake_ends_in_the_step_of_the_signal(room: Room) -> None:
    """No await lies between the signal and the closed intake."""
    process, asked = await room.process(), mention()
    process.app.begin_stop()
    assert process.messages.stopping and not process.messages.may_act()
    assert process.messages.queue._shared.stopping
    await process.hear(asked)
    assert room.agents.asked == []
    process.app.begin_stop()  # a repeat changes nothing


def _click(process: Process) -> None:
    """A press of the button, as Slack's payload has it."""
    payload = {
        "type": "block_actions",
        "team": {"id": TEAM},
        "user": {"id": ALICE, "team_id": TEAM},
        "channel": {"id": CHANNEL},
        "container": {"channel_id": CHANNEL, "message_ts": "2.2"},
        "message": {"ts": "2.2", "thread_ts": "1.1"},
        "actions": [{"action_id": HAND_OVER_ACTION_ID, "value": "ag_daimon"}],
    }
    process.app._route_block_action(payload, HAND_OVER_ACTION_ID)  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("when", ["within the grace", "past the cut", "after the cut"])
async def test_a_stop_gives_a_button_press_the_time_of_a_turn(room: Room, when: str) -> None:
    process = await room.process()
    reached, go_on = room.slack.hold("conversations.replies")
    if when == "after the cut":
        await stop_soon(process)
        _click(process)
        await process.idle()
        assert room.slack.calls == []
        return
    _click(process)
    await reached.wait()
    if when == "within the grace":
        stopping = asyncio.create_task(stop_soon(process, grace_s=20.0))
        await until(lambda: process.messages.stopping)
        go_on.set()
        await stopping
    else:
        await stop_soon(process)
    assert len(room.slack.of("chat.postEphemeral")) == (1 if when == "within the grace" else 0)
    assert await room.sql("SELECT count(*) FROM slack_event_dedup") == 0


@pytest.mark.parametrize("when", ["before the socket closed", "while the pass closes"])
async def test_a_process_that_records_nothing_takes_presses_until_its_socket_closes(
    room: Room, when: str
) -> None:
    """In earlier releases it ended there. Now its pass still closes, and a press that comes
    meanwhile does nothing."""
    process = await room.process("reader")
    closing, go_on = asyncio.Event(), asyncio.Event()

    async def closes(**_: float) -> Any:
        closing.set()
        await go_on.wait()
        raise RuntimeError("enough")

    async def socket() -> None:
        if when == "before the socket closed":
            _click(process)
            await until(lambda: room.slack.of("chat.postEphemeral"))

    process.messages.message_pass.close = closes  # type: ignore[method-assign]
    stopping = asyncio.create_task(stop_soon(process, Socket(socket)))
    await closing.wait()
    await asyncio.sleep(0)
    try:
        if when == "while the pass closes":
            await until(lambda: process.app._intake_closed)  # pyright: ignore[reportPrivateUsage]
            _click(process)
    finally:
        go_on.set()
    await stopping
    shown = 1 if when == "before the socket closed" else 0
    assert len(room.slack.of("chat.postEphemeral")) == shown


@pytest.mark.parametrize("mode", ["reader", "writer"])
async def test_a_failed_clean_up_does_not_leave_the_pass_open(room: Room, mode: str) -> None:
    process = await room.process(mode)

    async def breaks(*_: Any, **__: Any) -> Any:
        raise RuntimeError("the clean-up is broken")

    process.app.runtime.turn_deps.running_turns.cancel_for_shutdown = breaks  # type: ignore[method-assign]
    if mode == "reader":
        with pytest.raises(RuntimeError, match="clean-up"):
            await stop_soon(process)
    else:
        await stop_soon(process)
    assert process.messages.message_pass.cut_off
    with pytest.raises(RuntimeError, match="stopped writing"):
        async with process.messages.transaction():
            pass


@pytest.mark.parametrize("close", ["raises", "hangs"])
async def test_a_broken_socket_does_not_hold_up_the_records(room: Room, close: str) -> None:
    process, first = await room.process(), mention()
    reached, _ = room.slack.hold("chat.postMessage")
    process.hears(first)
    await reached.wait()

    async def broken() -> None:
        if close == "raises":
            raise ConnectionError("the socket is gone")
        await asyncio.Event().wait()

    await stop_soon(process, Socket(broken))
    assert await process.row(first) == (True, "failed", False, True)
    assert process.messages.message_pass.cut_off


async def test_a_queue_that_cannot_close_does_not_hold_up_the_pass(room: Room) -> None:
    process = await room.process()

    async def breaks(**_: float) -> None:
        raise RuntimeError("the queue is broken")

    process.messages.queue.close = breaks
    await stop_soon(process)
    assert process.messages.message_pass.cut_off


async def test_nothing_is_written_or_sent_after_the_end(room: Room) -> None:
    process, asked = await room.process(), mention()
    await room.left_by("writer", asked)
    await stop_soon(process)
    calls = len(room.slack.calls)
    with pytest.raises(RuntimeError):
        async with process.messages.transaction():
            pass
    await process.round()
    assert len(room.slack.calls) == calls
    assert await process.row(asked) == (False, None, False, False)


async def test_a_cut_off_drain_still_ends_everything(room: Room) -> None:
    """Whoever cancels the drain gets no process that goes on writing."""
    process, first = await room.process(), mention()
    await process.busy_with(first)
    stopping = asyncio.create_task(stop_soon(process, grace_s=20.0))
    await until(lambda: process.messages.stopping)
    stopping.cancel()
    async with hang_limit("the cancelled stop"):
        await asyncio.wait({stopping})
    with pytest.raises(RuntimeError):
        async with process.messages.transaction():
            pass


@pytest.mark.parametrize("how", ["no time is left", "the closing is cancelled", "it gives up"])
async def test_the_closing_ends_with_the_time_of_the_stop(room: Room, how: str) -> None:
    """A notice hangs in Slack, which alone would take longer than the process has."""
    process, asked = await room.process(), mention()
    await room.left_by("writer", asked)
    reached, _ = room.slack.hold("chat.postMessage")
    telling = asyncio.create_task(process.round())
    await reached.wait()
    messages = process.messages
    if how == "no time is left":
        clock = process.app.runtime.stop_clock
        clock.limit_s, clock.close_s = 0.3, 0.1
    closing = asyncio.create_task(messages.close())
    with pytest.MonkeyPatch.context() as limits, capture_logs() as logs:
        limits.setattr(message_lifecycle, "_CUT_SHORT_S", 0.1)
        if how == "the closing is cancelled":
            await until(lambda: messages._closing is not None)
            closing.cancel()
        elif how == "it gives up":
            await until(lambda: messages._closing is not None)
            process.app.give_up()
        async with hang_limit("the closing"):
            await asyncio.wait({closing})
    assert closing.cancelled() is (how == "the closing is cancelled")
    waited_out = [one for one in logs if one["event"] == "slack.message.notice_failed"]
    assert waited_out == [], "the notice was cut, and did not come to its own limit"
    if how == "no time is left":
        (left,) = [one for one in logs if one["event"] == "slack.messages.close_abandoned"]
        assert left["rows"] + left["calls"] + left["unrecorded"] > 0
    calls = len(room.slack.calls)
    await asyncio.wait({telling}, timeout=0)
    await process.round()
    assert len(room.slack.calls) == calls
    with pytest.raises(RuntimeError, match="stopped writing"):
        async with messages.transaction():
            pass


async def test_a_close_that_has_not_begun_still_runs(room: Room) -> None:
    """The drain is given up in the very step in which it starts the close."""
    process, asked = await room.process(), mention()
    await process.busy_with(asked)
    messages = process.messages
    closing = asyncio.create_task(messages.close())
    await asyncio.sleep(0)
    assert messages._closing is not None and not messages._close_began
    process.app.give_up()
    async with hang_limit("the closing"):
        await closing
    assert messages.queue._closing and messages.message_pass._closed


@pytest.mark.parametrize("owed", ["a card that is not up", "a failure nobody could record"])
async def test_an_abandoned_drain_still_records_what_is_owed(room: Room, owed: str) -> None:
    """The drain hangs at its turns. What `main` does then must be enough: afterwards the owner
    key goes back."""
    process, asked = await room.process(), mention()
    reached = asyncio.Event()

    async def card(_: Call) -> dict[str, Any]:
        reached.set()
        if owed == "a card that is not up":
            await asyncio.Event().wait()
        room.faults.fail_commit("UPDATE slack_event_dedup")
        room.slack.refuse("chat.postMessage", always=True)
        return refusal()

    room.slack.on("chat.postMessage", card)
    handling = process.hears(asked)
    await reached.wait()
    if owed == "a failure nobody could record":
        await handling
        await process.idle()
        assert await process.row(asked) == (True, "card", False, True)
    app = process.app
    app._mention_acks_pending = 1  # pyright: ignore[reportPrivateUsage]
    draining = asyncio.create_task(app.drain_and_close(Socket()))  # type: ignore[arg-type]
    await until(lambda: process.messages.stopping)
    app.give_up()
    async with hang_limit("the end of the messages"):
        await app.messages_ended()
    assert await process.row(asked) == (True, "failed", False, True)
    app._mention_acks_pending = 0  # pyright: ignore[reportPrivateUsage]
    draining.cancel()
    await asyncio.wait({draining, handling})
    assert await process.row(asked) == (True, "failed", False, True)
    await _followed(room, process)
    assert room.slack.notices(thread=asked["ts"])[-1:] == [FAILED_NOTICE]


async def test_an_abandoned_drain_leaves_a_card_that_the_next_process_finds(
    room: Room, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The card is up, and the drain is given up while its id is being stored."""
    process, asked = await room.process(), mention()
    room.slack.remembers = True
    real, reached = app_module.record_turn_card_message, asyncio.Event()

    async def saves(*given: Any, **named: Any) -> bool:
        if not reached.is_set():
            reached.set()
            await asyncio.Event().wait()
        return await real(*given, **named)

    monkeypatch.setattr(app_module, "record_turn_card_message", saves)  # patch-ok: a slow save
    handling = process.hears(asked)
    await reached.wait()
    process.app.begin_stop()
    process.app.give_up()
    async with hang_limit("the end of the messages"):
        await process.app.messages_ended()
    handling.cancel()
    await asyncio.wait({handling})
    assert room.slack.notices() == [] and room.agents.asked == []
    assert await process.row(asked) == (True, "card", False, True)
    monkeypatch.undo()
    await _interrupted_once(room, process, asked)


async def test_every_cancel_waits_for_the_pass_to_close(room: Room) -> None:
    """Also one that comes while the pass ends what the first one cut."""
    process, asked = await room.process(), mention()
    await room.left_by("writer", asked)
    reached, go_on = asyncio.Event(), asyncio.Event()

    async def deaf(_: object) -> str:
        reached.set()
        while not (go_on.is_set() or room.over):
            with suppress(asyncio.CancelledError):
                await go_on.wait()
        return "unknown"

    process.messages.may_post = deaf
    telling = asyncio.create_task(process.round())
    await reached.wait()
    messages = process.messages
    with pytest.MonkeyPatch.context() as limits:
        limits.setattr(message_endings, "_LAST_TRIES_S", 0.3)
        closing = asyncio.create_task(messages.close())
        await until(lambda: messages.message_pass._closing is not None)
        for _ in range(3):
            closing.cancel()
            await asyncio.sleep(0.01)  # sleep-ok: the step in which the cancel arrives
        assert not closing.done()
        async with hang_limit("the closing"):
            await asyncio.wait({closing})
    assert closing.cancelled()
    assert messages.queue._closing and messages.message_pass._closing.done()
    go_on.set()
    await asyncio.wait({telling})


@pytest.mark.parametrize("then", ["Slack answers", "the process stops", "its time is up"])
async def test_a_press_notice_has_longer_and_ends_with_the_stop(room: Room, then: str) -> None:
    """No pass repeats it, so Slack gets the time it may ask for; a stop does not wait so long."""
    process, pressed = await room.process(), press(mention()["ts"])
    room.faults.fail_statement("INSERT INTO slack_event_dedup")
    reached, go_on = room.slack.hold("chat.postMessage")
    with pytest.MonkeyPatch.context() as limits:
        limits.setattr(message_lifecycle, "SAY_S", 0.05)
        if then == "its time is up":
            limits.setattr(message_lifecycle, "SAY_PRESS_S", 0.3)
        telling = process.hears(pressed)
        await reached.wait()
        await asyncio.sleep(0.1)  # sleep-ok: longer than the limit of other notices
    assert not telling.done()
    if then == "Slack answers":
        go_on.set()
        await telling
    elif then == "its time is up":
        async with hang_limit("the notice"):
            await telling
    else:
        await stop_soon(process)
        async with hang_limit("the notice"):
            await asyncio.wait({telling})
        assert telling.cancelled()


@pytest.mark.parametrize("mode", ["reader", "writer"])
async def test_a_stop_leaves_running_sessions_to_the_next_process(room: Room, mode: str) -> None:
    """That is said before anything is cancelled or waited for."""
    process = await room.process(mode)
    said: list[tuple[bool, bool]] = []
    turns = process.app.runtime.turn_deps.running_turns
    real = turns.begin_shutdown

    def begins() -> None:
        said.append((process.app.draining, process.messages.stopping))
        real()

    turns.begin_shutdown = begins  # type: ignore[method-assign]
    process.app.begin_stop()
    assert said == [(False, False)]


async def test_the_boot_recovery_starts_no_card_recovery_once_it_is_cut(room: Room) -> None:
    """It starts that as it ends, so it goes first."""
    process = await room.process()
    app = process.app
    begun: list[asyncio.Task[None]] = []

    async def forever() -> None:
        await asyncio.Event().wait()

    async def recovery() -> None:
        try:
            await forever()
        finally:
            begun.append(asyncio.create_task(forever()))
            app._card_recovery_task = begun[0]  # pyright: ignore[reportPrivateUsage]

    app._orphan_recovery_task = asyncio.create_task(recovery())  # pyright: ignore[reportPrivateUsage]
    await asyncio.sleep(0)
    await stop_soon(process)
    assert begun[0].cancelled()


@pytest.mark.parametrize("mode", ["writer", "reader"])
async def test_a_boot_recovery_that_outlives_the_cut_starts_nothing(
    room: Room, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """It ignores its cancel, and comes to its next step when the stop is over. A process that
    records nothing goes on with it, as in earlier releases."""
    process, asked = await room.process(), mention()
    await process.busy_with(asked)
    await stop_soon(process)
    following = await room.process(mode)
    reached, go_on, begun = asyncio.Event(), asyncio.Event(), list[str]()

    async def deaf(*_: Any, **__: Any) -> list[str]:
        reached.set()
        while not (go_on.is_set() or room.over):
            with suppress(asyncio.CancelledError):
                await go_on.wait()
        return ["a session"]

    def starts(what: str) -> Any:
        async def start(_: Any, found: Any) -> None:
            assert found, "there is something to recover"
            begun.append(what)

        return start

    # patch-ok: a slow read, and what the recovery starts after it
    monkeypatch.setattr(app_module, "retire_orphaned_turns", deaf)
    monkeypatch.setattr(app_module, "stop_orphan_sessions", starts("sessions"))
    monkeypatch.setattr(app_module, "recover_slack_card_intents", starts("cards"))
    recovery = following.app.start_orphan_recovery()
    await reached.wait()
    with pytest.MonkeyPatch.context() as limits:
        limits.setattr(app_module, "_DRAIN_RECOVERY_S", 0.05)
        await stop_soon(following)
    go_on.set()
    async with hang_limit("the recovery"):
        await asyncio.wait({recovery})
    await following.idle()
    assert sorted(begun) == ([] if mode == "writer" else ["cards", "sessions"])


@pytest.mark.parametrize("kind", ["mention", "press"])
async def test_an_opener_that_the_queue_does_not_take_frees_its_thread(
    room: Room, kind: str
) -> None:
    """The stop begins between the claim of the thread and the queue."""
    process, asked = await room.process(), mention()
    if kind == "press":
        asked = press(asked["ts"])
    queue = process.messages.queue
    assert queue is not None
    real = queue.add

    def adds(*given: Any) -> Any:
        process.app.begin_stop()
        return real(*given)

    queue.add = adds  # type: ignore[method-assign]
    await process.hear(asked)
    await process.idle()
    assert room.agents.asked == [] and not process.holds(asked)
    assert len(process.app._processing) == 0  # pyright: ignore[reportPrivateUsage]
    assert process.app.turn_queue.in_flight() == 0
    told = room.slack.notices()
    if kind == "press":
        assert len(told) == 1 and "Try again" in told[0]
        assert await process.row(asked) == (True, "failed", True, True)
    else:
        assert told == [] and await process.row(asked) == (False, None, False, True)


async def test_a_turn_gives_back_the_token_of_its_handler(room: Room) -> None:
    """The thread's lease holds the message from the queue on, and nobody else does."""
    process, asked = await room.process(), mention()
    reached, go_on = room.slack.hold("users.info")
    room.agents.may_answer.clear()
    running = process.hears(asked)
    await reached.wait()
    follow = mention("and this", user=BOB, thread=asked["ts"])
    marking, marked = room.slack.hold("reactions.add")
    queued = process.hears(follow)
    await marking.wait()  # Its handler is not over: it shows that the message waits.
    for message in (asked, follow):
        key = (TEAM, CHANNEL, message["event_ts"])
        assert process.holds(message) and not process.messages.held.held_by_others(key)
    marked.set()
    await queued
    go_on.set()
    room.agents.may_answer.set()
    await running


async def test_the_close_waits_for_the_end_of_the_pass_loop(room: Room) -> None:
    process = await room.process()

    async def unwinds() -> None:
        try:
            await asyncio.Event().wait()
        finally:
            await asyncio.sleep(0.05)  # sleep-ok: what its clean-up takes

    loop = process.messages._loop = asyncio.create_task(unwinds())
    await asyncio.sleep(0)
    await process.messages.close()
    assert loop.done()


async def test_the_pass_ends_with_the_app(room: Room) -> None:
    process = await room.process()
    await room.left_by("writer", mention())
    process.app.start_message_pass()
    loop = process.messages._loop
    assert loop is not None
    await until(room.slack.notices)  # It had begun, and waits for its next round.
    await stop_soon(process)
    assert loop.done()
    process.app.start_message_pass()
    assert process.messages._loop is loop, "nothing starts it again"


async def test_the_pass_tells_before_the_socket_ever_connects(room: Room) -> None:
    asked = mention()
    await room.left_by("writer", asked)
    process = await room.process()
    process.app.start_message_pass()
    await until(lambda: room.slack.notices() == [FAILED_NOTICE])


async def test_a_waiter_that_is_cancelled_leaves_the_recovery_running(room: Room) -> None:
    process = await room.process()
    go_on = asyncio.Event()

    async def recovery() -> None:
        await go_on.wait()

    shared = asyncio.create_task(recovery())
    process.app._orphan_recovery_task = shared  # pyright: ignore[reportPrivateUsage]
    waiter = process.hears(mention())
    awaited: Any = shared
    await until(lambda: awaited._callbacks)  # The handler stands at its wait.
    waiter.cancel()
    async with hang_limit("the cancelled waiter"):
        await asyncio.wait({waiter})
    assert not shared.cancelled() and not shared.done()
    go_on.set()
    await shared


async def test_the_drain_says_what_it_waits_for(room: Room) -> None:
    process, first = await room.process(), mention()
    await process.busy_with(first)
    reached, _ = room.slack.hold("reactions.add")
    process.hears(mention("and this", user=BOB, thread=first["ts"]))
    await reached.wait()
    with capture_logs() as logs:
        await stop_soon(process)
    said = [line for line in logs if line["event"] in ("slack.draining", "slack.drain_complete")]
    waits = {"threads": 1, "mentions": 2, "recorded": 2, "log_level": "info"}
    assert said == [
        {"event": "slack.draining", **waits},
        {"event": "slack.drain_complete", **waits},
    ]
