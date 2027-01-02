"""Where messages are recorded: the follow-ups of a thread whose turn runs."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from types import SimpleNamespace

import pytest
from aioresponses import CallbackResult
from daimon.adapters.slack import message_lifecycle
from daimon.core.turn.notices import FAILED_NOTICE
from slack_sdk.http_retry import builtin_async_handlers
from sqlalchemy.ext.asyncio import AsyncEngine

from .recorded_slack import BOB, CHANNEL, Call, Room, mention, open_room, press

WAITS, READ = "hourglass_flowing_sand", "eyes"


@pytest.fixture
async def room(db_committing_engine: AsyncEngine, db_clean: None) -> AsyncIterator[Room]:
    async with open_room(db_committing_engine) as opened:
        yield opened


async def test_a_follow_up_runs_after_the_answer(room: Room) -> None:
    process, first = await room.process(), mention()
    running = await process.busy_with(first)
    second = mention("and this", user=BOB, thread=first["ts"])
    await process.hear(second)
    assert room.slack.reactions(second) == {WAITS}
    assert await process.row(second) == (False, None, False, True)
    await process.round()
    assert await process.row(second) == (False, None, False, True), "the pass leaves it alone"
    room.agents.may_answer.set()
    await running
    await process.idle()
    assert await process.row(second) == (True, "card", False, True)
    assert room.slack.reactions(second) == set()
    assert len(room.agents.asked) == 2


async def test_each_author_and_each_press_gets_a_turn_of_its_own(room: Room) -> None:
    process, first = await room.process(), mention()
    running = await process.busy_with(first)
    thread = first["ts"]
    later = [
        mention("one", thread=thread),
        press(thread),
        mention("two", thread=thread),
        mention("three", user=BOB, thread=thread),
    ]
    for event in later:
        await process.hear(event)
    room.agents.may_answer.set()
    await running
    await process.idle()
    turns = [[word in asked for word in ("one", "two", "three")] for asked in room.agents.asked[1:]]
    assert len(turns) == 4 or sorted(map(sum, turns)) == [0, 1, 2]
    for event in later:
        assert await process.row(event) == (True, "card", False, True)
    assert room.slack.notices() == []


async def test_a_follow_up_without_an_author_ends_without_a_word(room: Room) -> None:
    process, first = await room.process(), mention()
    running = await process.busy_with(first)
    nobody = mention("who", user=None, thread=first["ts"])
    await process.hear(nobody)
    room.agents.may_answer.set()
    await running
    await process.idle()
    assert await process.row(nobody) == (True, "refused", True, True)
    assert room.slack.reactions(nobody) == set()
    assert len(room.agents.asked) == 1
    assert room.slack.notices() == []


async def test_the_follow_ups_of_a_failed_turn_read_its_cause(room: Room) -> None:
    process, first = await room.process(), mention()
    reached, go_on = room.slack.hold("users.info")
    running = process.hears(first)
    await reached.wait()
    later = [mention("one", thread=first["ts"]), mention("two", user=BOB, thread=first["ts"])]
    for event in later:
        await process.hear(event)
    room.faults.fail_statement("INSERT INTO turn_card_intents")
    go_on.set()
    await running
    await process.idle()
    notices = room.slack.notices(thread=first["ts"])
    assert len(notices) == 3
    assert FAILED_NOTICE not in notices
    for event in (first, *later):
        assert await process.row(event) == (True, "failed", True, True)
        assert not process.holds(event)
    assert room.slack.reactions(later[0]) == set()


async def test_a_refused_first_turn_lets_the_follow_ups_run(room: Room) -> None:
    process, first = await room.process(), mention()
    first["user"] = "U_UNKNOWN"
    reached, go_on = asyncio.Event(), asyncio.Event()

    async def unknown(_: Call) -> dict[str, object]:
        reached.set()
        await go_on.wait()
        return {"ok": False, "error": "user_not_found"}

    room.slack.on("users.info", unknown)
    running = process.hears(first)
    await reached.wait()
    second = mention("and this", user=BOB, thread=first["ts"])
    await process.hear(second)
    go_on.set()
    await running
    await process.idle()
    assert await process.row(first) == (True, "refused", True, True)
    assert await process.row(second) == (True, "card", False, True)


async def test_a_queue_notice_comes_only_while_the_message_waits(room: Room) -> None:
    """The reaction is held until the message's turn has begun: no notice follows, and the
    reaction that lands late is taken off again."""
    process, first = await room.process(), mention()
    running = await process.busy_with(first)
    second = mention("and this", user=BOB, thread=first["ts"])
    reached, go_on = room.slack.hold("reactions.add")
    queued = process.hears(second)
    await reached.wait()
    room.agents.may_answer.set()
    await running
    go_on.set()
    await queued
    await process.idle()
    assert room.slack.reactions(second) == set()
    assert await process.row(second) == (True, "card", False, True)


async def test_a_broken_reaction_changes_nothing_for_the_message(room: Room) -> None:
    process, first = await room.process(), mention()
    running = await process.busy_with(first)
    second = mention("and this", user=BOB, thread=first["ts"])

    async def breaks(_: Call) -> None:
        raise RuntimeError("not an error of Slack's")

    room.slack.on("reactions.add", breaks)
    await process.hear(second)
    assert room.slack.notices() == []
    room.agents.may_answer.set()
    await running
    await process.idle()
    assert await process.row(second) == (True, "card", False, True)


@pytest.mark.parametrize("rule", ["open", "unreadable"])
async def test_a_queued_press_is_told_by_the_process_that_lets_go(room: Room, rule: str) -> None:
    """Also when the channel's rule cannot be read, and so nothing can be decided."""
    process, first = await room.process(), mention()
    reached, go_on = room.slack.hold("users.info")
    running = process.hears(first)
    await reached.wait()
    pressed = press(first["ts"], user=BOB)
    await process.hear(pressed)
    room.faults.fail_statement("INSERT INTO turn_card_intents")
    if rule == "unreadable":
        real = process.messages.channel_rule

        async def unreadable(mention_: object, **limits: float) -> str:
            return "unknown" if mention_.click else await real(mention_, **limits)  # type: ignore[attr-defined]

        process.messages.channel_rule = unreadable
        process.messages.queue._shared.may_post = unreadable
    go_on.set()
    await running
    await process.idle()
    assert len(room.slack.notices(thread=first["ts"])) == 2
    await process.round()
    assert len(room.slack.notices()) == 2
    assert (await process.row(pressed) or ())[:3] == (
        (True, "failed", True) if rule == "open" else (True, "refused", True)
    )


@pytest.mark.parametrize("kind", ["press", "mention"])
async def test_only_a_queued_press_gets_the_longer_wait_that_slack_asks_for(
    room: Room, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """The queue's own limit does not cut it, and a mention's notice ends sooner: the pass has
    that one."""
    process, first = await room.process(), mention()
    assert process.messages.queue._shared.say_s == message_lifecycle.SAY_PRESS_S
    reached, go_on = room.slack.hold("users.info")
    running = process.hears(first)
    await reached.wait()
    asked = (
        press(first["ts"], user=BOB)
        if kind == "press"
        else mention("and this", thread=first["ts"], user=BOB)
    )
    await process.hear(asked)
    room.faults.fail_statement("INSERT INTO turn_card_intents")
    waited: list[float] = []
    loop = asyncio.get_running_loop()
    real = loop.time

    async def waits(seconds: float) -> None:
        """The clock of the loop jumps, and every limit that is over by then ends."""
        waited.append(seconds)
        monkeypatch.setattr(loop, "time", lambda: real() + sum(waited))
        for _ in range(5):
            await asyncio.sleep(0)

    async def later(_: Call) -> CallbackResult | None:
        body = {"ok": False, "error": "ratelimited"}
        headers = {"Retry-After": "12"}
        return CallbackResult(status=429, payload=body, headers=headers, reason="No")

    async def fine(_: Call) -> None:
        room.slack.on("chat.postMessage", later)  # The first turn's own error goes out at once.

    room.slack.on("chat.postMessage", fine)
    # patch-ok: the seconds that Slack's client waits
    monkeypatch.setattr(builtin_async_handlers, "asyncio", SimpleNamespace(sleep=waits))
    go_on.set()
    await running
    await process.idle()
    assert len(waited) == 1 and waited[0] >= 12
    tries = room.slack.notices(thread=first["ts"])[1:]
    assert len(tries) == (2 if kind == "press" else 1)
    assert await process.row(asked) == (True, "failed", kind == "press", True)


async def test_a_queued_press_hears_nothing_in_a_channel_that_closed(room: Room) -> None:
    process, first = await room.process(), mention()
    reached, go_on = room.slack.hold("users.info")
    running = process.hears(first)
    await reached.wait()
    pressed = press(first["ts"], user=BOB)
    await process.hear(pressed)
    await room.protect(CHANNEL)
    room.faults.fail_statement("INSERT INTO turn_card_intents")
    go_on.set()
    await running
    await process.idle()
    assert room.slack.notices() == []
    assert await process.row(pressed) == (True, "refused", True, True)


async def test_two_mentions_at_once_run_one_after_the_other(room: Room) -> None:
    process = await room.process()
    first = mention("one")
    second = mention("two", thread=first["ts"])
    await asyncio.gather(process.hears(first), process.hears(second))
    await process.idle()
    for event in (first, second):
        assert await process.row(event) == (True, "card", False, True)
    assert len(room.agents.asked) == 2
    assert process.messages.queue._shared.leases == {}
