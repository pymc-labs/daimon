"""Where messages are recorded: what an event must pass before it has a row, and its claim."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from itertools import count
from typing import Any

import pytest
from daimon.adapters.slack import app as app_module
from daimon.adapters.slack import message_lifecycle, workflow_asks, workflow_cards
from daimon.core.stores.workflow_triggers import chat_message_taken
from daimon.core.turn.notices import FAILED_NOTICE
from daimon.core.workflows import answers
from daimon.core.workflows.answers import Claimed
from daimon.testing.hang_limit import hang_limit
from slack_sdk.errors import SlackApiError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
from structlog.testing import capture_logs

from .recorded_slack import CHANNEL, TEAM, TENANT, Room, mention, open_room, press, until

CLAIM = "INSERT INTO slack_event_dedup"
LOOK, LOOK_FAILED = (
    "SELECT EXISTS (SELECT * \nFROM slack_event_dedup",
    "slack.admission.look_failed",
)


@pytest.fixture
async def room(db_committing_engine: AsyncEngine, db_clean: None) -> AsyncIterator[Room]:
    async with open_room(db_committing_engine) as opened:
        yield opened


async def _rows(room: Room) -> int:
    return await room.sql("SELECT count(*) FROM slack_event_dedup")


def _typed(event: dict[str, Any]) -> dict[str, Any]:
    """The `message` event that Slack sends beside the `app_mention` of the same text."""
    return {**event, "type": "message", "channel_type": "channel"}


# --- What gets a row ---


async def test_what_is_not_for_the_bot_gets_no_row(room: Room) -> None:
    process = await room.process()
    await process.hear(mention(text="nobody is named"))
    await process.hear(mention(bot_id="B_OTHER", user="U_OTHER_BOT"))
    await process.hear(_typed(mention(text="@daimon hello")), by_name=True)
    await room.protect(CHANNEL)
    await process.hear(mention())
    assert await _rows(room) == 0
    assert room.slack.posts() == []


@pytest.mark.parametrize(
    ("event_ts", "ts", "key", "thread"),
    [("1.1", "2.2", "1.1", "2.2"), ("1.1", None, "1.1", "1.1"), (None, "2.2", "2.2", "2.2")],
)
async def test_an_event_is_known_by_its_own_time_and_told_in_its_thread(
    room: Room, event_ts: str | None, ts: str | None, key: str, thread: str
) -> None:
    process, event = await room.process(), mention()
    for name, value in (("event_ts", event_ts), ("ts", ts)):
        event[name] = value
        if value is None:
            del event[name]
    room.slack.refuse("users.info", "user_not_found", always=True)
    await process.hear(event)
    found = await room.one("SELECT event_ts, thread_ts FROM slack_event_dedup")
    assert tuple(found) == (key, thread)
    assert len(room.slack.notices(thread=thread)) == 1


async def test_an_event_without_a_time_is_dropped(room: Room) -> None:
    process, event = await room.process(), mention()
    del event["ts"], event["event_ts"]
    with capture_logs() as logs:
        await process.hear(event)
    assert [line["event"] for line in logs] == ["slack.event_dropped.no_ts"]
    assert await _rows(room) == 0


async def test_a_workflow_that_takes_a_message_leaves_no_row(room: Room) -> None:
    await room.workflow_listens()
    process, asked = await room.process(), mention()
    await process.hear(asked)
    await process.hear(asked)
    await process.idle()
    assert await room.workflow_starts() == 1
    assert await _rows(room) == 0
    assert room.agents.asked == []


@pytest.mark.parametrize("owner", ["this process", "a reader", "a dead writer", "an old release"])
async def test_a_repeat_of_a_recorded_message_asks_no_workflow(room: Room, owner: str) -> None:
    process, asked = await room.process(), mention()
    match owner:
        case "this process":
            await process.hear(asked)
        case "a reader":
            await room.left_by("reader", asked, handled=True)
        case "a dead writer":
            await room.left_by("writer", asked)
        case _:
            await room.left_by(None, asked)
    turns = len(room.agents.asked)
    await room.workflow_listens()
    await process.hear(asked)
    await process.idle()
    assert await room.workflow_starts() == 0
    assert len(room.agents.asked) == turns
    assert await _rows(room) == 1


@pytest.mark.parametrize("how", ["fails", "takes too long"])
@pytest.mark.parametrize("repeat", [False, True])
async def test_a_look_that_gives_no_answer_drops_nothing(
    room: Room, monkeypatch: pytest.MonkeyPatch, how: str, repeat: bool
) -> None:
    """The message goes on, and the key of its claim tells a repeat."""
    process, asked = await room.process(), mention()
    if repeat:
        await process.hear(asked)
    turns = len(room.agents.asked)
    with capture_logs() as logs, monkeypatch.context() as limits:
        if how == "fails":
            room.faults.fail_statement(LOOK)
            await process.hear(asked)
        else:
            limits.setattr(message_lifecycle, "STORE_S", 0.2)
            async with room.sessions() as other:
                await other.execute(text("LOCK TABLE slack_event_dedup"))
                running = process.hears(asked)
                await until(lambda: any(line["event"] == LOOK_FAILED for line in logs))
                limits.undo()
                await other.rollback()
            await running
    assert [line["event"] for line in logs].count(LOOK_FAILED) == 1
    assert len(room.agents.asked) == (turns if repeat else 1)
    assert await process.row(asked) == (True, "card", False, True)
    assert room.slack.notices() == []


@pytest.mark.parametrize("first", ["app_mention", "message", "both at once"])
async def test_the_two_events_of_one_message_run_one_turn(room: Room, first: str) -> None:
    """The text tags the app and types its name, and Slack's socket delivers both."""
    process, asked = await room.process(), mention("@daimon hello")
    process.app.runtime.settings.features["plain_text_mentions"] = "on"
    pair = [asked, _typed(asked)] if first != "message" else [_typed(asked), asked]
    heard: list[bool] = []
    real = process.app._handle_app_mention  # pyright: ignore[reportPrivateUsage]

    async def hears(event: dict[str, Any], *, by_name: bool = False, **named: Any) -> None:
        heard.append(by_name)
        await real(event, by_name=by_name, **named)

    process.app._handle_app_mention = hears  # type: ignore[method-assign]
    for event in pair:
        await process.delivers(event)
        if first != "both at once":
            await process.idle()
    await process.idle()
    assert sorted(heard) == [False, True], "the listener took each for what it is"
    assert len(room.agents.asked) == 1
    assert await process.row(asked) == (True, "card", False, True)


async def test_one_event_twice_runs_one_turn(room: Room) -> None:
    process, asked = await room.process(), mention()
    await asyncio.gather(process.hears(asked), process.hears(asked))
    await process.idle()
    assert len(room.agents.asked) == 1
    assert await _rows(room) == 1


# --- A claim that gives no answer ---


async def test_a_claim_that_was_not_written_is_told_once(room: Room) -> None:
    process, asked = await room.process(), mention()
    room.faults.fail_commit(CLAIM)
    await process.hear(asked)
    assert await process.row(asked) == (True, "failed", True, True)
    assert len(room.slack.notices(thread=asked["ts"])) == 1
    await process.round()
    assert len(room.slack.notices()) == 1
    assert room.agents.asked == []


async def test_a_claim_that_landed_without_an_answer_is_told_once(room: Room) -> None:
    process, asked = await room.process(), mention()
    room.faults.fail_commit(CLAIM, landed=True)
    await process.hear(asked)
    assert await process.row(asked) == (True, "failed", True, True)
    assert len(room.slack.notices(thread=asked["ts"])) == 1
    await process.round()
    assert len(room.slack.notices()) == 1


async def test_an_insert_that_never_answered_is_not_this_deliverys_row(room: Room) -> None:
    """Another delivery of the event has the row and runs: this one says nothing of it."""
    process, asked = await room.process(), mention()
    reached, go_on = room.slack.hold("auth.test")
    late = process.hears(asked)
    await reached.wait()
    process.app._bot_user_ids[TEAM] = "U_BOT"  # pyright: ignore[reportPrivateUsage]
    running = await process.busy_with(asked)
    room.faults.fail_statement(CLAIM)
    go_on.set()
    await late
    assert room.faults.pending == 0
    assert room.slack.notices() == []
    room.agents.may_answer.set()
    await running
    assert await process.row(asked) == (True, "card", False, True)


@pytest.mark.parametrize("found_by", ["the claim", "the fallback"])
@pytest.mark.parametrize("pressed", [False, True])
async def test_a_known_conflict_stays_one_when_its_transaction_fails(
    room: Room, pressed: bool, found_by: str
) -> None:
    """It found somebody else's row, and then its own way out broke. Who has the row
    also answers a press, which is otherwise told at once."""
    process, asked = await room.process(), mention()
    if pressed:
        asked = press(asked["ts"])
    reached, go_on = room.slack.hold("auth.test")
    running = process.hears(asked)
    await reached.wait()
    await room.left_by("writer", asked, silent_for_s=0)
    if found_by == "the fallback":
        room.faults.fail_statement(CLAIM)
    room.faults.fail_commit(CLAIM)
    go_on.set()
    await running
    assert room.faults.pending == 0
    assert await process.row(asked) == (False, None, False, False)
    assert room.slack.notices() == []


@pytest.mark.parametrize("before", ["the fallback", "the notice"])
async def test_a_failed_claim_does_not_end_the_message_of_another_delivery(
    room: Room, before: str
) -> None:
    """Slack sends the event again, and the second delivery gets the row and runs, while the
    first one works out what became of its own claim, which was rolled back."""
    process, asked = await room.process(), mention()
    messages = process.messages
    reached, go_on = asyncio.Event(), asyncio.Event()

    def holds(real: Any, call: int) -> Any:
        calls = 0

        async def held(*given: Any, **named: Any) -> Any:
            nonlocal calls
            calls += 1
            if calls == call:
                reached.set()
                await go_on.wait()
            return await real(*given, **named)

        return held

    room.faults.fail_commit(CLAIM)
    if before == "the fallback":
        messages.write = holds(messages.write, 3)  # The look, the claim, and then this.
    else:
        room.faults.fail_commit(CLAIM)
        messages.channel_rule = holds(messages.channel_rule, 1)
    failed = process.hears(asked)
    await reached.wait()
    admitted, admit = room.slack.hold("users.info")
    running = process.hears(asked)
    await admitted.wait()
    go_on.set()
    await failed
    assert room.faults.pending == 0
    assert room.slack.notices() == []
    admit.set()
    await running
    assert await process.row(asked) == (True, "card", False, True)


async def test_a_claim_given_up_before_its_commit_is_not_this_deliverys_row(
    room: Room, monkeypatch: pytest.MonkeyPatch
) -> None:
    """It was told "new", but the commit was never sent. Another delivery to this process,
    which waited for the key, has the row then."""
    process, asked = await room.process(), mention()
    messages, others = process.messages, list[asyncio.Task[Any]]()
    real, writes = messages.write, count(1)

    async def again() -> None:
        async with room.sessions.begin() as session:
            row = {name: asked[name] for name in ("channel", "event_ts")}
            thread = asked.get("thread_ts") or asked["ts"]
            answer = await app_module.claim_event(
                session, **row, team_id=TEAM, thread_ts=thread, visible=True, owner_key=process.me
            )
            assert answer == "new"

    async def write(work: Any, **named: Any) -> Any:
        if next(writes) != 2:  # The look for the row, the claim, and then its receipt.
            return await real(work, **named)

        async def stuck(session: Any) -> None:
            await work(session)  # The claim has its answer from here on.
            others.append(asyncio.create_task(again()))
            await room.waits_for_a_lock()
            await asyncio.Event().wait()

        return await real(stuck, **named)

    with monkeypatch.context() as limits:
        limits.setattr(messages, "write", write)  # patch-ok: a limit that runs out
        limits.setattr(message_lifecycle, "STORE_S", 0.5)
        await process.hear(asked)
    (other,) = others
    await other
    assert await process.row(asked) == (False, None, False, True)
    assert room.slack.notices() == []


async def test_a_written_receipt_is_told_although_another_delivery_waits(room: Room) -> None:
    """That one has its token but asks for the row later, finds it taken, and says nothing."""
    process, asked = await room.process(), mention()
    real, reached, go_on = process.app._claim_row, asyncio.Event(), asyncio.Event()  # pyright: ignore[reportPrivateUsage]

    async def claims(*given: Any) -> Any:
        if not reached.is_set():
            reached.set()
            await go_on.wait()
        return await real(*given)

    process.app._claim_row = claims  # type: ignore[method-assign]
    other = process.hears(asked)
    await reached.wait()
    room.faults.fail_commit(CLAIM)
    await process.hear(asked)
    assert process.holds(asked)
    go_on.set()
    await other
    await process.round()
    assert await process.row(asked) == (True, "failed", True, True)
    assert len(room.slack.notices(thread=asked["ts"])) == 1
    assert room.agents.asked == []


async def test_a_claim_nobody_can_check_is_told_at_once(room: Room) -> None:
    process, asked = await room.process(), mention()
    room.faults.fail_commit(CLAIM)
    room.faults.fail_commit(CLAIM)
    await process.hear(asked)
    assert await process.row(asked) is None
    assert len(room.slack.notices(thread=asked["ts"])) == 1


async def test_a_claim_that_waits_too_long_does_not_land_later(
    room: Room, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Somebody else's insert of the key is open past the limit, then goes back."""
    process, asked = await room.process(), mention()
    with monkeypatch.context() as limits:
        limits.setattr(message_lifecycle, "STORE_S", 0.2)
        async with room.sessions() as other:
            await other.execute(
                text(
                    "INSERT INTO slack_event_dedup (team_id, channel, event_ts) VALUES (:t, :c, :e)"
                ),
                {"t": TEAM, "c": CHANNEL, "e": asked["ts"]},
            )
            running = process.hears(asked)
            await running
            assert not process.holds(asked)
            await other.rollback()
    await process.idle()
    assert await process.row(asked) is None
    assert len(room.slack.notices(thread=asked["ts"])) == 1


async def test_a_write_nobody_waits_for_is_not_committed(
    room: Room, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Also when its work goes on although it was cancelled."""
    process, ended = await room.process(), asyncio.Event()
    sent: list[bool] = []

    async def work(session: AsyncSession) -> None:
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.Event().wait()
        await session.execute(text("UPDATE tenants SET retired_at = now()"))
        ended.set()

    with monkeypatch.context() as limits:
        limits.setattr(message_lifecycle, "STORE_S", 0.05)
        with pytest.raises(TimeoutError):
            await process.messages.write(work, committing=lambda: sent.append(True))
    async with hang_limit("the work that was given up"):
        await ended.wait()
    assert await room.sql("SELECT count(*) FROM tenants WHERE retired_at IS NOT NULL") == 0
    assert sent == []


async def test_the_pass_leaves_a_message_alone_on_its_way_to_the_queue(room: Room) -> None:
    process, asked = await room.process(), mention()
    real, reached, go_on = process.app._claim, asyncio.Event(), asyncio.Event()  # pyright: ignore[reportPrivateUsage]

    async def claimed(*args: Any) -> bool:
        ours = await real(*args)
        reached.set()
        await go_on.wait()
        return ours

    process.app._claim = claimed  # type: ignore[method-assign]
    running = process.hears(asked)
    await reached.wait()
    await process.round()
    assert await process.row(asked) == (False, None, False, True)
    assert room.slack.notices() == []
    go_on.set()
    await running
    await process.idle()
    assert await process.row(asked) == (True, "card", False, True)


@pytest.mark.parametrize("then", ["it ends", "it does not end"])
async def test_a_close_waits_for_a_write_that_its_handler_gave_up(
    room: Room, monkeypatch: pytest.MonkeyPatch, then: str
) -> None:
    """The handler's time was up, and the transaction still unwinds. One that never does is
    counted."""
    process, go_on = await room.process(), asyncio.Event()

    async def work(_: AsyncSession) -> None:
        while not (go_on.is_set() or room.over):
            with contextlib.suppress(asyncio.CancelledError):
                await go_on.wait()

    with monkeypatch.context() as limits:
        limits.setattr(message_lifecycle, "STORE_S", 0.05)
        with pytest.raises(TimeoutError):
            await process.messages.write(work)
    if then == "it does not end":
        clock = process.app.runtime.stop_clock
        clock.limit_s, clock.close_s = 0.4, 0.1
    closing = asyncio.create_task(process.messages.close())
    await until(lambda: process.messages.message_pass.cut_off)
    assert not closing.done()
    with pytest.raises(RuntimeError, match="stopped writing"):
        await process.messages.write(work)
    with capture_logs() as logs:
        if then == "it ends":
            go_on.set()
        await closing
        go_on.set()
    left = [{name: line[name] for name in ("rows", "calls", "unrecorded")} for line in logs]
    assert left == ([] if then == "it ends" else [{"rows": 0, "calls": 1, "unrecorded": 0}])


@pytest.mark.parametrize("registration", ["silent", "pruned"])
async def test_a_fenced_claim_leaves_the_message_to_the_next_process(
    room: Room, registration: str
) -> None:
    process, asked = await room.process(), mention()
    if registration == "silent":
        await process.gone()
    else:
        await room.sql("DELETE FROM message_workers")
    await process.hear(asked)
    assert room.slack.posts() == []
    assert await process.row(asked) == (False, None, False, True)
    following = await room.process()
    await following.round()
    assert room.slack.notices(thread=asked["ts"]) == [FAILED_NOTICE]


async def test_a_fenced_press_is_told_at_once(room: Room) -> None:
    process, pressed = await room.process(), press(mention()["ts"])
    await process.gone()
    await process.hear(pressed)
    assert len(room.slack.notices(thread=pressed["thread_ts"])) == 1
    following = await room.process()
    await following.round()
    assert len(room.slack.notices()) == 1


async def test_an_error_between_the_claim_and_the_queue_is_told_once(room: Room) -> None:
    process, asked = await room.process(), mention()
    room.faults.fail_statement("SELECT tenants.turn_cap")
    await process.hear(asked)
    assert room.faults.pending == 0
    assert await process.row(asked) == (True, "failed", True, True)
    assert len(room.slack.notices(thread=asked["ts"])) == 1


# --- During a stop ---


async def test_a_late_mention_is_kept_for_the_next_process(room: Room) -> None:
    process, asked = await room.process(), mention()
    process.app.begin_stop()
    await process.hear(asked)
    assert room.slack.posts() == []
    assert await process.row(asked) == (False, None, False, True)
    await process.gone()
    following = await room.process()
    await following.round()
    assert room.slack.notices(thread=asked["ts"]) == [FAILED_NOTICE]


async def test_a_late_word_to_somebody_else_gets_no_row(room: Room) -> None:
    process = await room.process()
    process.app.begin_stop()
    await process.hear(mention(text="nobody is named"))
    assert await _rows(room) == 0


@pytest.mark.parametrize("when", ["before it", "on its way to the claim"])
@pytest.mark.parametrize("change", ["stops", "lost"])
async def test_a_press_that_a_stop_catches_is_told_once(room: Room, when: str, change: str) -> None:
    """Nobody else could tell of it. A process that lost its messages says nothing."""
    process, pressed = await room.process(), press(mention()["ts"])
    reached, go_on = room.slack.hold("auth.test")

    def changes() -> None:
        if change == "stops":
            process.app.begin_stop()
        else:
            process.heartbeat.lost.set()

    if when == "before it":
        changes()
    handling = process.hears(pressed)
    await reached.wait()
    if when != "before it":
        changes()
    go_on.set()
    await handling
    assert await _rows(room) == 0
    told = room.slack.notices(thread=pressed["thread_ts"])
    assert len(told) == (1 if change == "stops" else 0)
    assert all("Try again" in notice for notice in told)


async def test_a_late_event_asks_and_starts_no_workflow(room: Room) -> None:
    await room.workflow_listens()
    process, asked = await room.process(), mention()
    process.app.begin_stop()
    await process.hear(asked)
    assert await room.workflow_starts() == 0
    assert await process.row(asked) == (False, None, False, True)


@pytest.mark.parametrize("where", ["in this process", "in another one"])
async def test_a_late_event_of_a_message_a_workflow_took_is_dropped(room: Room, where: str) -> None:
    await room.workflow_listens()
    process, asked = await room.process(), mention()
    earlier = process if where == "in this process" else await room.process()
    await earlier.hear(asked)
    assert await room.workflow_starts() == 1
    process.app.begin_stop()
    await process.hear(asked)
    assert await _rows(room) == 0


async def test_what_proves_that_a_workflow_took_a_message(room: Room) -> None:
    await room.workflow_listens()
    process, asked = await room.process(), mention()
    await process.hear(asked)

    async def taken(channel: str = CHANNEL, ts: str = asked["ts"]) -> bool:
        async with room.sessions() as session:
            return await chat_message_taken(
                session, tenant_id=TENANT, platform="slack", channel_id=channel, message_id=ts
            )

    assert await taken()
    assert not await taken(channel="C_OTHER")
    assert not await taken(ts="1.1")
    await room.sql("UPDATE workflow_trigger_events SET payload = NULL")
    assert await taken(channel="C_OTHER"), "its payload is gone, so it may be this message"
    await room.sql("UPDATE workflow_trigger_events SET status = 'duplicate'")
    assert not await taken()


async def test_a_late_event_whose_workflow_cannot_be_read_is_dropped(room: Room) -> None:
    process, asked = await room.process(), mention()
    process.app.begin_stop()
    room.faults.fail_statement("workflow_trigger_events")
    await process.hear(asked)
    assert room.faults.pending == 0
    assert await _rows(room) == 0
    assert room.slack.posts() == []


@pytest.mark.parametrize("first", ["app_mention", "message"])
async def test_a_late_event_waits_for_its_twin_at_a_workflow_that_takes_it(
    room: Room, first: str
) -> None:
    """The two events of one text: one stands inside the workflow's gate when the stop begins,
    the other comes after."""
    await room.workflow_listens()
    process, asked = await room.process(), mention()
    process.app.runtime.settings.features["plain_text_mentions"] = "on"
    typed = first == "message"
    reached, go_on = room.slack.hold("chat.getPermalink")
    inside = process.hears(_typed(asked) if typed else asked, by_name=typed)
    await reached.wait()
    process.app.begin_stop()
    late = process.hears(asked if typed else _typed(asked), by_name=not typed)
    if typed:
        await until(lambda: process.holds(asked))
    else:
        await late  # It names the app, so its `app_mention` is the one that counts.
    assert await _rows(room) == 0
    go_on.set()
    await asyncio.gather(inside, late)
    await process.idle()
    assert await room.workflow_starts() == 1
    assert await _rows(room) == 0
    assert room.slack.notices() == []


@pytest.mark.parametrize("first", ["app_mention", "message"])
@pytest.mark.parametrize("where", ["at the workflows", "at the switch"])
async def test_a_late_event_is_stored_when_no_workflow_takes_its_twin(
    room: Room, first: str, where: str
) -> None:
    process, asked = await room.process(), mention()
    features = process.app.runtime.settings.features
    features["plain_text_mentions"] = "on"
    typed = first == "message"
    reached, go_on = asyncio.Event(), asyncio.Event()

    async def nobody(*_: Any, **__: Any) -> bool:
        reached.set()
        await go_on.wait()
        return False

    async def switch(*_: Any) -> bool:
        reached.set()
        await go_on.wait()
        return True

    with pytest.MonkeyPatch.context() as gate:
        if where == "at the workflows":
            gate.setattr(workflow_cards, "claim_mention", nobody)  # patch-ok: a gate that waits
        elif typed:
            process.app._plain_text_mentions_on = switch  # type: ignore[method-assign]
        else:
            process.app._already_recorded = _after(reached, go_on)  # type: ignore[method-assign]
        inside = process.hears(_typed(asked) if typed else asked, by_name=typed)
        await reached.wait()
        process.app.begin_stop()
        late = process.hears(asked if typed else _typed(asked), by_name=not typed)
        if where == "at the switch" and typed:
            await late  # Nothing that could start a workflow is under way.
            assert await process.row(asked) == (False, None, False, True)
        go_on.set()
        await asyncio.gather(inside, late)
    assert await process.row(asked) == (False, None, False, True)
    await process.gone()
    await (await room.process()).round()
    assert room.slack.notices(thread=asked["ts"]) == [FAILED_NOTICE]


def _after(reached: asyncio.Event, go_on: asyncio.Event) -> Any:
    async def look(_: Any) -> bool:
        if not reached.is_set():
            reached.set()
            await go_on.wait()
        return False

    return look


@pytest.mark.parametrize("starts", [True, False])
@pytest.mark.parametrize("switch", ["on", "off"])
@pytest.mark.parametrize("first", ["app_mention", "message"])
async def test_a_late_event_leaves_the_message_to_its_twin_in_a_stuck_gate(
    room: Room, monkeypatch: pytest.MonkeyPatch, first: str, switch: str, starts: bool
) -> None:
    """What the gate will say is not known when the wait ends, so the late one is dropped. The
    one inside goes on with the message, also where it would be dropped beside its twin."""
    process, asked = await room.process(), mention("@daimon hello")
    process.app.runtime.settings.features["plain_text_mentions"] = switch
    typed = first == "message"
    reached, go_on = asyncio.Event(), asyncio.Event()
    if starts and not (typed and switch == "off"):
        await room.workflow_listens()
        reached, go_on = room.slack.hold("chat.getPermalink")
    else:  # Where nobody listens, or only the question's gate is asked.

        async def nobody(*_: Any, **__: Any) -> bool:
            reached.set()
            await go_on.wait()
            return False

        # patch-ok: a gate that waits
        monkeypatch.setattr(workflow_asks, "claim_event", nobody)
    inside = process.hears(_typed(asked) if typed else asked, by_name=typed)
    await reached.wait()
    process.app.begin_stop()
    with monkeypatch.context() as limits:
        limits.setattr(message_lifecycle, "STORE_S", 0.2)
        await process.hear(asked)
    assert await _rows(room) == 0
    go_on.set()
    await inside
    await process.idle()
    await process.gone()
    await (await room.process()).round()
    taken = starts and not (typed and switch == "off")
    assert await room.workflow_starts() == int(taken)
    assert room.slack.notices(thread=asked["ts"]) == ([] if taken else [FAILED_NOTICE])


async def test_a_late_typed_copy_is_dropped_while_its_mention_is_in_a_stuck_gate(
    room: Room, monkeypatch: pytest.MonkeyPatch
) -> None:
    """As Slack's socket delivers the two."""
    await room.workflow_listens()
    process, asked = await room.process(), mention("@daimon hello")
    process.app.runtime.settings.features["plain_text_mentions"] = "on"
    reached, go_on = room.slack.hold("chat.getPermalink")
    await process.delivers(asked)
    await reached.wait()
    process.app.begin_stop()
    over: list[bool] = []
    real = process.app._handle_app_mention  # pyright: ignore[reportPrivateUsage]

    async def hears(event: dict[str, Any], *, by_name: bool = False, **named: Any) -> None:
        await real(event, by_name=by_name, **named)
        over.append(by_name)

    process.app._handle_app_mention = hears  # type: ignore[method-assign]
    with monkeypatch.context() as limits:
        limits.setattr(message_lifecycle, "STORE_S", 0.1)
        await process.delivers(_typed(asked))
        await until(lambda: over == [True])
    go_on.set()
    await process.idle()
    assert await room.workflow_starts() == 1 and await _rows(room) == 0
    assert room.slack.notices() == [] and room.agents.asked == []


async def test_an_answer_to_a_question_counts_as_taken_before_its_notice(room: Room) -> None:
    """The question is settled, and Slack refuses the notice after it."""
    process = await room.process()
    asked = mention("yes", thread=mention()["ts"])
    settled = Claimed(status="refused", text="You can't answer this.")

    async def settles(*_: Any, **__: Any) -> Claimed:
        return settled

    room.slack.refuse("chat.postMessage")
    with pytest.MonkeyPatch.context() as workflow:
        workflow.setattr(answers, "claim_reply", settles)  # patch-ok: an open question's answer
        with pytest.raises(SlackApiError):
            await process.hear(asked)
    process.app.begin_stop()
    await process.hear(asked)
    assert await _rows(room) == 0


async def test_two_late_deliveries_are_one_row(room: Room) -> None:
    process, asked = await room.process(), mention()
    process.app.begin_stop()
    await asyncio.gather(process.hears(asked), process.hears(asked))
    assert await process.row(asked) == (False, None, False, True)
    assert room.slack.notices() == []


async def test_nothing_is_stored_after_the_last_cut(room: Room) -> None:
    process, asked = await room.process(), mention()
    await process.stop()
    with capture_logs() as logs:
        await process.hear(asked)
    assert [line["event"] for line in logs] == ["slack.event_dropped.stopping"]
    assert await _rows(room) == 0
