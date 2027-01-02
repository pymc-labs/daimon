"""Where messages are recorded: several messages in one turn, rules nobody can read, both kinds
of process beside and after each other, and what a stop leaves alone."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from typing import Any

import pytest
from daimon.adapters.slack import app as app_module
from daimon.adapters.slack import message_lifecycle
from daimon.core.config import load_settings
from daimon.core.features.registry import FEATURES
from daimon.core.turn.notices import FAILED_NOTICE, UNSURE_NOTICE
from daimon.testing.hang_limit import hang_limit
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

from .recorded_slack import (
    BOB,
    CHANNEL,
    TENANT,
    Call,
    Process,
    Room,
    Socket,
    mention,
    open_room,
    refusal,
    stop_soon,
    until,
)

WAITS = (False, None, False, True)
TOLD = (True, "failed", True, True)
CARD = (True, "card", False, True)


@pytest.fixture
async def room(db_committing_engine: AsyncEngine, db_clean: None) -> AsyncIterator[Room]:
    async with open_room(db_committing_engine) as opened:
        yield opened


# --- The rule of the channel ---


@pytest.mark.parametrize("then", ["open", "protected"])
@pytest.mark.parametrize("where", ["first turn", "full queue"])
async def test_a_rule_nobody_can_read_leaves_the_message_waiting(
    room: Room, where: str, then: str
) -> None:
    """Neither answered nor refused: the pass asks again, and tells once it knows."""
    process, asked = await room.process(cap=100 if where == "first turn" else 0), mention()
    process.app.turn_queue.max_queued_per_tenant = 0 if where == "full queue" else 10
    messages = process.messages
    real = messages.channel_rule

    async def unreadable(*_: Any, **__: Any) -> Any:
        return "unknown"

    messages.channel_rule = unreadable  # type: ignore[method-assign]
    await process.hear(asked)
    await process.idle()
    assert room.agents.asked == [] and room.slack.posts() == []
    assert room.slack.of("chat.postEphemeral") == []
    assert await process.row(asked) == WAITS
    messages.channel_rule = real  # type: ignore[method-assign]
    if then == "protected":
        await room.protect(CHANNEL)
    await process.round()
    assert room.slack.notices(thread=asked["ts"]) == ([FAILED_NOTICE] if then == "open" else [])
    assert await process.row(asked) == (TOLD if then == "open" else (True, "refused", True, True))


async def test_a_live_notice_goes_out_when_the_rule_cannot_be_read_any_more(
    room: Room, monkeypatch: pytest.MonkeyPatch
) -> None:
    """It was open when the message was taken, and nothing says that this changed."""
    process, asked = await room.process(), mention()
    reached, go_on = asyncio.Event(), asyncio.Event()

    async def closes(_: Call) -> dict[str, Any]:
        reached.set()
        await go_on.wait()
        return refusal()

    room.slack.on("chat.postMessage", closes)
    running = process.hears(asked)
    await reached.wait()
    async with room.sessions() as other:
        await other.execute(text("LOCK TABLE tenant_access_policies IN ACCESS EXCLUSIVE MODE"))
        with monkeypatch.context() as limits:
            limits.setattr(message_lifecycle, "RULE_S", 0.2)
            go_on.set()
            await running
            await process.idle()
        await other.rollback()
    assert len(room.slack.notices(thread=asked["ts"])) == 1
    assert await process.row(asked) == TOLD


# --- Before the turn ---


async def test_an_error_between_the_claim_and_the_queue_keeps_its_cause(
    room: Room, monkeypatch: pytest.MonkeyPatch
) -> None:
    process, asked = await room.process(), mention()

    async def breaks(*_: Any, **__: Any) -> int:
        raise SQLAlchemyError("the cap cannot be read")

    monkeypatch.setattr(app_module, "get_turn_cap", breaks)  # patch-ok: a database error there
    await process.hear(asked)
    assert len(room.slack.notices(thread=asked["ts"])) == 1
    assert await process.row(asked) == TOLD


async def test_a_process_registered_as_the_other_kind_tells_and_leaves_no_owed_row(
    room: Room,
) -> None:
    process, asked = await room.process(), mention()
    await room.sql("UPDATE message_workers SET mode = 'reader' WHERE owner_key = :k", k=process.me)
    await process.hear(asked)
    assert len(room.slack.notices(thread=asked["ts"])) == 1
    assert await room.sql("SELECT count(*) FROM slack_event_dedup WHERE NOT handled") == 0
    assert room.agents.asked == []


# --- Several messages in one turn ---


async def _two_wait(room: Room, process: Process) -> tuple[asyncio.Task[None], list[Any]]:
    """A turn under way, and two messages of one other person behind it."""
    first = mention()
    running = await process.busy_with(first)
    two = [mention(words, user=BOB, thread=first["ts"]) for words in ("one", "two")]
    for message in two:
        await process.hear(message)
    return running, two


async def test_a_message_somebody_else_took_leaves_the_others_of_its_turn(room: Room) -> None:
    process = await room.process()
    with capture_logs() as logs:
        running, (gone, stays) = await _two_wait(room, process)
        reached, go_on = room.slack.hold("users.info")
        room.agents.may_answer.set()
        await reached.wait()
        await room.sql(
            "UPDATE slack_event_dedup SET handled = true, ending = 'failed', shown_at = now()"
            " WHERE event_ts = :ts",
            ts=gone["event_ts"],
        )
        go_on.set()
        await running
        await process.idle()
    assert await process.row(stays) == CARD
    assert len(room.agents.asked) == 2
    assert '"one"' not in room.agents.asked[1]
    assert room.slack.notices() == []
    assert not [line for line in logs if line["event"] in ("turn.failed", "turn.user_failure")]


async def test_each_message_of_a_refused_card_is_owed_a_notice(room: Room) -> None:
    process = await room.process()
    running, two = await _two_wait(room, process)

    async def refuses(call: Call) -> dict[str, Any] | None:
        return refusal("internal_error") if "the answer" not in call.text else None

    reached, go_on = room.slack.hold("users.info")
    room.agents.may_answer.set()
    await reached.wait()
    room.slack.on("chat.postMessage", refuses, always=True)
    go_on.set()
    await running
    await process.idle()
    for message in two:
        assert await process.row(message) == (True, "failed", False, True)
    room.slack.scripts.clear()
    before = len(room.slack.notices())
    await process.round()
    assert room.slack.notices()[before:] == [FAILED_NOTICE, FAILED_NOTICE]
    for message in two:
        assert await process.row(message) == TOLD


# --- A cut that comes while a step ignores it ---


async def test_a_save_that_ignores_the_cut_starts_nothing_later(
    room: Room, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The card is up and its id not saved: the next start finds it. The turn that comes back
    later does not go on."""
    process, asked = await room.process(), mention()
    real = app_module.record_turn_card_message
    reached, go_on = asyncio.Event(), asyncio.Event()

    async def deaf(*given: Any, **named: Any) -> bool:
        reached.set()
        while not (go_on.is_set() or room.over):
            try:
                await go_on.wait()
            except asyncio.CancelledError:
                continue
        return await real(*given, **named)

    monkeypatch.setattr(app_module, "record_turn_card_message", deaf)  # patch-ok: a slow save
    running = process.hears(asked)
    await reached.wait()
    with pytest.MonkeyPatch.context() as limits:
        limits.setattr(app_module, "STORE_S", 0.3)
        limits.setattr(message_lifecycle, "STORE_S", 0.3)
        await stop_soon(process)
    left = await process.row(asked)
    assert left == (True, "card", False, True), "the second save is cut as well"
    calls = len(room.slack.calls)
    go_on.set()
    async with hang_limit("the deaf turn"):
        await asyncio.wait({running})
    assert room.agents.asked == [] and len(room.slack.calls) == calls
    assert await process.row(asked) == left
    assert await room.sql("SELECT count(*) FROM turn_card_intents WHERE message_id IS NULL") == 1
    assert process.messages.pending == set()


# --- Direct messages, and a process that records nothing ---


async def test_the_cut_leaves_other_work_alone(room: Room) -> None:
    """A direct message's task is not a channel message's: only its registered turn is cut."""
    process = await room.process()
    go_on = asyncio.Event()

    async def direct() -> None:
        await go_on.wait()

    task = process.app._spawn(direct())  # pyright: ignore[reportPrivateUsage]
    await stop_soon(process)
    assert not task.done()
    go_on.set()
    await task


async def test_a_stop_of_a_process_that_records_nothing_cancels_no_handler(room: Room) -> None:
    """As in earlier releases: one that has no registered turn goes on, and the socket closes
    last."""
    process, asked = await room.process("reader"), mention()
    reached, go_on = room.slack.hold("users.info")
    running = process.hears(asked)
    await reached.wait()
    order: list[str] = []

    async def closes() -> None:
        order.append("socket" if not running.cancelled() else "cancelled")

    await stop_soon(process, Socket(closes))
    assert order == ["socket"] and not running.done()
    go_on.set()
    async with hang_limit("the handler"):
        await asyncio.wait({running})
    assert not running.cancelled()


async def test_a_cancelled_waiter_ends_the_recovery_where_nothing_is_recorded(room: Room) -> None:
    """As in earlier releases."""
    process = await room.process("reader")
    shared = asyncio.create_task(asyncio.Event().wait())
    process.app._orphan_recovery_task = shared  # type: ignore[assignment]  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]
    waiter = process.hears(mention())
    awaited: Any = shared
    await until(lambda: awaited._callbacks)
    waiter.cancel()
    async with hang_limit("the cancelled waiter"):
        await asyncio.wait({waiter, shared})
    assert shared.cancelled()


# --- Processes beside and after each other ---


async def test_two_processes_end_one_message_once(room: Room) -> None:
    asked = mention()
    await room.left_by("writer", asked)
    both = [await room.process(mode) for mode in ("writer", "reader")]
    await asyncio.gather(*(one.round() for one in both))
    for one in both:
        await one.round()
    assert room.slack.notices() == [FAILED_NOTICE]


async def test_the_switch_goes_on_and_off_again(room: Room) -> None:
    """A writer dies with one message of each kind, the reader after it dies between its
    decision and its notice, and the next reader finishes."""
    earlier, asked = await room.process("reader"), mention()
    await earlier.hear(asked)
    await earlier.stop()
    await earlier.gone()
    writer, answered = await room.process(), mention()
    await writer.hear(answered)
    await writer.hear(asked)  # Slack sends it again: it is known.
    await writer.idle()
    kinds: dict[str, dict[str, Any]] = {
        "waits": {},
        "failed": {"handled": True, "ending": "failed"},
        "unknown": {"handled": True, "ending": "unknown"},
        "taken": {"handled": True, "ending": "taken"},
        "press": {"visible": False},
    }
    left = {name: mention() for name in kinds}
    for name, columns in kinds.items():
        await room.left_by("writer", left[name], **columns)
    await stop_soon(writer)
    await writer.gone()

    reader = await room.process("reader")
    room.slack.refuse("chat.postMessage", "internal_error", always=True)
    await reader.round()
    assert await reader.row(left["waits"]) == (True, "failed", False, True)
    room.slack.scripts.clear()
    tried = len(room.slack.notices())
    await reader.gone()

    last = await room.process("reader")
    for _ in range(3):
        await last.round()
    told = {name: room.slack.notices(thread=event["ts"]) for name, event in left.items()}
    assert sorted(room.slack.notices()[tried:]) == sorted(
        [FAILED_NOTICE, FAILED_NOTICE, UNSURE_NOTICE]
    )
    assert told["taken"] == [] and told["press"] == []
    assert len(room.agents.asked) == 2
    owed = "SELECT count(*) FROM slack_event_dedup WHERE NOT handled"
    assert await room.sql(owed) == 0


def test_an_older_release_does_not_start_with_the_setting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Also when it says "off": an unknown name stops the start, so it has to be absent."""
    monkeypatch.setenv("DAIMON_FEATURES__SLACK_MESSAGE_LIFECYCLE", "off")
    _loads(lambda: load_settings(_env_file=None))
    older = {name: one for name, one in FEATURES.items() if name != "slack_message_lifecycle"}
    monkeypatch.setattr(  # patch-ok: the registry of the release before this one
        "daimon.core.features.registry.FEATURES", older
    )
    with pytest.raises(ValueError, match="slack_message_lifecycle"):
        load_settings(_env_file=None)
    monkeypatch.delenv("DAIMON_FEATURES__SLACK_MESSAGE_LIFECYCLE")
    _loads(lambda: load_settings(_env_file=None))


def _loads(load: Callable[[], object]) -> None:
    """It reads the features; other settings a test machine lacks are not the question."""
    try:
        load()
    except ValueError as error:
        assert "slack_message_lifecycle" not in str(error)


# --- Continuations ---


async def test_a_follow_up_waits_for_every_continuation_of_its_dispatch(room: Room) -> None:
    """The first fails at its card, the second runs, and then the messages that came during
    either."""
    process, thread = await room.process(), mention()["ts"]
    works = [await room.work_waits(thread, what) for what in ("first", "second")]
    asked: list[dict[str, Any]] = []

    async def comes() -> None:
        room.agents.on_open = None
        more = mention("and this", thread=thread, user=BOB)
        asked.append(more)
        await process.hear(more)
        assert await process.row(more) == WAITS

    async def no_card(_: Call) -> dict[str, Any]:
        await comes()
        room.agents.on_open = comes
        return refusal()

    room.slack.on("chat.postMessage", no_card)
    await process.runs_work(thread)
    await process.idle()
    how = "SELECT status FROM task_continuations WHERE idempotency_key = :key"
    assert [await room.sql(how, key=key) for key in works] == ["skipped", "delivered"]
    assert len(asked) == 2 and len(room.agents.asked) == 2, "the work, and then both messages"
    assert "second" in room.agents.asked[0]
    assert [await process.row(message) for message in asked] == [CARD, CARD]
    assert room.slack.notices() == []


# --- What stays as it was ---


async def test_a_trigger_that_appears_between_two_deliveries_starts_both(room: Room) -> None:
    """A known gap, here to be seen: the first went on to the chat agent, and the second met a
    workflow. Each asked before either had claimed."""
    process, asked = await room.process(), mention()
    reached, go_on = room.slack.hold("auth.test")
    first = process.hears(asked)
    await reached.wait()
    await room.workflow_listens()
    await process.hear(asked)
    go_on.set()
    await first
    await process.idle()
    assert await room.workflow_starts() == 1
    assert len(room.agents.asked) == 1
    assert await process.row(asked) == CARD


async def test_a_live_refusal_does_not_ask_whether_the_workspace_is_archived(room: Room) -> None:
    """Whoever still gets answers also gets refusals; only the pass leaves such a place alone."""
    process, asked = await room.process(), mention()
    await room.sql("UPDATE tenants SET archived_at = now() WHERE id = :id", id=TENANT)
    room.slack.refuse("users.info", "user_not_found", always=True)
    await process.hear(asked)
    assert len(room.slack.notices(thread=asked["ts"])) == 1
    assert await process.row(asked) == (True, "refused", True, True)
