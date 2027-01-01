"""What the recovery asks of Slack: may it look, may it post, did it arrive; and the reader."""

from __future__ import annotations

import time
from collections.abc import AsyncIterator
from typing import Any

import pytest
from daimon.adapters.slack.message_lifecycle import SlackMessages
from daimon.core.stores.message_endings import Owed
from daimon.core.turn.notices import FAILED_NOTICE, UNSURE_NOTICE
from sqlalchemy.ext.asyncio import AsyncEngine

from .recorded_slack import BOB, CHANNEL, TEAM, TENANT, Room, mention, open_room, press

ARCHIVE = "UPDATE tenants SET archived_at = now() WHERE id = :id"
RETIRE = "UPDATE tenants SET retired_at = now() WHERE id = :id"


@pytest.fixture
async def room(db_committing_engine: AsyncEngine, db_clean: None) -> AsyncIterator[Room]:
    async with open_room(db_committing_engine) as opened:
        yield opened


def _owed(**extra: Any) -> Owed:
    values: dict[str, Any] = {"visible": True, "thread_ts": "5.5", **extra}
    fields: dict[str, Any] = {"key": (TEAM, CHANNEL, "5.5"), "marked": None, "extra": values}
    for name in Owed.__dataclass_fields__:
        fields.setdefault(name, None)
    return Owed(**fields)


@pytest.mark.parametrize(
    ("change", "answer"),
    [
        ("nothing", "yes"),
        ("protected", "no"),
        ("no token", "no"),
        ("archived", "no"),
        ("retired", "no"),
        ("a press", "no"),
        ("database away", "unknown"),
        ("messages lost", "unknown"),
    ],
)
async def test_who_may_see_a_notice(room: Room, change: str, answer: str) -> None:
    process, row = await room.process(), _owed()
    match change:
        case "protected":
            await room.protect(CHANNEL)
        case "no token":
            await room.sql("DELETE FROM slack_bot_tokens")
        case "archived":
            await room.sql(ARCHIVE, id=TENANT)
        case "retired":
            await room.sql(RETIRE, id=TENANT)
        case "a press":
            row = _owed(visible=False)
        case "database away":
            room.faults.away = True
        case "messages lost":
            process.heartbeat.lost.set()
        case _:
            pass
    assert await process.messages.may_post(row) == answer


@pytest.mark.parametrize(
    ("change", "told", "calls"),
    [
        ("accepted", True, 1),
        ("refused", False, 1),
        ("rate limited", False, 1),
        ("no answer", False, 1),
        ("told to wait", False, 1),
        ("server error", False, 1),
        ("protected", False, 0),
        ("no token", False, 0),
        ("messages lost", False, 0),
        ("silent for too long", False, 0),
        ("never confirmed", False, 0),
    ],
)
async def test_a_notice_counts_as_told_only_when_slack_took_it(
    room: Room, change: str, told: bool, calls: int
) -> None:
    process = await room.process()
    match change:
        case "refused":
            room.slack.refuse("chat.postMessage")
        case "rate limited":
            room.slack.refuse("chat.postMessage", "ratelimited")
        case "told to wait":
            room.slack.status("chat.postMessage", 429, headers={"Retry-After": "0"})
        case "server error":
            room.slack.status("chat.postMessage", 503)
        case "no answer":
            room.slack.fail("chat.postMessage", always=True)
        case "protected":
            await room.protect(CHANNEL)
        case "no token":
            await room.sql("DELETE FROM slack_bot_tokens")
        case "messages lost":
            process.heartbeat.lost.set()
        case "silent for too long":
            process.heartbeat.confirmed_at = time.monotonic() - 141
        case "never confirmed":
            process.heartbeat.confirmed_at = None
        case _:
            pass
    assert await process.messages.tell(_owed(), "failed") is told
    posted = room.slack.of("chat.postMessage")
    assert len(posted) == calls
    if calls:
        assert (posted[0].args["channel"], posted[0].args["thread_ts"]) == (CHANNEL, "5.5")
        assert posted[0].text == FAILED_NOTICE


async def test_a_rate_limit_holds_up_only_the_notices_of_its_workspace(room: Room) -> None:
    """The rest of a backlog does not run into the limit that Slack just named."""
    await room.workspace("T_OTHER")
    first, second, other = mention(), mention(), mention()
    for event, team in ((first, TEAM), (second, TEAM), (other, "T_OTHER")):
        await room.left_by("writer", event, team_id=team)
    process = await room.process()
    room.slack.status("chat.postMessage", 429, headers={"Retry-After": "20"})
    await process.round()

    def tried() -> list[str]:
        return [call.args["thread_ts"] for call in room.slack.of("chat.postMessage")]

    assert tried() == [first["ts"], other["ts"]]
    await process.round()
    assert tried() == [first["ts"], other["ts"]], "the 20 seconds are not over"
    process.messages.clock = lambda: time.monotonic() + 21
    await process.round()
    assert tried() == [first["ts"], other["ts"], first["ts"], second["ts"]]


@pytest.mark.parametrize("change", ["retired", "protected", "lost"])
async def test_what_changes_during_the_lookup_counts(room: Room, change: str) -> None:
    """The channel closes, or the messages are lost, while the workspace is looked up."""
    process = await room.process()
    messages: SlackMessages = process.messages
    real = messages.may_post

    async def changes(row: Owed) -> Any:
        match change:
            case "retired":
                await room.sql(RETIRE, id=TENANT)
            case "protected":
                await room.protect(CHANNEL)
            case _:
                answer = await real(row)
                process.heartbeat.lost.set()
                return answer
        return await real(row)

    messages.may_post = changes  # type: ignore[method-assign]
    assert await messages.tell(_owed(), "failed") is False
    assert room.slack.posts() == []


async def test_lost_messages_stay_lost(room: Room) -> None:
    process = await room.process()
    process.heartbeat.confirmed_at = time.monotonic() - 141
    assert not process.messages.owns()
    process.heartbeat.confirmed_at = time.monotonic()
    assert not process.messages.owns()
    assert not await process.messages.may_scan()


async def test_the_pass_does_not_look_while_no_beat_is_confirmed(room: Room) -> None:
    """Nobody has noticed the loss yet: the look itself does."""
    process = await room.process()
    assert await process.messages.may_scan()
    process.heartbeat.confirmed_at = time.monotonic() - 141
    assert not process.heartbeat.lost.is_set()
    assert not await process.messages.may_scan()


@pytest.mark.parametrize("change", ["no token", "archived", "retired"])
async def test_a_workspace_that_left_is_not_looked_at(room: Room, change: str) -> None:
    asked = mention()
    await room.left_by("writer", asked)
    statement = {"no token": "DELETE FROM slack_bot_tokens", "archived": ARCHIVE}.get(
        change, RETIRE
    )
    await room.sql(statement, **({} if change == "no token" else {"id": TENANT}))
    process = await room.process()
    await process.round()
    assert room.slack.posts() == []
    assert (await process.row(asked) or ())[:3] == (False, None, False)


# --- With the switch off ---


async def test_a_reader_marks_a_mention_as_seen_and_writes_nothing_else(room: Room) -> None:
    process, first = await room.process("reader"), mention()
    assert process.messages.queue is None
    running = await process.busy_with(first)
    second = mention("and this", user=BOB, thread=first["ts"])
    await process.hear(second)
    room.agents.may_answer.set()
    await running
    await process.idle()
    refused = mention()
    room.slack.refuse("users.info", "user_not_found", always=True)
    await process.hear(refused)
    await process.stop()
    found = await room.sql(
        "SELECT count(*) FROM slack_event_dedup WHERE handled AND visible AND ending IS NULL"
        " AND shown_at IS NULL AND owner_key IS NULL AND thread_ts IS NULL AND decided_at IS NULL"
    )
    assert found == 3
    assert len(room.agents.asked) == 2


async def test_a_reader_starts_a_workflow_for_a_repeat_as_before(room: Room) -> None:
    """Main asks the workflows before it looks for a repeat, and so does a reader."""
    asked = mention()
    await room.left_by("writer", asked)
    await room.workflow_listens()
    process = await room.process("reader")
    await process.hear(asked)
    assert await room.workflow_starts() == 1


async def test_a_reader_drops_a_late_mention(room: Room) -> None:
    process, asked = await room.process("reader"), mention()
    process.app.begin_stop()
    await process.hear(asked)
    assert await process.row(asked) is None
    assert room.slack.posts() == []


@pytest.mark.parametrize("mode", ["writer", "reader"])
@pytest.mark.parametrize(
    ("left", "notices", "ending"),
    [
        ({}, [FAILED_NOTICE], "failed"),
        ({"handled": True, "ending": "failed"}, [FAILED_NOTICE], "failed"),
        ({"handled": True, "ending": "unknown"}, [UNSURE_NOTICE], "unknown"),
        ({"handled": True, "ending": "card"}, [], "card"),
        ({"visible": False}, [], "refused"),
    ],
)
async def test_either_kind_of_process_finishes_what_a_dead_writer_left(
    room: Room, mode: str, left: dict[str, Any], notices: list[str], ending: str
) -> None:
    asked = mention()
    await room.left_by("writer", asked, **left)
    process = await room.process(mode)
    await process.round()
    await process.round()
    assert room.slack.notices() == notices
    handled, ended, _, _ = await process.row(asked) or (None, None, None, None)
    assert (handled, ended) == (True, ending)


async def test_rows_of_earlier_releases_and_of_readers_stay_as_they_are(room: Room) -> None:
    await room.left_by(None, mention())
    await room.left_by("reader", mention(), handled=True)
    every = "SELECT string_agg(d::text, '|' ORDER BY event_ts) FROM slack_event_dedup d"
    before = await room.sql(every)
    for mode in ("reader", "writer"):
        await (await room.process(mode)).round()
    assert await room.sql(every) == before
    assert room.slack.posts() == []


async def test_a_living_process_keeps_its_rows(room: Room) -> None:
    asked = mention()
    await room.left_by("writer", asked, silent_for_s=100)
    process = await room.process()
    await process.round()
    assert await process.row(asked) == (False, None, False, False)
    assert room.slack.posts() == []


async def test_a_press_left_in_the_queue_is_not_told_by_a_later_process(room: Room) -> None:
    pressed = press("7.7")
    await room.left_by("writer", pressed, visible=False, handled=True, ending="failed")
    process = await room.process()
    await process.round()
    assert room.slack.posts() == []
