"""Where messages are recorded: a process that lost its messages starts and changes nothing
more, and leaves the card for the next start. Each loss comes during a wait of the real code."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterator
from dataclasses import replace
from typing import Any

import aiohttp
import pytest
from aioresponses import CallbackResult
from daimon.adapters.slack import app as app_module
from daimon.adapters.slack.agent_post import post_as_agent
from daimon.adapters.slack.interactions import resolve_web_client
from daimon.adapters.slack.thread_handoff import HAND_OVER_ACTION_ID
from daimon.core.agent_identity import AgentIdentity
from daimon.core.slack_customize_scope import (
    _NO_CUSTOMIZE_SCOPE,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.turn.notices import FAILED_NOTICE
from daimon.testing.eventually import eventually
from daimon.testing.hang_limit import hang_limit
from slack_sdk.http_retry import async_handler, builtin_async_handlers
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from .recorded_slack import (
    ALICE,
    BOB,
    CHANNEL,
    TEAM,
    Answer,
    Call,
    Process,
    Room,
    mention,
    open_room,
    until,
)

CARD = (True, "card", False, True)


@pytest.fixture
async def room(db_committing_engine: AsyncEngine, db_clean: None) -> AsyncIterator[Room]:
    async with open_room(db_committing_engine) as opened:
        yield opened


def _changes(room: Room) -> list[Call]:
    """What anybody can see of Slack's side, but for the posts and the 👀 of a turn's start."""
    methods = ("chat.update", "chat.postEphemeral", "reactions.remove", "chat.delete")
    return [call for method in methods for call in room.slack.of(method)]


async def _card_waits(room: Room) -> bool:
    """Whether the next start still finds the card."""
    return await room.sql("SELECT count(*) FROM turn_card_intents WHERE status <> 'retired'") == 1


# --- A turn ---


@pytest.mark.parametrize("change", ["lost", "stops"])
@pytest.mark.parametrize("wait", ["history", "the provider's stream"])
async def test_a_turn_reaches_its_provider_only_while_the_messages_are_ours(
    room: Room, wait: str, change: str
) -> None:
    """A stop alone does not hold it back: the card is up, and what runs is finished."""
    process, asked = await room.process(), mention("go on", thread=mention()["ts"])
    reached, go_on = asyncio.Event(), asyncio.Event()

    async def holds(*_: Any) -> None:
        reached.set()
        await go_on.wait()

    if wait == "history":
        room.slack.on("conversations.replies", holds)
    else:
        room.agents.on_open = holds
    running = process.hears(asked)
    await reached.wait()
    before = len(_changes(room))
    if change == "lost":
        process.heartbeat.lost.set()
    else:
        process.app.begin_stop()
    go_on.set()
    async with hang_limit("the turn"):
        await running
    await process.idle()
    assert await process.row(asked) == CARD
    assert len(room.agents.asked) == (0 if change == "lost" else 1)
    assert (len(_changes(room)) == before) is (change == "lost")
    assert await _card_waits(room) is (change == "lost")
    assert room.slack.notices() == []


async def test_an_error_after_the_loss_leaves_the_card_alone(room: Room) -> None:
    process, asked = await room.process(), mention("go on", thread=mention()["ts"])

    async def breaks(_: Call) -> dict[str, Any]:
        process.heartbeat.lost.set()
        return {"ok": False, "error": "internal_error"}

    room.slack.on("conversations.replies", breaks)
    await process.hear(asked)
    await process.idle()
    assert room.agents.asked == []
    assert _changes(room) == [] and await _card_waits(room)


@pytest.mark.parametrize("change", ["lost", "nothing"])
async def test_a_wait_for_a_slot_that_ends_after_the_loss_leaves_the_card_alone(
    room: Room, change: str
) -> None:
    process, first = await room.process(cap=1), mention()
    running = await process.busy_with(first)
    second = mention("another thread", user=BOB)
    waiting = process.hears(second)
    await until(lambda: room.slack.posts(thread=second["ts"]))

    async def saved() -> bool:
        card = "SELECT message_id IS NOT NULL FROM turn_card_intents WHERE thread_id = :ts"
        return bool(await room.sql(card, ts=second["ts"]))

    assert await eventually(saved), "the card never came up"
    before = len(_changes(room))
    if change == "lost":
        process.heartbeat.lost.set()
    registry = process.app._cancel_registry  # pyright: ignore[reportPrivateUsage]
    stopped = next(cancel for cancel, author in registry.values() if author == BOB)
    stopped.set()  # The Stop button of the waiting card.
    await waiting
    assert (len(_changes(room)) == before) is (change == "lost")
    room.agents.may_answer.set()
    await running


async def test_a_turn_asks_slack_nothing_more_once_its_first_reaction_met_the_loss(
    room: Room, no_jitter: None
) -> None:
    process, asked = await room.process(), mention()
    room.slack.on("reactions.add", _put_off(process, "lost"))
    await process.hear(asked)
    await process.idle()
    assert room.slack.calls[-1].method == "reactions.add"
    assert await process.row(asked) == (False, None, False, True)


async def test_a_reaction_is_not_taken_off_after_the_loss(room: Room) -> None:
    process, first = await room.process(), mention()
    running = await process.busy_with(first)
    second = mention("and this", user=BOB, thread=first["ts"])
    await process.hear(second)
    process.heartbeat.lost.set()
    room.agents.may_answer.set()
    await running
    await process.idle()
    assert room.slack.reactions(second) == {"hourglass_flowing_sand"}
    assert len(room.agents.asked) == 1


# --- A send that the SDK repeats by itself ---


class _Wait:
    """The wait of Slack's client before it repeats a call."""

    async def sleep(self, _: float) -> None: ...


during: Any = _Wait()


@pytest.fixture
def no_jitter(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """The SDK waits no time, and a test says what happens meanwhile."""
    # After a 429 the one waits, after a broken connection the other.
    monkeypatch.setattr(builtin_async_handlers, "asyncio", during)  # patch-ok: a wait of seconds
    monkeypatch.setattr(async_handler, "asyncio", during)  # patch-ok: a wait of seconds
    yield
    during.__dict__.clear()


def _put_off(process: Process, change: str, *, by: str = "Slack") -> Answer:
    """Slack asks the client to come back later, or the connection breaks before it answers.
    Meanwhile the messages are lost."""

    async def later(_: Call) -> CallbackResult:
        if change == "lost":

            async def waits(_: float) -> None:
                process.heartbeat.lost.set()

            during.sleep = waits
        if by == "a broken connection":
            raise aiohttp.ServerDisconnectedError
        body = {"ok": False, "error": "ratelimited"}
        return CallbackResult(status=429, payload=body, headers={"Retry-After": "0"}, reason="No")

    return later


@pytest.mark.parametrize("change", ["lost", "nothing"])
@pytest.mark.parametrize("sends", ["the 👀", "the ⌛", "the queue's notice", "the card", "the end"])
async def test_a_send_that_slack_put_off_is_repeated_only_while_the_messages_are_ours(
    room: Room, no_jitter: None, sends: str, change: str
) -> None:
    process, first = await room.process(), mention("go on", thread=mention()["ts"])
    running = None
    if sends in ("the ⌛", "the queue's notice"):
        first = mention()
        running = await process.busy_with(first)
    if sends == "the queue's notice":  # It is sent only behind a reply that takes a while.
        started = process.app._processing._started  # pyright: ignore[reportPrivateUsage]
        started.update({key: since - 3600 for key, since in started.items()})
    asked = mention("and this", user=BOB, thread=first["ts"]) if running else first
    method = {"the 👀": "reactions.add", "the ⌛": "reactions.add", "the end": "chat.update"}.get(
        sends, "chat.postMessage"
    )
    before = len(room.slack.of(method))

    room.slack.on(method, _put_off(process, change))
    if sends == "the end":
        room.slack.refuse("conversations.replies", "internal_error")
    await process.hear(asked)
    if running is None:
        await process.idle()
    calls = room.slack.of(method)[before:]
    alike = [call for call in calls if call.args == calls[0].args]
    assert len(alike) == (1 if change == "lost" else 2)
    if sends in ("the card", "the end"):
        assert await _card_waits(room) is (change == "lost")
    room.agents.may_answer.set()
    if running is not None:
        await running


# --- A continuation ---


CLAIMED = "SELECT status, attempts FROM task_continuations WHERE idempotency_key = :k"
STATE = "SELECT status, attempts, lease_owner IS NULL FROM task_continuations WHERE "


@pytest.mark.parametrize(
    "wait", ["none", "the claim", "the start", "the admission", "the card", "the send"]
)
async def test_a_continuation_goes_back_when_the_messages_are_lost(
    room: Room, no_jitter: None, wait: str
) -> None:
    """Its claim is refunded, so that the next process runs it."""
    process, thread = await room.process(), mention()["ts"]
    # A timer reads no history, which is the wait between the claim and the start.
    reason = "github_access_ready" if wait == "the start" else "timer"
    key = await room.work_waits(thread, reason=reason)
    work = process.runs_work(thread)
    if wait == "the admission":

        async def loses(_: Call) -> None:
            process.heartbeat.lost.set()

        room.slack.on("users.info", loses)
    elif wait == "the card":
        room.slack.on("chat.postMessage", _put_off(process, "lost"))
    elif wait == "the send":

        async def opened() -> None:
            process.heartbeat.lost.set()

        room.agents.on_open = opened
    async with hang_limit("the continuation"):
        if wait in ("the claim", "the start"):
            reached, go_on = room.slack.hold("conversations.replies")
            if wait == "the claim":
                go_on.set()
            running = asyncio.create_task(work)
            if wait == "the start":
                await reached.wait()
                assert tuple(await room.one(CLAIMED, k=key)) == ("claimed", 1)
            async with room.sessions() as other:
                await other.execute(
                    text("SELECT 1 FROM task_continuations WHERE idempotency_key = :k FOR UPDATE"),
                    {"k": key},
                )
                go_on.set()
                await _waits_for(room, "task_continuations")
                process.heartbeat.lost.set()
                await other.rollback()
            await running
        else:
            await work
    await process.idle()
    found = await room.one(STATE + "idempotency_key = :k", k=key)
    if wait == "none":
        assert found[0] == "delivered" and len(room.agents.asked) == 1
        return
    assert tuple(found) == ("pending", 0, True)
    assert room.agents.asked == []
    assert room.slack.notices() == [] and _changes(room) == []
    assert len(room.slack.posts()) == (1 if wait in ("the card", "the send") else 0)
    if wait not in ("the claim", "the start"):  # Those two go back to be taken at once.
        await room.sql("UPDATE task_continuations SET available_at = now()")
    following = await room.process()
    room.agents.on_open = None
    await following.runs_work(thread)
    assert len(room.agents.asked) == 1


@pytest.mark.parametrize("by", ["Slack", "a broken connection"])
@pytest.mark.parametrize("sends", ["the card", "the notice"])
async def test_a_continuation_goes_back_whatever_ended_its_first_send(
    room: Room, no_jitter: None, sends: str, by: str
) -> None:
    """Slack's client does not repeat the send after the loss, and the next process does."""
    process, thread = await room.process(), mention()["ts"]
    # Work that was queued for an agent that is archived by now ends in a notice.
    key = await (
        room.work_waits(thread)
        if sends == "the card"
        else room.work_waits(thread, reason="github_access_ready", agent="ag_gone")
    )
    room.slack.on("chat.postMessage", _put_off(process, "lost", by=by))
    await process.runs_work(thread)
    await process.idle()
    assert len(room.slack.of("chat.postMessage")) == 1
    assert tuple(await room.one(STATE + "idempotency_key = :k", k=key)) == ("pending", 0, True)
    await room.sql("UPDATE task_continuations SET available_at = now()")
    await (await room.process()).runs_work(thread)
    assert len(room.agents.asked) == (1 if sends == "the card" else 0)
    told = [post for post in room.slack.posts()[1:] if "is no longer the agent" in post]
    assert len(told) == (0 if sends == "the card" else 1)


async def _waits_for(room: Room, table: str) -> None:
    async def waiting() -> bool:
        found = await room.one(
            "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'"
            " AND query LIKE :table",
            table=f"%{table}%",
        )
        return bool(found[0])

    assert await eventually(waiting), "nobody waits for the lock"


# --- Buttons, and a second send ---


@pytest.mark.parametrize("change", ["lost", "nothing"])
@pytest.mark.parametrize("during", ["the look at the person", "the answer"])
async def test_a_button_press_changes_nothing_after_the_loss(
    room: Room, no_jitter: None, during: str, change: str
) -> None:
    process = await room.process()
    payload = {
        "type": "block_actions",
        "team": {"id": TEAM},
        "user": {"id": ALICE, "team_id": TEAM},
        "channel": {"id": CHANNEL},
        "container": {"channel_id": CHANNEL, "message_ts": "2.2"},
        "message": {"ts": "2.2", "thread_ts": "1.1"},
        "actions": [{"action_id": HAND_OVER_ACTION_ID, "value": "ag_daimon"}],
    }

    async def loses(_: Call) -> None:
        if change == "lost":
            process.heartbeat.lost.set()

    if during == "the answer":
        for method in ("chat.postEphemeral", "chat.update"):
            room.slack.on(method, _put_off(process, change))
    else:
        room.slack.on("users.info", loses)
    process.app._route_block_action(payload, HAND_OVER_ACTION_ID)  # pyright: ignore[reportPrivateUsage]
    await process.idle()
    tries = 1 if during == "the answer" else 0
    assert len(_changes(room)) == (tries if change == "lost" else tries + 1)


@pytest.mark.parametrize("change", ["lost", "nothing"])
async def test_a_card_is_not_sent_a_second_time_after_the_loss(
    room: Room, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    """Slack refuses the agent's own name, and the same card would go out as the bot's."""
    _NO_CUSTOMIZE_SCOPE.clear()
    process, asked = await room.process(), mention()

    async def named(*_: Any, **__: Any) -> AgentIdentity:
        return AgentIdentity("Ada", None, False)

    async def refuses(_: Call) -> dict[str, Any]:
        if change == "lost":
            process.heartbeat.lost.set()
        return {"ok": False, "error": "missing_scope", "needed": "chat:write.customize"}

    monkeypatch.setattr(app_module, "resolve_agent_identity", named)  # patch-ok: a named agent
    room.slack.on("chat.postMessage", refuses)
    await process.hear(asked)
    await process.idle()
    if change == "lost":
        assert len(room.slack.posts()) == 1
        assert await process.row(asked) == (True, "failed", False, True)
        await process.gone()
        await (await room.process()).round()
        assert room.slack.notices(thread=asked["ts"]) == [FAILED_NOTICE]
    else:
        assert await process.row(asked) == CARD
        assert len(room.agents.asked) == 1
    _NO_CUSTOMIZE_SCOPE.clear()


@pytest.mark.parametrize("change", ["lost", "nothing"])
async def test_a_notice_behind_an_answer_is_not_sent_a_second_time_after_the_loss(
    room: Room, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    """The answer is there; then the turn says that a change of the agent applies next time."""
    _NO_CUSTOMIZE_SCOPE.clear()
    process, real = await room.process(), app_module.bind_session

    async def named(*_: Any, **__: Any) -> AgentIdentity:
        return AgentIdentity("Ada", None, False)

    async def binds(*given: Any, **named: Any) -> Any:
        bound = await real(*given, **named)
        return replace(bound, continuity=replace(bound.continuity, pending=True))

    async def refuses(call: Call) -> dict[str, Any] | None:
        if not (call.args.get("attachments") and call.args.get("username")):
            return None
        if change == "lost":
            process.heartbeat.lost.set()
        return await _no_custom_names(call)

    monkeypatch.setattr(app_module, "resolve_agent_identity", named)  # patch-ok: a named agent
    monkeypatch.setattr(app_module, "bind_session", binds)  # patch-ok: a change that waits
    room.slack.on("chat.postMessage", refuses, always=True)
    await process.hear(mention())
    await process.idle()
    assert "the answer" in " ".join(room.slack.posts())
    assert len(room.slack.notices()) == (1 if change == "lost" else 2)
    _NO_CUSTOMIZE_SCOPE.clear()


async def test_the_second_send_is_asked_for_by_its_caller(room: Room) -> None:
    """Any other caller of `post_as_agent` sends it as before."""
    _NO_CUSTOMIZE_SCOPE.clear()
    process = await room.process()
    client = await resolve_web_client(process.app.runtime, team_id=TEAM)
    assert client is not None
    room.slack.on("chat.postMessage", _no_custom_names)
    await post_as_agent(client, AgentIdentity("Ada", None, False), channel=CHANNEL, text="hi")
    assert room.slack.posts() == ["hi", "hi"]
    _NO_CUSTOMIZE_SCOPE.clear()


async def _no_custom_names(_: Call) -> dict[str, Any]:
    return {"ok": False, "error": "missing_scope", "needed": "chat:write.customize"}
