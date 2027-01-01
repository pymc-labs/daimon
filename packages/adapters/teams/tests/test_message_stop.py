"""At a stop, after a loss, and when a process takes over what another one left."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Callable
from typing import Any
from unittest.mock import AsyncMock, PropertyMock, patch

import pytest
from daimon.adapters.teams import __main__ as entrypoint
from daimon.adapters.teams import app as app_module
from daimon.adapters.teams import http_service, runtime
from daimon.adapters.teams import message_lifecycle as lifecycle_module
from daimon.adapters.teams.admissions import HOLDING, TeamsAdmissions
from daimon.adapters.teams.app import TeamsApp
from daimon.adapters.teams.identity import DENIED, GraphSource, TeamsInbound
from daimon.adapters.teams.lifecycle import HandlerRevoked
from daimon.adapters.teams.message_lifecycle import BatchClosed, GripBatch, HandlerSender
from daimon.core.turn.message_endings import HeldKeys
from daimon.core.turn.notices import FAILED_NOTICE
from daimon.core.turn.protection import ProtectionState
from daimon.testing.db import db_committing_engine as db_committing_engine
from daimon.testing.db import db_committing_pool as db_committing_pool
from daimon.testing.hang_limit import hang_limit
from microsoft_teams.api import MessageActivityInput
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from .conftest import (
    AAD_OBJECT_ID,
    CHANNEL_ID,
    CONVERSATION_ID,
    OTHER_AAD_OBJECT_ID,
    SERVICE_URL,
    FakeSender,
)
from .message_rows import (
    TENANT,
    GatedSender,
    Row,
    Sessions,
    Turns,
    app,
    ask,
    change,
    end,
    idle,
    left_by,
    look,
    private,
    rounds,
    row,
    settle,
    texts,
    until,
)
from .message_rows import scripted as scripted
from .message_rows import sessions as sessions

CARD = Row("card", False, False)
TOLD = Row("failed", True, False)
WAITING = Row(None, False, True)
LOST = OperationalError("COMMIT", {}, Exception("connection lost"))


async def _running(teams: TeamsApp, turns: Turns) -> asyncio.Event:
    """A reply that runs until the event is set."""
    running, over = asyncio.Event(), asyncio.Event()

    async def first(_: str) -> None:
        if not running.is_set():
            running.set()
            await over.wait()

    turns.script = first
    teams.spawn(teams._admit(ask("zero", -9, user=OTHER_AAD_OBJECT_ID)), name="teams.turn")
    async with hang_limit("the first reply"):
        await running.wait()
    return over


async def _hang(*_: Any, **__: Any) -> Any:
    await asyncio.Event().wait()


# --- what waits at a stop ---


async def test_what_waits_in_a_chat_is_told_once_and_answered_by_the_next_process(
    sessions: Sessions, scripted: Turns
) -> None:
    sender = FakeSender()
    teams = app(sessions, sender)
    over = await _running(teams, scripted)
    one, two = ask("alpha", 1), ask("beta", 2)
    await teams._admit(one)
    await teams._admit(two)
    teams.begin_stop(time.monotonic())
    sent = len(sender.sent)
    over.set()
    await teams.drain(timeout=5)
    assert texts(sender)[sent:].count(HOLDING) == 1
    await teams.drain(timeout=0)
    assert texts(sender)[sent:].count(HOLDING) == 1, "a second drain adds nothing"
    assert [await row(sessions, item) for item in (one, two)] == [WAITING, WAITING]

    await end(teams)
    successor = app(sessions)
    await rounds(successor, 2)
    said = [words for given in scripted.given("alpha", "beta") for words in given]
    assert said == ["alpha", "beta"]


async def test_a_targeted_message_held_at_a_stop_is_never_told_openly(sessions: Sessions) -> None:
    sender = FakeSender(refuse_on=set(range(99)), refuse_status=400)
    teams, asked = app(sessions, sender), ask(is_targeted=True)
    teams.begin_stop(time.monotonic())
    await teams._hold_inbound(asked)
    assert sender.sent and all(private(activity) for activity in sender.activities)
    assert await row(sessions, asked) == WAITING


async def test_a_hold_notice_for_one_person_covers_only_that_persons_messages(
    sessions: Sessions,
) -> None:
    sender, teams = FakeSender(), app(sessions)
    teams._notices = sender
    teams.begin_stop(time.monotonic())
    other = {"user": OTHER_AAD_OBJECT_ID}
    for asked in (
        ask(is_targeted=True),
        ask("more", 1, is_targeted=True),
        ask("me too", 2, is_targeted=True, **other),
    ):
        await teams._hold_inbound(asked)
    assert [(said.recipient and said.recipient.id) for said in sender.activities] == [
        f"29:{AAD_OBJECT_ID}",
        f"29:{OTHER_AAD_OBJECT_ID}",
    ]
    third = "00000000-0000-0000-0000-0000000000c3"
    await teams._hold_inbound(ask("openly", 3, user=third))
    await teams._hold_inbound(ask("again", 4, user="00000000-0000-0000-0000-0000000000c4"))
    assert [private(said) for said in sender.activities] == [True, True, False]
    assert set(texts(sender)) == {HOLDING}


async def test_one_hung_hold_notice_does_not_cost_its_chat_the_notice(sessions: Sessions) -> None:
    """Three arrive in a chat during a stop. The first one's notice hangs: after its second
    the next one tells the chat, and the last adds nothing. Another chat is told at once."""
    hung: list[str] = []

    async def gate(conversation: str, _: MessageActivityInput) -> None:
        if not hung:
            hung.append(conversation)
            await asyncio.Event().wait()

    sender = GatedSender(gate=gate)
    teams = app(sessions, sender)
    teams.begin_stop(time.monotonic())
    chat = [ask(f"w{n}", n) for n in range(3)]
    other = ask("other", thread=f"{CHANNEL_ID};messageid=77")
    with patch.object(app_module, "_HOLD_NOTICE_S", 0.1):
        first = asyncio.ensure_future(teams._hold_inbound(chat[0]))
        await until(lambda: bool(hung), "the first notice")
        await teams._hold_inbound(other)
        assert texts(sender) == [HOLDING], "the other chat waits for nobody"
        await asyncio.gather(first, *(teams._hold_inbound(item) for item in chat[1:]))
    assert texts(sender) == [HOLDING, HOLDING]
    assert [conversation for conversation, _ in _sent(sender)] == [
        other.conversation_id,
        chat[0].conversation_id,
    ]
    assert [await row(sessions, item) for item in (*chat, other)] == [WAITING] * 4


async def test_a_hold_notice_that_went_out_is_not_repeated(sessions: Sessions) -> None:
    sender = FakeSender()
    teams = app(sessions, sender)
    teams.begin_stop(time.monotonic())
    await asyncio.gather(*(teams._hold_inbound(ask(f"w{n}", n)) for n in range(3)))
    assert texts(sender) == [HOLDING]


async def test_a_hold_that_hangs_at_the_end_costs_only_its_limit(
    sessions: Sessions, scripted: Turns
) -> None:
    """The chat is not told, and its message still waits for the next process."""
    sender = FakeSender()
    teams, asked = app(sessions, sender), ask("alpha", 1)
    over = await _running(teams, scripted)
    await teams._admit(asked)
    with (
        patch.object(TeamsAdmissions, "hold", _hang),
        patch.object(app_module, "QUEUE_CLOSE_S", 0.1),
    ):
        teams.begin_stop(time.monotonic())
        over.set()
        async with hang_limit("the stop"):
            await teams.drain(timeout=0.3)
    assert HOLDING not in texts(sender)
    assert await row(sessions, asked) == WAITING
    async with sessions() as session:
        told = text("SELECT notice_sent FROM teams_message_admissions WHERE message_id = :id")
        assert await session.scalar(told, {"id": asked.activity_id}) is False
    assert dict(teams._messages.held._tokens) == {}


def _sent(sender: FakeSender) -> list[tuple[str, Any]]:
    return [(entry[0], entry[1]) for entry in sender.sent]


async def test_hold_keeps_the_typed_name(sessions: Sessions, scripted: Turns) -> None:
    sender = FakeSender()
    teams, asked = app(sessions, sender), ask("@daimon hi", by_name=True, unprompted=True)
    teams.begin_stop(time.monotonic())
    with patch.object(TeamsApp, "_typed_names_on", AsyncMock(return_value=True)):
        await teams._hold_inbound(asked)
    assert texts(sender) == [HOLDING] and await row(sessions, asked) == WAITING
    await end(teams)
    silent = FakeSender()
    with patch.object(TeamsApp, "_typed_names_on", AsyncMock(return_value=False)):
        await rounds(app(sessions, silent), 2)
    assert silent.sent == [] and scripted.seen == []
    assert await row(sessions, asked) == Row("refused", True, False)


# --- the steps of a stop ---


@pytest.mark.parametrize("writes", [True, False])
async def test_shutdown_order(sessions: Sessions, writes: bool) -> None:
    teams, steps = app(sessions, writes=writes), list[str]()

    def note(owner: Any, name: str, label: str) -> Any:
        real = getattr(owner, name)

        def called(*args: Any, **given: Any) -> Any:
            steps.append(label)
            return real(*args, **given)

        return patch.object(owner, name, called)

    running = teams.runtime.turn_deps.running_turns
    with contextlib.ExitStack() as patches:
        patches.enter_context(note(running, "begin_shutdown", "ending"))
        patches.enter_context(note(teams._pass, "close", "pass.close"))
        patches.enter_context(note(teams._messages, "shut", "shut"))
        patches.enter_context(note(teams._reactions, "close", "reactions.close"))
        patches.enter_context(note(teams._messages, "revoke_handlers", "revoke"))
        patches.enter_context(note(teams._pass, "freeze", "freeze"))
        if teams._queue is not None:
            patches.enter_context(note(teams._queue, "stop", "stop"))
            patches.enter_context(note(teams._queue, "close", "queue.close"))
            patches.enter_context(note(teams, "_cancel_all", "cut-off"))
        teams.begin_stop(time.monotonic())
        signalled = ["ending", "freeze", *(["stop"] if writes else [])]
        assert steps == signalled, "the signal's own step"
        await teams.drain(timeout=1)
    expected = ["ending", "pass.close", "shut", "reactions.close"]
    if writes:
        expected[1:1] = ["cut-off", "revoke", "queue.close"]
    expected = [*signalled, *(step for step in expected if step not in signalled)]
    assert list(dict.fromkeys(steps)) == expected, "closing repeats the first two"


async def test_an_exit_that_skipped_the_drain_ends_the_work_once(
    sessions: Sessions, scripted: Turns
) -> None:
    """The clients close next. After a drain there is nothing left to wait for."""
    teams, asked = app(sessions), ask("alpha")
    await _running(teams, scripted)
    await teams._admit(asked)
    async with hang_limit("the end"):
        await teams.end_without_drain()
    assert not [task for task in teams._tasks if not task.done()]
    assert not teams._messages.may_send()
    assert await row(sessions, asked) == WAITING, "left for the next process"
    with patch.object(TeamsApp, "_drain_writer", AsyncMock()) as again:
        await teams.end_without_drain()
    again.assert_not_awaited()


async def test_the_clock_of_a_stop_starts_at_the_signal(
    sessions: Sessions, scripted: Turns
) -> None:
    """Requests were open for 4 of the 60 seconds: the turn gets the other 56."""
    teams = app(sessions)
    await _running(teams, scripted)
    waited: list[float | None] = []
    real = asyncio.wait

    async def wait(tasks: Any, *, timeout: float | None = None, **given: Any) -> Any:
        if timeout is not None and timeout > 10:
            waited.append(timeout)
            raise TimeoutError
        return await real(tasks, timeout=timeout, **given)

    teams.begin_stop(time.monotonic() - 4)
    with patch.object(app_module.asyncio, "wait", wait), pytest.raises(TimeoutError):
        await teams.drain(timeout=60)
    assert waited[0] == pytest.approx(56, abs=1)


async def test_a_turn_that_ignores_its_cancel_holds_up_nothing(
    sessions: Sessions, scripted: Turns
) -> None:
    teams, woken, asked = app(sessions), asyncio.Event(), ask()
    started, results = asyncio.Event(), list[BaseException]()

    async def stubborn() -> None:
        started.set()
        while not woken.is_set():
            with contextlib.suppress(asyncio.CancelledError):
                await woken.wait()
        for late in (
            lambda: HandlerSender(FakeSender(), lambda: teams._messages.handlers_kept).send(
                "c", MessageActivityInput(text="late"), service_url=None
            ),
            lambda: teams._end_row(asked, "failed", None),
        ):
            try:
                await late()
            except HandlerRevoked as error:
                results.append(error)

    await left_by(sessions, asked)
    task = teams.spawn(stubborn(), name="teams.turn")
    await started.wait()
    with (
        patch.object(app_module, "CANCEL_JOIN_S", 0.05),
        patch.object(app_module, "log") as log,
    ):
        await teams.drain(timeout=0)
    assert ("teams.drain.stuck",) in [call.args for call in log.warning.call_args_list]
    woken.set()
    await asyncio.wait({task})
    assert len(results) >= 1
    assert await row(sessions, asked) == WAITING


async def test_a_writers_stop_allots_84_seconds_of_waits() -> None:
    """Inside the 90 s of its container; what has no limit of ours comes on top."""
    limits = (
        60,  # from the signal, requests included
        app_module.CANCEL_JOIN_S,
        app_module.QUEUE_CLOSE_S + 1,  # what the close itself waits for its cut work
        app_module.PASS_CLOSE_S,
        app_module.REACTIONS_CLOSE_S,
        http_service.SDK_STOP_S,
        runtime.CLEANUP_STEPS_S + runtime.CLIENTS_CLOSE_S,
        5,  # the owner key
    )
    assert sum(limits) == 84
    assert entrypoint.HTTP_GRACE_S == 5 < limits[0]


async def test_notices_go_out_after_the_handlers_were_given_up(sessions: Sessions) -> None:
    """The next process would tell people too, but a cut turn's own sends stop at once."""
    sender = FakeSender()
    teams, asked = app(sessions, sender), ask("for me", is_targeted=True)
    grip = await teams._claim_row(asked)
    assert grip is not None
    teams._messages.revoke_handlers()
    assert await teams._send_notice(asked, FAILED_NOTICE, live=lambda: True)
    with pytest.raises(HandlerRevoked):
        await teams._sender.send("c", MessageActivityInput(text="late"), service_url=None)
    assert len(sender.sent) == 1 and private(sender.activities[0])

    teams._messages.shut()
    with pytest.raises(HandlerRevoked):
        async with teams._messages.transaction():
            raise AssertionError("no transaction starts after the end")


# --- a send is only made while it may be ---


@pytest.mark.parametrize("refused", [False, True])
@pytest.mark.parametrize("change_to", ["protected", "unreadable", "withdrawn", "cut", "lost"])
async def test_permission_at_the_send(sessions: Sessions, change_to: str, refused: bool) -> None:
    """It changes after the pass asked, and again between a refused send to one person and
    the public one. Nothing goes out after it, and the message is still owed."""
    asked = ask()
    await left_by(sessions, asked)
    await change(sessions, "created_at = now() - interval '11 minutes'", asked)
    installs: dict[str, str] = {"standing": "served"}
    now_closed: list[bool] = []
    cut = PropertyMock(return_value=False)

    def close() -> None:
        now_closed.append(True)
        if change_to == "withdrawn":
            installs["standing"] = "withdrawn"
        elif change_to == "cut":
            teams._messages.revoke_handlers()
            cut.return_value = True
        elif change_to == "lost":
            teams.runtime.heartbeat.lost.set()

    async def gate(_: str, __: MessageActivityInput) -> None:
        if refused:
            close()

    sender = GatedSender(gate=gate, refuse_on={0} if refused else set(), refuse_status=400)
    teams = app(sessions, sender)
    policy = app_module.protection_state

    async def post_state(*args: Any, **given: Any) -> Any:
        if now_closed and change_to in ("protected", "unreadable"):
            return (
                ProtectionState.PROTECTED if change_to == "protected" else ProtectionState.UNKNOWN
            )
        return await policy(*args, **given)

    async def standing(_: TeamsApp) -> str:
        return installs["standing"]

    may_post = teams._messages.may_post

    async def asks(found: Any) -> Any:
        answer = await may_post(found)
        if not refused:
            close()
        return answer

    with (
        patch.object(app_module, "protection_state", post_state),
        patch.object(TeamsApp, "_standing", standing),
        patch.object(teams._messages, "may_post", asks),
        patch.object(type(teams._pass), "cut_off", cut),
    ):
        if refused:
            await teams._told(asked, "For you.", sender_only=True)
        else:
            await look(teams)
    assert now_closed
    assert len(sender.sent) == (1 if refused else 0)
    assert await row(sessions, asked) in (WAITING, Row("failed", False, True))


@pytest.mark.parametrize("by", ["its limit", "a cancel"])
async def test_a_call_given_up_sends_nothing_when_it_wakes(sessions: Sessions, by: str) -> None:
    """The reads before a send outlast its limit, or whoever waited for them is cancelled long
    before it: the send that follows them is not made."""
    sender, woken, left = FakeSender(), asyncio.Event(), list[asyncio.Task[Any]]()
    teams = app(sessions, sender)

    started = asyncio.Event()

    async def work(wanted: Callable[[], bool]) -> bool:
        left.append(asyncio.current_task())  # type: ignore[arg-type]
        started.set()
        while not woken.is_set():
            with contextlib.suppress(asyncio.CancelledError):
                await woken.wait()
        return wanted()

    if by == "its limit":
        with pytest.raises(TimeoutError):
            await teams._messages.attempt(0.02, work)
    else:
        call = asyncio.ensure_future(teams._messages.attempt(60, work))
        await started.wait()
        call.cancel()
        await asyncio.wait({call})
        assert call.cancelled()
    woken.set()
    [task] = left
    await asyncio.wait({task})
    assert task.result() is False


async def test_a_loss_is_for_good(sessions: Sessions) -> None:
    """Another process may have told people since, so a heartbeat that is heard again changes
    nothing."""
    teams = app(sessions)
    messages, heartbeat = teams._messages, teams.runtime.heartbeat
    assert messages.may_act() and messages.may_send()
    with patch.object(type(heartbeat), "fresh", lambda *_, **__: False):
        assert not messages.may_act() and not messages.may_send()
    assert not messages.may_act() and not messages.may_send()
    assert messages.may_be_judged_dead(0.0)


async def test_an_old_owner_whose_heartbeat_returns_says_nothing(sessions: Sessions) -> None:
    """Its notice waits for an answer from the database. Meanwhile the next process counts it
    as dead, tells the person and records it; then its heartbeat is heard again."""
    asked, first, second = ask(), FakeSender(), FakeSender()
    one, two = app(sessions, first), app(sessions, second)
    grip = await one._claim_row(asked)
    assert grip is not None
    waiting, go = asyncio.Event(), asyncio.Event()
    policy = app_module.protection_state

    async def slow(*args: Any, **given: Any) -> ProtectionState:
        waiting.set()
        await go.wait()
        return await policy(*args, **given)

    with patch.object(app_module, "protection_state", slow):
        telling = asyncio.ensure_future(one._end_row(asked, "failed", FAILED_NOTICE))
        await until(waiting.is_set, "the first owner's notice")
    with patch.object(type(one.runtime.heartbeat), "fresh", lambda *_, **__: False):
        assert one._messages.lost()
    await end(one)
    await rounds(two)
    assert texts(second) == [FAILED_NOTICE]

    go.set()
    await telling
    assert first.sent == []
    assert await row(sessions, asked) == TOLD


async def test_a_stop_forbids_work_but_not_notices(sessions: Sessions) -> None:
    teams = app(sessions)
    teams.taking_over_ended = True
    assert not teams._messages.may_act()
    assert teams._messages.may_send() and teams._messages.handlers_live()


@pytest.mark.parametrize("how", ["cancelled", "its-own", "limit"])
async def test_within_and_cancel(sessions: Sessions, how: str) -> None:
    teams, mine, woken = app(sessions), TimeoutError("mine"), asyncio.Event()

    async def work() -> None:
        if how == "its-own":
            raise mine
        while not woken.is_set():
            try:
                await woken.wait()
            except asyncio.CancelledError:
                if how == "limit":
                    raise

    call = asyncio.ensure_future(teams._messages.bounded(0.02 if how == "limit" else 5, work()))
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    if how == "cancelled":
        call.cancel()
    async with hang_limit("the caller"):
        await asyncio.wait({call})
    woken.set()
    if how == "cancelled":
        assert call.cancelled()
    else:
        error = call.exception()
        assert isinstance(error, TimeoutError) and (error is mine) == (how == "its-own")
    await teams._messages.calls_ended()


# --- taking over ---


def test_a_batch_lets_go_of_what_nobody_moved() -> None:
    held = HeldKeys()
    batch = GripBatch(held)
    one, two = (batch.take((TENANT, "c", name), {}) for name in "ab")
    batch.move(one)
    batch.close()
    assert one.is_open and not two.is_open
    assert held.held((TENANT, "c", "a")) and not held.held((TENANT, "c", "b"))
    with pytest.raises(BatchClosed):
        batch.take((TENANT, "c", "d"), {})


@pytest.mark.parametrize("fault", ["none", "commit", "stale-notice", "spawn", "cancel"])
async def test_reclaim_owns_its_batch(sessions: Sessions, scripted: Turns, fault: str) -> None:
    left = [ask(f"w{n}", n, thread=f"{CHANNEL_ID};messageid={n}") for n in range(3)]
    personal = ask("dm", kind="dm", thread="a:one")
    old = ask("old", kind="dm", thread="a:two")
    await left_by(sessions, *left, personal, old, mode="reader")
    await change(sessions, """message = '{"kind": "nothing"}'""", personal)
    await change(sessions, "created_at = now() - interval '11 minutes'", old)
    teams, reclaim, spawn = app(sessions), TeamsAdmissions.reclaim, TeamsApp.spawn
    replays: list[str] = []

    async def reclaims(self: TeamsAdmissions, **given: Any) -> Any:
        found = await reclaim(self, **given)
        if fault == "commit":
            raise LOST
        if fault == "cancel":
            await _hang()
        return found

    def spawns(self: TeamsApp, coro: Any, *, name: str) -> Any:
        if fault == "spawn" and name == "teams.replay":
            replays.append(name)
            if len(replays) == 2:
                coro.close()
                raise RuntimeError("no task")
        return spawn(self, coro, name=name)

    stale = AsyncMock(side_effect=RuntimeError("no notice"))
    with (
        patch.object(TeamsAdmissions, "reclaim", reclaims),
        patch.object(TeamsApp, "spawn", spawns),
        patch.object(TeamsApp, "_tell_stale", stale)
        if fault == "stale-notice"
        else contextlib.nullcontext(),
    ):
        task = asyncio.ensure_future(teams._reclaim())
        if fault == "cancel":
            await until(lambda: len(teams._messages.held._tokens) >= 3, "the reclaim's commit")
            task.cancel()
        await asyncio.wait({task})
        assert (task.exception() is not None) if fault == "spawn" else True
        await _settled(teams)
    assert dict(teams._messages.held._tokens) == {}

    await rounds(teams, 2)
    assert sorted(words for given in scripted.given("w0", "w1", "w2") for words in given) == [
        "w0",
        "w1",
        "w2",
    ]
    idle(teams)


async def _settled(teams: TeamsApp) -> None:
    with contextlib.suppress(RuntimeError):
        await settle(teams)


async def test_a_round_right_after_the_reclaim_starts_no_second_replay(
    sessions: Sessions, scripted: Turns
) -> None:
    asked = ask("alpha")
    await left_by(sessions, asked, mode="reader")
    teams, reclaim = app(sessions), TeamsAdmissions.reclaim

    async def reclaims(self: TeamsAdmissions, **given: Any) -> Any:
        found = await reclaim(self, **given)
        await teams._run_pass()
        return found

    with patch.object(TeamsAdmissions, "reclaim", reclaims):
        await teams._reclaim()
        await settle(teams)
    assert scripted.given("alpha") == [["alpha"]]
    idle(teams)


async def test_words_nobody_can_read(sessions: Sessions, scripted: Turns) -> None:
    channel, old = ask("alpha"), ask("old", thread=f"{CHANNEL_ID};messageid=9")
    personal = ask("dm", kind="dm", thread="a:one")
    await left_by(sessions, channel, personal, old, mode="reader")
    unread = """message = '{"kind": "nothing", "is_targeted": false}'"""
    for inbound in (channel, personal, old):
        await change(sessions, unread, inbound)
    await change(sessions, "created_at = now() - interval '11 minutes'", old)
    sender = FakeSender()
    teams = app(sessions, sender)
    await teams._reclaim()
    await rounds(teams, 2)
    assert FAILED_NOTICE in texts(sender) and scripted.seen == []
    assert await row(sessions, channel) == TOLD
    idle(teams)


# --- replays of one chat ---


async def test_replays_of_a_chat_keep_their_order(sessions: Sessions, scripted: Turns) -> None:
    """Behind the sweep at the start, and when the one in the middle is cancelled."""
    chat = [ask(f"w{n}", n) for n in range(3)]
    await left_by(sessions, *chat)
    teams, swept = app(sessions), asyncio.Event()
    teams._recovery = asyncio.ensure_future(swept.wait())  # type: ignore[assignment]
    await look(teams)
    assert set(teams._replay_queued) == {(i.conversation_id, i.activity_id) for i in chat}
    middle = teams._replay_queued[(chat[1].conversation_id, chat[1].activity_id)]
    assert middle.before is not None and middle.after is not None
    swept.set()
    await settle(teams)
    said = [words for given in scripted.given("w0", "w1", "w2") for words in given]
    assert said == ["w0", "w1", "w2"]
    idle(teams)


@pytest.mark.parametrize("which", ["first", "middle", "last"])
async def test_a_cancelled_replay_costs_the_others_nothing(
    sessions: Sessions, scripted: Turns, which: str
) -> None:
    """Cancelled before its task ran at all; the next round answers it."""
    chat = [ask(f"w{n}", n) for n in range(3)]
    cancelled = chat[("first", "middle", "last").index(which)]
    await left_by(sessions, *chat)
    teams, spawn, count = app(sessions), TeamsApp.spawn, list[int]()

    def spawns(self: TeamsApp, coro: Any, *, name: str) -> Any:
        task = spawn(self, coro, name=name)
        if name == "teams.replay":
            count.append(1)
            if len(count) - 1 == chat.index(cancelled):
                task.cancel()
        return task

    with patch.object(TeamsApp, "spawn", spawns):
        await rounds(teams)
    others = [words for given in scripted.given("w0", "w1", "w2") for words in given]
    assert others == [f"w{n}" for n in range(3) if chat[n] is not cancelled]
    await rounds(teams)
    assert await row(sessions, cancelled) == CARD
    idle(teams)


async def test_a_replay_that_waited_too_long_gives_its_message_back(
    sessions: Sessions, scripted: Turns
) -> None:
    asked = ask("alpha")
    await left_by(sessions, asked)
    teams = app(sessions)
    teams._recovery = asyncio.ensure_future(_hang())
    with patch.object(app_module, "_REPLAY_WAIT_S", 0.02):
        await rounds(teams)
    assert scripted.seen == [] and not teams._recovery.done()
    idle(teams)
    teams._recovery.cancel()
    teams._recovery = None
    await rounds(teams)
    assert scripted.given("alpha") == [["alpha"]]


@pytest.mark.parametrize("why", ["draining", "withdrawn", "unreadable"])
async def test_a_replay_asks_again_when_it_wakes(
    sessions: Sessions, scripted: Turns, why: str
) -> None:
    asked, sender, swept = ask("alpha"), FakeSender(), asyncio.Event()
    await left_by(sessions, asked)
    teams = app(sessions, sender)
    teams._recovery = recovery = asyncio.ensure_future(swept.wait())  # type: ignore[assignment]
    await look(teams)
    standing = AsyncMock(
        return_value="withdrawn", side_effect=LOST if why == "unreadable" else None
    )
    if why == "draining":
        teams.begin_stop(time.monotonic())
        standing.return_value = "served"
    with patch.object(TeamsApp, "_standing", standing):
        swept.set()
        await settle(teams)
    assert sender.sent == [] and scripted.seen == [] and not recovery.cancelled()
    assert await row(sessions, asked) == WAITING
    idle(teams)


@pytest.mark.parametrize("writes", [True, False])
async def test_a_catch_up_cut_by_a_stop(sessions: Sessions, scripted: Turns, writes: bool) -> None:
    """Two of three messages are claimed when the stop cancels it."""
    asked = [ask(f"w{n}", n, thread=f"{CHANNEL_ID};messageid={n}") for n in range(3)]
    teams, claim, claims = app(sessions, writes=writes), TeamsAdmissions.claim, list[int]()
    third, started, spawn = asyncio.Event(), list[str](), teams.spawn

    def spawned(coro: Any, *, name: str) -> Any:
        started.append(name)
        return spawn(coro, name=name)

    async def claimed(self: TeamsAdmissions, inbound: TeamsInbound, **given: Any) -> Any:
        claims.append(1)
        if len(claims) == 3:
            third.set()
            await _hang()
        return await claim(self, inbound, **given)

    source = GraphSource(
        kind="channel", channel_id=CHANNEL_ID, bot_name="daimon", service_url=SERVICE_URL
    )
    by_id = {item.activity_id: item for item in asked}
    teams._parse_graph = lambda found, *_, **__: by_id[found]  # type: ignore[method-assign, assignment]
    with (
        patch.object(teams, "spawn", spawned),
        patch.object(app_module, "CANCEL_JOIN_S", 0.5),
        patch.object(TeamsAdmissions, "claim", claimed),
    ):
        teams.spawn(
            teams.catch_up_graph_messages(source, list(by_id)),  # type: ignore[arg-type]
            name="teams.catch-up",
        )
        await third.wait()
        assert len(teams.entries) == (1 if writes else 0), "a writer's stop waits for it"
        await teams.drain(timeout=0)
    await settle(teams)
    if writes:
        assert scripted.seen == [] and "teams.replay" not in started
        assert [await row(sessions, item) for item in asked] == [WAITING, WAITING, None]
        await end(teams)
        await rounds(app(sessions), 2)
        assert sorted(w for given in scripted.given("w0", "w1") for w in given) == ["w0", "w1"]


async def test_the_pass_goes_on_past_a_page_of_messages_that_are_held(
    sessions: Sessions, scripted: Turns
) -> None:
    """A backlog larger than one read: every message is reached in one round."""
    asked = [ask(f"w{n}", n, thread=f"{CHANNEL_ID};messageid={n}") for n in range(5)]
    await left_by(sessions, *asked)
    teams = app(sessions)
    teams._pass._page_rows = 2
    held = [
        lifecycle_module.new_grip(teams._messages.held, teams._admissions.key_of(item), {})
        for item in asked[:2]
    ]
    await look(teams)
    await until(lambda: not teams._tasks, "the replays")
    assert sorted(w for given in scripted.given(*(f"w{n}" for n in range(5))) for w in given) == [
        "w2",
        "w3",
        "w4",
    ]
    for grip in held:
        grip.let_go()
    await rounds(teams)
    assert len(scripted.seen) == 5
    idle(teams)


async def test_the_close_of_the_pass_is_bounded_and_says_what_it_left(sessions: Sessions) -> None:
    asked = ask()
    await left_by(sessions, asked)
    await change(sessions, "created_at = now() - interval '11 minutes'", asked)
    teams = app(sessions)
    entered = asyncio.Event()

    async def hangs(*_: Any, **__: Any) -> Any:
        entered.set()
        await asyncio.Event().wait()

    with (
        patch.object(app_module, "PASS_CLOSE_S", 0.2),
        patch.object(teams._messages, "may_post", hangs),
    ):
        running = asyncio.ensure_future(look(teams))
        await until(entered.is_set, "the pass to ask")
        begun = time.monotonic()
        await teams._close_pass()
        took = time.monotonic() - begun
        running.cancel()
        await asyncio.wait({running})
    assert took < 2
    with pytest.raises(HandlerRevoked):
        async with teams._messages.transaction():
            raise AssertionError


async def test_a_slow_pass_does_not_hold_up_a_readers_reclaim(
    sessions: Sessions, scripted: Turns
) -> None:
    channel, personal = ask("alpha"), ask("beta", kind="dm", thread=CONVERSATION_ID)
    await left_by(sessions, channel, personal)
    teams, entered = app(sessions, writes=False), asyncio.Event()
    go = asyncio.Event()

    async def slow(*_: Any, **__: Any) -> str:
        entered.set()
        await go.wait()
        return "unknown"

    with patch.object(teams._messages, "may_post", slow):
        running = asyncio.ensure_future(look(teams))
        await until(entered.is_set, "the pass to ask")
        await teams._reclaim()

        await until(lambda: bool(scripted.seen), "the personal message's turn")
        assert not running.done()
        go.set()
        await running
        await settle(teams)
    assert scripted.given("alpha", "beta") == [["beta"]]


async def test_a_denied_organisation_is_told_nothing_by_the_pass(sessions: Sessions) -> None:
    asked, sender = ask(), FakeSender()
    await left_by(sessions, asked)
    teams = app(sessions, sender)
    for standing in ("unreadable", "withdrawn"):
        with patch.object(TeamsApp, "_standing", AsyncMock(return_value=standing)):
            await rounds(teams)
    assert sender.sent == [] and DENIED not in texts(sender)
    assert await row(sessions, asked) == WAITING
