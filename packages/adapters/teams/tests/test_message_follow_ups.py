"""Follow-ups of a busy chat: offered to the running reply, or the next turn, once."""

from __future__ import annotations

import asyncio
import dataclasses
from collections.abc import Callable
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from daimon.adapters.teams import app as app_module
from daimon.adapters.teams.admissions import HOLDING
from daimon.adapters.teams.app import TeamsApp
from daimon.adapters.teams.attachments import InboundFile
from daimon.adapters.teams.identity import TeamsInbound
from daimon.core.media.files import WorkspaceFile
from daimon.core.turn import message_queue, steering
from daimon.core.turn.thread_queue import QUEUE_NOTICE
from daimon.testing.db import db_committing_engine as db_committing_engine
from daimon.testing.db import db_committing_pool as db_committing_pool
from daimon.testing.hang_limit import hang_limit
from mux.errors import UnsupportedCapability
from sqlalchemy.exc import OperationalError

from .conftest import OTHER_AAD_OBJECT_ID, FakeSender
from .message_rows import (
    TENANT,
    Row,
    Sessions,
    Turns,
    app,
    ask,
    end,
    gone,
    idle,
    rounds,
    row,
    settle,
    texts,
    until,
)
from .message_rows import scripted as scripted
from .message_rows import sessions as sessions

CARD = Row("card", False, False)
TAKEN = Row("taken", False, False)
WAITING = Row(None, False, True)
LOST = OperationalError("UPDATE", {}, Exception("connection lost"))


class Chat:
    """A reply of `asked` is running and can take messages, until `over` is set."""

    def __init__(self, turns: Turns, *, reports: bool = True) -> None:
        self.asked = ask("zero", -9)
        self.posted: list[str] = []
        self.files: list[str] = []
        self.profile = "anthropic"  # files are read for a known backend only
        self.answer: Callable[[str], str] = lambda _: "processed"
        self.running, self.over = asyncio.Event(), asyncio.Event()
        self.reply: steering.Reply | None = None
        self._reports = reports
        turns.script = self._turn

    async def _turn(self, _: str) -> None:
        if self.running.is_set():
            return
        reply = self.reply = steering.current.get()  # bound to its session by now
        assert reply is not None and reply.session is not None

        async def steer(text: str, key: str, media: Any) -> str:
            self.posted.append(text)
            self.files += [block["filename"] for block in media]
            return self.answer(key)

        reply.profile = self.profile
        reply.open(
            reply.session,
            steer,
            AsyncMock(),
            reports_inputs=self._reports,
            turn_over=self.over.is_set,
        )
        self.running.set()
        await self.over.wait()
        await steering.settle(reply)

    async def start(self, teams: TeamsApp) -> None:
        teams.spawn(teams._admit(self.asked), name="teams.turn")
        async with hang_limit("the running reply"):
            await self.running.wait()


@pytest.fixture(autouse=True)
def same_agent() -> Any:
    """The agent that answers now is the one whose reply runs, unless a test says otherwise."""
    with patch.object(app_module, "current_answer_name", AsyncMock(return_value="daimon")) as name:
        yield name


@pytest.fixture
def marks() -> Any:
    """Which reactions the app asked for, by message."""
    seen: list[tuple[str, str]] = []
    reactions = app_module.TeamsReactions

    def queued(_: Any, inbound: TeamsInbound, **__: Any) -> None:
        seen.append(("queued", inbound.activity_id))

    def waiting(_: Any, inbound: TeamsInbound, *, on: bool, **__: Any) -> None:
        seen.append(("eyes" if on else "no-eyes", inbound.activity_id))

    with (
        patch.object(reactions, "mark_queued", queued),
        patch.object(reactions, "mark_waiting", waiting),
    ):
        yield seen


async def test_a_follow_up_the_running_reply_took_ends_there(
    sessions: Sessions, scripted: Turns, marks: list[tuple[str, str]]
) -> None:
    teams, chat, more = app(sessions), Chat(scripted), ask("extra-words", 1)
    await chat.start(teams)
    await teams._admit(more)
    chat.over.set()
    await settle(teams)
    assert chat.posted == ["extra-words"] and len(scripted.seen) == 1
    assert await row(sessions, more) == TAKEN
    of_more = [mark for mark, message in marks if message == more.activity_id]
    assert of_more[:2] == ["queued", "eyes"] and of_more[-1] == "no-eyes"
    idle(teams)


async def test_a_taken_follow_up_whose_record_fails_once_is_never_answered_again(
    sessions: Sessions, scripted: Turns
) -> None:
    """Delivered, the write that closes it fails, the database comes back: one answer."""
    teams, chat, more = app(sessions), Chat(scripted), ask("extra-words", 1)
    record, tries = message_queue.record_taken, list[int]()

    async def fails_once(*args: Any, **given: Any) -> Any:
        tries.append(1)
        if len(tries) == 1:
            raise LOST
        return await record(*args, **given)

    with patch.object(message_queue, "record_taken", fails_once):
        await chat.start(teams)
        await teams._admit(more)
        chat.over.set()
        await settle(teams)
        await rounds(teams, 2)
    assert len(tries) >= 2 and teams._unfenced == []
    assert chat.posted == ["extra-words"] and len(scripted.seen) == 1
    assert await row(sessions, more) == TAKEN
    idle(teams)


async def test_a_refused_offer_is_the_next_turn(sessions: Sessions, scripted: Turns) -> None:
    teams, chat, more = app(sessions), Chat(scripted), ask("extra-words", 1)

    def refuse(_: str) -> str:
        raise UnsupportedCapability(("steering",), "test")

    chat.answer = refuse
    await chat.start(teams)
    await teams._admit(more)
    chat.over.set()
    await settle(teams)
    assert scripted.given("extra-words") == [[], ["extra-words"]]
    assert await row(sessions, more) == CARD
    idle(teams)


async def test_files_that_never_load_do_not_hold_up_a_follow_up(
    sessions: Sessions, scripted: Turns
) -> None:
    """The offer is given up while the reply still runs, and the next turn has the message."""
    teams, chat = app(sessions), Chat(scripted)
    file = InboundFile("shared_file", name="a.txt", url="https://f.test/a")
    more = ask("extra-words", 1, files=(file,))
    tries: list[int] = []

    async def attachments(*_: Any, **__: Any) -> Any:
        tries.append(1)
        if len(tries) == 1:
            await asyncio.Event().wait()
        return _no_files()

    await chat.start(teams)
    with (
        patch.object(app_module, "OFFER_LOAD_S", 0.2),
        patch.object(TeamsApp, "_attachments", attachments),
    ):
        async with hang_limit("the offer"):
            await teams._admit(more)
        assert tries == [1] and not chat.over.is_set()
        chat.over.set()
        await settle(teams)
    assert chat.posted == [] and scripted.given("extra-words") == [[], ["extra-words"]]
    assert await row(sessions, more) == CARD
    idle(teams)


@pytest.mark.parametrize("second", ["hangs", "times out", "reads"])
async def test_files_that_are_not_read_in_time_do_not_hold_up_a_follow_up(
    sessions: Sessions, scripted: Turns, second: str
) -> None:
    """Finding the files and reading them share one limit. Past it nothing is offered, and the
    next turn has the message. A file that fails within it goes along as its link."""
    teams, chat, read = app(sessions), Chat(scripted), list[str]()
    file = InboundFile("shared_file", name="a.txt", url="https://f.test/a")
    more = ask("extra-words", 1, files=(file,))
    chat.profile = "selfhosted.loop"

    def shared(name: str) -> WorkspaceFile:
        async def reading() -> bytes:
            read.append(name)
            if name == "hangs":
                await asyncio.Event().wait()
            if name == "times out":
                raise TimeoutError
            return b"words"

        return WorkspaceFile(name, 5, reading)

    await chat.start(teams)
    found = app_module.PreparedAttachments(
        [], "[link]\n", files=tuple(shared(name) for name in ("first", second, "last"))
    )
    limit = 0.2 if second == "hangs" else app_module.OFFER_LOAD_S
    with (
        patch.object(app_module, "OFFER_LOAD_S", limit),
        patch.object(TeamsApp, "_attachments", AsyncMock(return_value=found)),
    ):
        async with hang_limit("the offer"):
            await teams._admit(more)
        assert not chat.over.is_set()
        offered = list(read)
        chat.over.set()
        await settle(teams)
    if second == "hangs":
        assert offered == ["first", "hangs"] and chat.posted == []
        assert scripted.given("extra-words") == [[], ["extra-words"]]
        assert await row(sessions, more) == CARD
    else:
        assert offered == ["first", second, "last"] and len(chat.posted) == 1
        assert chat.files == (["first", "last"] if second == "times out" else offered)
        assert len(scripted.seen) == 1 and await row(sessions, more) == TAKEN
    idle(teams)


@pytest.mark.parametrize("why", ["no-reports", "another-agent", "no-recorded-card"])
async def test_what_may_not_be_offered_is_the_next_turn(
    sessions: Sessions, scripted: Turns, same_agent: AsyncMock, why: str
) -> None:
    teams, chat, more = (
        app(sessions),
        Chat(scripted, reports=why != "no-reports"),
        ask("extra-words", 1),
    )
    if why == "another-agent":
        same_agent.return_value = "somebody else"
    await chat.start(teams)
    if why == "no-recorded-card":
        teams._recorded_cards.clear()
    await teams._admit(more)
    chat.over.set()
    await settle(teams)
    assert chat.posted == []
    assert scripted.given("extra-words") == [[], ["extra-words"]]


@pytest.mark.parametrize("when", ["lookup", "files"])
@pytest.mark.parametrize("how", ["stop", "loss"])
async def test_nothing_is_offered_once_this_process_may_not_act(
    sessions: Sessions, scripted: Turns, same_agent: AsyncMock, when: str, how: str
) -> None:
    """Lost or stopping while the agent is looked up, or while the files load."""
    sender = FakeSender()
    teams, chat = app(sessions, sender), Chat(scripted)
    file = InboundFile("shared_file", name="a.txt", url="https://f.test/a")
    more = ask("extra-words", 1, files=(file,) if when == "files" else ())

    def cease() -> None:
        if how == "stop":
            teams.begin_stop(0.0)
        else:
            teams.runtime.heartbeat.lost.set()

    async def lookup(*_: Any, **__: Any) -> str:
        if when == "lookup":
            cease()
        return "daimon"

    async def attachments(*_: Any, **__: Any) -> Any:
        cease()
        return app_module.PreparedAttachments([], "")

    same_agent.side_effect = lookup
    await chat.start(teams)
    with patch.object(TeamsApp, "_attachments", attachments):
        await teams._admit(more)
        chat.over.set()
        await gone(teams)
    assert chat.posted == [] and len(scripted.seen) == 1
    assert texts(sender).count(HOLDING) == (1 if how == "stop" else 0), "a lost process is silent"
    assert await row(sessions, more) == WAITING

    await end(teams)
    successor = app(sessions)
    with patch.object(TeamsApp, "_attachments", AsyncMock(return_value=_no_files())):
        await rounds(successor, 2)
    assert scripted.given("extra-words") == [[], ["extra-words"]]


def _no_files() -> Any:
    return app_module.PreparedAttachments([], "")


async def test_eyes_do_not_come_after_the_message_left_the_queue(
    sessions: Sessions, scripted: Turns, marks: list[tuple[str, str]], same_agent: AsyncMock
) -> None:
    """The offer's answer comes back once the reply has ended and the message has run."""
    teams, chat, more = app(sessions), Chat(scripted), ask("extra-words", 1)
    queue = teams._queue
    assert queue is not None

    async def late(*_: Any, **__: Any) -> str:
        chat.over.set()
        await until(lambda: len(scripted.seen) == 2, "the next turn")
        return "offered"

    await chat.start(teams)
    with patch.object(queue, "offer_for_answer", late):
        await teams._admit(more)
    await settle(teams)
    assert ("eyes", more.activity_id) not in marks
    idle(teams)


async def test_a_long_wait_is_told_once(sessions: Sessions, scripted: Turns) -> None:
    sender = FakeSender()
    teams, chat = app(sessions, sender), Chat(scripted, reports=False)
    await chat.start(teams)
    with (
        patch("daimon.core.turn.thread_queue.QUEUE_NOTICE_AFTER_S", 0.0),
        patch.object(TeamsApp, "_may_start_turn", AsyncMock(return_value=True)),
    ):
        await teams._admit(ask("alpha", 1))
        await teams._admit(ask("beta", 2))
    chat.over.set()
    await settle(teams)
    assert texts(sender).count(QUEUE_NOTICE) == 1


async def test_what_waits_starts_no_turn_once_the_process_was_lost(
    sessions: Sessions, scripted: Turns
) -> None:
    sender = FakeSender()
    teams, chat, more = app(sessions, sender), Chat(scripted, reports=False), ask("extra-words", 1)
    await chat.start(teams)
    await teams._admit(more)
    sent = len(sender.sent)
    teams.runtime.heartbeat.lost.set()
    chat.over.set()
    await gone(teams)
    assert len(scripted.seen) == 1 and await row(sessions, more) == WAITING
    assert HOLDING not in texts(sender)[sent:] and app_module._FAILED not in texts(sender)[sent:]


async def test_the_turns_slot_is_free_again_when_nothing_may_start(
    sessions: Sessions, scripted: Turns
) -> None:
    sender = FakeSender()
    teams, asked = app(sessions, sender), ask()
    queue = teams._queue
    assert queue is not None
    with patch.object(queue, "own", lambda _: None):
        await teams._admit(asked)
    assert teams.turn_queue.in_flight(TENANT) == 0 and set(teams._processing) == set()
    assert scripted.seen == []


async def test_a_message_is_remembered_and_ends_the_batch(
    sessions: Sessions, scripted: Turns
) -> None:
    """The one that starts a turn, and one that arrives while it runs."""
    teams, asked, superseded = app(sessions), ask(), list[str]()
    later = ask("beta", 1, user=OTHER_AAD_OBJECT_ID)
    seen: list[bool] = []

    async def look(_: str) -> None:
        if not seen:
            await teams._admit(later)
            known = teams._last_message_at[asked.conversation_id]
            seen.extend(item.user_id in known for item in (asked, later))

    scripted.script = look
    with patch.object(
        TeamsApp, "_supersede_batch", lambda _, inbound: superseded.append(inbound.activity_id)
    ):
        await teams._admit(asked)
        await settle(teams)
    assert seen == [True, True] and superseded == [asked.activity_id, later.activity_id]


async def test_each_continuation_is_a_reply_of_its_own(sessions: Sessions, scripted: Turns) -> None:
    """A user's turn and two continuations; a stop after the first keeps the second back."""
    teams, asked = app(sessions), ask()
    replies: list[steering.Reply | None] = []
    told: list[BaseException | None] = []

    async def continuation(self: TeamsApp, *_: Any) -> None:
        replies.append(self._processing.reply(asked.conversation_id))
        if len(replies) == 2:
            self.begin_stop(0.0)

    async def dispatch(*_: Any, run_follow_up: Any, **__: Any) -> None:
        for _each in range(3):
            try:
                await run_follow_up(None, "seed")
                told.append(None)
            except app_module.TurnNotStarted as error:
                told.append(error)

    with (
        patch.object(TeamsApp, "_run_continuation", continuation),
        patch.object(app_module, "dispatch_pending_continuations", dispatch),
    ):
        await teams._admit(asked)
        await settle(teams)
    assert len(replies) == 2 and None not in replies and replies[0] is not replies[1]
    [first, second, third] = told
    assert first is None and second is None
    assert isinstance(third, app_module.TurnNotStarted) and third.capacity, "pending again"


async def test_a_saved_input_runs_before_what_waited(sessions: Sessions, scripted: Turns) -> None:
    teams, order = app(sessions), list[str]()
    asked = ask("alpha")

    async def continuations(self: TeamsApp, *_: Any, **given: Any) -> None:
        if order:
            return
        order.append("continuation")
        assert given["start_turn"]()
        await self._admit(asked)

    async def script(_: str) -> None:
        order.append("message")

    scripted.script = script
    with patch.object(TeamsApp, "_dispatch_continuations", continuations):
        await teams.dispatch_after_input(TENANT, asked.conversation_id, None)
        await settle(teams)
    assert order == ["continuation", "message"]
    assert await row(sessions, asked) == CARD
    idle(teams)


@pytest.mark.parametrize("how", ["stop", "loss"])
async def test_an_unprompted_turn_asks_again_after_its_record(
    sessions: Sessions, scripted: Turns, how: str
) -> None:
    sender = FakeSender()
    teams = app(sessions, sender)
    trigger = dataclasses.replace(ask("chatter"), unprompted=True)

    class Participation:
        async def record(self, *_: object) -> None:
            if how == "stop":
                teams.begin_stop(0.0)
            else:
                teams.runtime.heartbeat.lost.set()

    teams._participation = Participation()  # type: ignore[assignment]
    await teams._participate(trigger, TENANT)
    assert scripted.seen == [] and sender.sent == []
    assert teams.turn_queue.in_flight(TENANT) == 0


async def test_personal_chats_keep_their_own_queue(sessions: Sessions, scripted: Turns) -> None:
    """One process, both paths: a personal message never enters the shared queue."""
    teams = app(sessions)
    personal = ask("alpha", kind="dm", thread="a:one", user=OTHER_AAD_OBJECT_ID)
    with patch.object(teams, "_run_row", AsyncMock(side_effect=AssertionError)):
        await teams._admit(personal)
        await settle(teams)
    with patch.object(TeamsApp, "_run_turns", AsyncMock(side_effect=AssertionError)):
        await teams._admit(ask("beta"))
        await settle(teams)
    assert scripted.given("alpha", "beta") == [["alpha"], ["beta"]]
    assert await row(sessions, personal) == Row("handled", False, False)
