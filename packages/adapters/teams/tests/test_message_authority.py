"""What a process may still do about a message once it stopped, was given up, or was lost."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import time
from collections.abc import Callable
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from daimon.adapters.teams import admissions, http_service
from daimon.adapters.teams import app as app_module
from daimon.adapters.teams.app import TeamsApp
from daimon.adapters.teams.commands import CommandContext
from daimon.adapters.teams.direct_chats import SdkDirectChats
from daimon.adapters.teams.identity import GraphSource, Refusal
from daimon.adapters.teams.lifecycle import SEND_TIMEOUT_S, HandlerRevoked, TeamsTurnLifecycle
from daimon.adapters.teams.private_replies import reply_privately
from daimon.core.turn.notices import FAILED_NOTICE
from daimon.core.turn.thread_queue import QUEUE_NOTICE
from daimon.testing.db import db_committing_engine as db_committing_engine
from daimon.testing.db import db_committing_pool as db_committing_pool
from daimon.testing.hang_limit import hang_limit
from daimon.testing.stopped_clock import stopped_clock
from httpx import AsyncHTTPTransport, HTTPStatusError, Request, Response
from microsoft_teams.api import Account, ApiClient, MessageActivityInput, SentActivity
from microsoft_teams.common import ClientOptions

from .conftest import (
    CHANNEL_ID,
    ENTRA_TENANT_ID,
    GROUP_CHAT_ID,
    OTHER_AAD_OBJECT_ID,
    SERVICE_URL,
    FakeSender,
)
from .message_rows import (
    Row,
    Sessions,
    Turns,
    app,
    ask,
    change,
    end,
    left_by,
    look,
    rounds,
    row,
    rows,
    settle,
    texts,
)
from .message_rows import scripted as scripted
from .message_rows import sessions as sessions

CARD = Row("card", False, False)
TOLD = Row("failed", True, False)
WAITING = Row(None, False, True)
SOURCE = GraphSource(
    kind="channel", channel_id=CHANNEL_ID, bot_name="daimon", service_url=SERVICE_URL
)


def _cease(teams: TeamsApp, how: str) -> None:
    if how == "lost":
        teams.runtime.heartbeat.lost.set()
    else:
        teams._messages.revoke_handlers()


# --- sends ---


@pytest.mark.parametrize("name", ["help", "new"])
async def test_a_lost_process_does_not_show_what_a_command_answers(
    sessions: Sessions, name: str
) -> None:
    """Decided, then lost while the command reads what it shows."""
    ran: list[str] = []

    async def command(ctx: CommandContext) -> None:
        ran.append(name)
        teams.runtime.heartbeat.lost.set()
        await ctx.send(MessageActivityInput(text="the answer"))

    sender = FakeSender()
    teams = app(sessions, sender, commands={name: command})
    asked = ask(name, kind="group", thread=GROUP_CHAT_ID)
    with contextlib.suppress(HandlerRevoked):
        await teams._admit(asked)
    await settle(teams)
    assert ran == [name] and sender.sent == []


@pytest.mark.parametrize("how", ["lost", "revoked"])
@pytest.mark.parametrize("way", ["graph", "activity"])
@pytest.mark.parametrize("when", ["before its commit", "after it"])
async def test_a_refusal_that_cannot_be_sent_any_more_leaves_no_receipt(
    sessions: Sessions, how: str, way: str, when: str
) -> None:
    """A receipt would hide the message from the next process, which can still refuse it.
    Once it is committed, nothing is sent all the same."""
    sender, replies = FakeSender(), AsyncMock()
    teams, write = app(sessions, sender), admissions.claim_teams_message

    async def written(*args: Any, **given: Any) -> Any:
        claimed = await write(*args, **given)
        _cease(teams, how)
        return claimed

    receipt = admissions.TeamsAdmissions.claim_receipt

    async def kept(*args: Any, **given: Any) -> Any:
        claimed = await receipt(*args, **given)
        _cease(teams, how)
        return claimed

    message: Any = SimpleNamespace(id="5", reply_to_id="4")
    refusal = Refusal(text="no")
    ceases = (
        patch.object(admissions, "claim_teams_message", written)
        if when == "before its commit"
        else patch.object(admissions.TeamsAdmissions, "claim_receipt", kept)
    )
    with ceases:
        if way == "graph":
            await teams._refuse_graph(refusal, message, SOURCE)
        else:
            reply = reply_privately(_context(replies, "channel"), guard=teams._guard)
            await teams._refuse(refusal, f"{CHANNEL_ID};messageid=4", "5", "channel", reply)
    assert sender.sent == [] and not replies.called
    assert len(await rows(sessions)) == (0 if when == "before its commit" else 1)


@pytest.mark.parametrize("way", ["command", "notice", "refusal", "card", "pass"])
@pytest.mark.parametrize("lost", ["before the call", "while throttled", "never"])
async def test_no_call_is_made_to_teams_after_the_loss(
    sessions: Sessions, way: str, lost: str
) -> None:
    """The client gets its token and waits out Teams' `Retry-After` below every other check.
    The pass tries each notice once: its next round asks anew whether it may post."""
    calls: list[int] = []

    async def post(*_: Any, **__: Any) -> SentActivity:
        if lost == "before the call":
            teams.runtime.heartbeat.lost.set()

        async def call(*_: Any) -> Response:
            calls.append(1)
            request = Request("POST", "https://teams.test")
            if len(calls) > 1:
                return Response(201, request=request)
            if lost == "while throttled":
                teams.runtime.heartbeat.lost.set()
            throttled = Response(429, headers={"Retry-After": "0"}, request=request)
            raise HTTPStatusError("slow down", request=request, response=throttled)

        await http_service._RetryThrottled().send(AsyncMock(), call)
        return SentActivity(id="sent", activity_params=MessageActivityInput(text=""))

    sender = SimpleNamespace(send=post)
    teams, asked = app(sessions, sender), ask()
    sends: dict[str, Callable[[], Any]] = {
        "command": lambda: teams._private._sender.send(
            "c", MessageActivityInput(text="a"), service_url=None
        ),
        "notice": lambda: teams._told(asked, FAILED_NOTICE),
        "refusal": lambda: reply_privately(_context(post), guard=teams._guard)("no"),
        "card": lambda: teams._close_card(card, FAILED_NOTICE),
        "pass": lambda: look(teams),
    }
    card = TeamsTurnLifecycle(
        sender=sender,
        conversation_id=asked.conversation_id,
        service_url=None,
        cancel_key="key",
        adopt_message_id="m-1",
    )
    if way == "pass":
        await left_by(sessions, asked)
        await change(sessions, "ending = 'failed', handled = true", asked)
    said = None
    # A command's send says why: a 429 would count as Teams' refusal of it.
    revoked = way == "command" and lost != "never"
    with (
        pytest.raises(HandlerRevoked)
        if revoked
        else contextlib.suppress(HTTPStatusError, HandlerRevoked)
    ):
        said = await sends[way]()
    tries = {"before the call": 0, "while throttled": 1, "never": 1 if way == "pass" else 2}
    assert len(calls) == tries[lost]
    if way in ("notice", "card"):
        assert said is (len(calls) == 2), "told only what Teams took"
    if way == "pass":
        assert await row(sessions, asked) == Row("failed", False, True)
        if lost == "never":
            await look(teams)
            assert len(calls) == 2 and await row(sessions, asked) == TOLD
    with contextlib.suppress(HandlerRevoked):
        await asyncio.gather(*teams._tasks)


@dataclasses.dataclass
class _Chats:
    """The sender's 1:1 chat, and what was asked of Teams to get there."""

    asked: list[str] = dataclasses.field(default_factory=list[str])

    async def member(self, conversation_id: str, aad_object_id: str) -> str | None:
        self.asked.append("member")
        return "29:member"

    async def open_chat(self, member_id: str) -> str:
        self.asked.append("chat")
        return "a:direct"


@pytest.mark.parametrize(
    ("name", "when"),
    [
        ("billing", "while throttled"),
        ("setup", "decided"),
        ("billing", "never"),
        ("setup", "never"),
    ],
)
async def test_a_command_does_not_move_to_the_1_1_chat_after_the_loss(
    sessions: Sessions, name: str, when: str
) -> None:
    """One that answers in the thread moves when Teams refuses that. A process that was lost
    while it waited out a 429 was not refused."""
    ran, calls, chats = list[str](), list[int](), _Chats()

    async def post(*_: Any, **__: Any) -> SentActivity:
        async def call(*_: Any) -> Response:
            calls.append(1)
            request = Request("POST", "https://teams.test")
            if when != "while throttled":
                return Response(201, request=request)
            teams.runtime.heartbeat.lost.set()
            throttled = Response(429, headers={"Retry-After": "0"}, request=request)
            raise HTTPStatusError("slow down", request=request, response=throttled)

        await http_service._RetryThrottled().send(AsyncMock(), call)
        return SentActivity(id="sent", activity_params=MessageActivityInput(text=""))

    async def command(ctx: CommandContext) -> None:
        ran.append(name)
        await ctx.send(MessageActivityInput(text="the answer"))

    ends = TeamsApp._end_rows

    async def decided(self: TeamsApp, *args: Any, **given: Any) -> bool:
        done = await ends(self, *args, **given)
        if when == "decided":
            teams.runtime.heartbeat.lost.set()
        return done

    teams = app(sessions, SimpleNamespace(send=post), commands={name: command}, direct=chats)
    asked = ask(name)
    with (
        patch.object(TeamsApp, "_end_rows", decided),
        pytest.raises(HandlerRevoked) if when != "never" else contextlib.nullcontext(),
    ):
        await teams._admit(asked)
    await settle(teams)
    moved = when == "never" and name == "setup"
    assert chats.asked == (["member", "chat"] if moved else [])
    assert ran == ([] if when == "decided" else [name])
    assert len(calls) == {"while throttled": 1, "decided": 0}.get(when, 2 if moved else 1)
    assert await row(sessions, asked) == Row("refused", True, False)


async def test_no_chat_is_opened_when_the_loss_comes_while_the_member_is_looked_up(
    sessions: Sessions, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Over the real client: neither call is a send, so only their own check stops them."""
    calls: list[str] = []

    async def transport(_: Any, request: Request) -> Response:
        calls.append(request.method)
        teams.runtime.heartbeat.lost.set()
        return Response(200, json={"id": "29:member"}, request=request)

    async def token() -> str:
        return "token"

    monkeypatch.setattr(AsyncHTTPTransport, "handle_async_request", transport)
    sdk: Any = SimpleNamespace(
        api=ApiClient(SERVICE_URL, http_service.bot_client(ClientOptions(token=token)))
    )
    sender = FakeSender()
    direct = SdkDirectChats(sdk, sender, entra_tenant_id=ENTRA_TENANT_ID)
    teams = app(sessions, sender, commands={"setup": AsyncMock()}, direct=direct)
    with pytest.raises(HandlerRevoked):
        await teams._admit(ask("setup"))
    assert calls == ["GET"] and sender.sent == []


@pytest.mark.parametrize("lost", [False, True])
async def test_a_pointer_that_runs_out_of_time_does_not_stop_the_command(
    sessions: Sessions, lost: bool
) -> None:
    """The 1:1 chat is open. What says so in the channel is a courtesy; the message is decided,
    so nobody else would answer it."""
    ran, sends = list[str](), list[str]()

    async def answered(*_: Any) -> Response:
        return Response(201, request=Request("POST", "https://teams.test"))

    async def post(conversation: str, *_: Any, **__: Any) -> SentActivity:
        sends.append(conversation)
        if len(sends) < 3:
            clock._now += SEND_TIMEOUT_S * 0.6  # no step of the loop in between: no timer fires
        if len(sends) == 1:
            request = Request("POST", "https://teams.test")
            raise HTTPStatusError("no", request=request, response=Response(400, request=request))
        if len(sends) == 2 and lost:
            teams.runtime.heartbeat.lost.set()
        await http_service._RetryThrottled().send(AsyncMock(), answered)
        return SentActivity(id="sent", activity_params=MessageActivityInput(text=""))

    async def setup(ctx: CommandContext) -> None:
        ran.append(ctx.inbound.conversation_id)
        await ctx.send(MessageActivityInput(text="the answer"))

    teams = app(sessions, SimpleNamespace(send=post), commands={"setup": setup}, direct=_Chats())
    asked = ask("setup")
    with (
        stopped_clock() as clock,
        pytest.raises(HandlerRevoked) if lost else contextlib.nullcontext(),
    ):
        await teams._admit(asked)
    here = asked.conversation_id
    assert sends == [here, here] + ([] if lost else ["a:direct"])
    assert ran == ([] if lost else ["a:direct"])


@pytest.mark.parametrize("way", ["notice", "answer"])
async def test_an_open_fallback_has_only_the_rest_of_the_first_sends_time(
    sessions: Sessions, way: str
) -> None:
    """Teams took nearly all of it to refuse the private one; the client looks its token up."""
    calls, sends = list[int](), list[int]()

    async def call(*_: Any) -> Response:
        calls.append(1)
        return Response(201, request=Request("POST", "https://teams.test"))

    async def post(*_: Any, **__: Any) -> SentActivity:
        sends.append(1)
        clock._now += SEND_TIMEOUT_S * 0.6  # no step of the loop in between: no timer fires
        if len(sends) == 1:
            request = Request("POST", "https://teams.test")
            raise HTTPStatusError("no", request=request, response=Response(400, request=request))
        await http_service._RetryThrottled().send(AsyncMock(), call)
        raise AssertionError("it was still sent")

    async def new(ctx: CommandContext) -> None:
        await ctx.send(MessageActivityInput(text="A fresh start."))

    teams = app(sessions, SimpleNamespace(send=post), commands={"new": new})
    in_group: Any = {"kind": "group", "thread": GROUP_CHAT_ID}
    with stopped_clock() as clock, pytest.raises(HandlerRevoked):
        await teams._admit(ask("new", **(in_group if way == "answer" else {})))
    assert len(sends) == 2 and calls == []


@pytest.mark.parametrize("way", ["command", "notice", "queue notice", "reaction"])
@pytest.mark.parametrize("at", [1, 2])
async def test_a_call_is_dropped_when_its_token_came_too_late(
    sessions: Sessions, monkeypatch: pytest.MonkeyPatch, way: str, at: int
) -> None:
    """The real client looks its token up before each try, after every other check. Meanwhile
    the process is lost, or the message leaves the queue."""
    looked_up, calls = list[int](), list[str]()
    waiting, go = asyncio.Event(), asyncio.Event()
    waits = [True]

    async def token() -> str:
        looked_up.append(1)
        if len(looked_up) == at:
            waiting.set()
            await go.wait()
        return "token"

    async def transport(_: Any, request: Request) -> Response:
        calls.append(request.method)
        return Response(429, headers={"Retry-After": "0"}, request=request)

    monkeypatch.setattr(AsyncHTTPTransport, "handle_async_request", transport)
    client = http_service.bot_client(ClientOptions(token=token))

    async def post(*_: Any, **__: Any) -> SentActivity:
        await client.clone(share_http=True).post("https://teams.test/activities", json={})
        raise AssertionError("every call is throttled")

    async def react(*_: Any, **__: Any) -> None:
        await client.clone(share_http=True).put("https://teams.test/reactions")

    teams, asked = app(sessions, SimpleNamespace(send=post), react=react), ask()
    work: asyncio.Future[Any]
    if way == "command":
        sent = teams._private._sender.send("c", MessageActivityInput(text="a"), service_url=None)
        work = asyncio.ensure_future(sent)
    elif way == "reaction":
        teams._reactions.mark_queued(asked, still=lambda: waits[0])
        work = asyncio.gather(*teams._reactions._running)
    else:
        words = QUEUE_NOTICE if way == "queue notice" else FAILED_NOTICE
        work = asyncio.ensure_future(teams._told(asked, words, still=lambda: waits[0]))
    async with hang_limit("the token"):
        await waiting.wait()
    if way in ("queue notice", "reaction"):
        waits[0] = False
    else:
        teams.runtime.heartbeat.lost.set()
    go.set()
    with contextlib.suppress(HandlerRevoked):
        await work
    assert len(looked_up) == at and len(calls) == at - 1


async def test_a_card_is_not_turned_into_a_failure_after_its_time(sessions: Sessions) -> None:
    """The pass has the notice by then, and the person would read it twice."""
    calls: list[int] = []

    async def call(*_: Any) -> Response:
        calls.append(1)
        return Response(200, request=Request("PUT", "https://teams.test"))

    async def post(*_: Any, **__: Any) -> SentActivity:
        clock._now += app_module._NOTICE_S  # no step of the loop in between, so no timer fires
        await http_service._RetryThrottled().send(AsyncMock(), call)
        raise AssertionError("it was still sent")

    sender = SimpleNamespace(send=post)
    teams = app(sessions, sender)
    card = TeamsTurnLifecycle(
        sender=sender,
        conversation_id=CHANNEL_ID,
        service_url=None,
        cancel_key="key",
        adopt_message_id="m-1",
    )
    with stopped_clock() as clock:
        assert not await teams._close_card(card, FAILED_NOTICE)
        with contextlib.suppress(HandlerRevoked):
            await asyncio.gather(*teams._tasks)
    assert calls == []


@pytest.mark.parametrize("targeted", [False, True])
async def test_a_throttled_notice_keeps_the_rest_of_a_backlog_waiting(
    sessions: Sessions, targeted: bool
) -> None:
    """The next ones would only run into the same limit, and use up their time."""
    calls: list[int] = []

    async def post(*_: Any, **__: Any) -> SentActivity:
        async def call(*_: Any) -> Response:
            calls.append(1)
            request = Request("POST", "https://teams.test")
            if len(calls) > 1:
                return Response(201, request=request)
            throttled = Response(429, headers={"Retry-After": "3600"}, request=request)
            raise HTTPStatusError("slow down", request=request, response=throttled)

        await http_service._RetryThrottled().send(AsyncMock(), call)
        return SentActivity(id="sent", activity_params=MessageActivityInput(text=""))

    teams = app(sessions, SimpleNamespace(send=post))
    owed = [ask(words, n - 2, is_targeted=targeted) for n, words in enumerate(("one", "two"))]
    await left_by(sessions, *owed)
    for each in owed:
        await change(sessions, "ending = 'failed', handled = true", each)
    for _ in range(2):
        await look(teams)
        assert len(calls) == 1, "the second is not even tried"
    wait_s = teams._messages._quiet_until - asyncio.get_running_loop().time()
    assert wait_s == pytest.approx(3600, abs=60)
    teams._messages._quiet_until -= wait_s  # the wait is over
    await look(teams)
    assert len(calls) == 3
    assert [await row(sessions, each) for each in owed] == [TOLD, TOLD]


def _context(post: Any, kind: str = "personal") -> Any:
    activity = SimpleNamespace(
        id="5",
        from_=Account(id="29:u", name="Ada"),
        conversation=SimpleNamespace(conversation_type=kind, id="a:one"),
        recipient=SimpleNamespace(is_targeted=False),
    )
    return SimpleNamespace(activity=activity, reply=post, send=post)


@pytest.mark.parametrize("meanwhile", ["nothing", "its turn began", "a stop began"])
async def test_a_queue_notice_is_sent_only_while_the_message_still_waits(
    sessions: Sessions, scripted: Turns, meanwhile: str
) -> None:
    sender, over, running = FakeSender(), asyncio.Event(), asyncio.Event()
    teams, more = app(sessions, sender), ask("beta", 1)

    async def script(_: str) -> None:
        running.set()
        await over.wait()

    scripted.script = script
    teams.spawn(teams._admit(ask("alpha", user=OTHER_AAD_OBJECT_ID)), name="teams.turn")
    async with hang_limit("the running reply"):
        await running.wait()
    may_notify = TeamsApp._may_notify

    async def read(self: TeamsApp, *args: Any, **given: Any) -> bool:
        if meanwhile == "its turn began":
            self._queued_here.clear()
        elif meanwhile == "a stop began":
            self.begin_stop(time.monotonic())
        return await may_notify(self, *args, **given)

    with (
        patch("daimon.core.turn.thread_queue.QUEUE_NOTICE_AFTER_S", 0.0),
        patch.object(TeamsApp, "_may_notify", read),
    ):
        await teams._admit(more)
    over.set()
    await settle(teams)
    assert texts(sender).count(QUEUE_NOTICE) == (1 if meanwhile == "nothing" else 0)


# --- writes ---


@pytest.mark.parametrize("write", ["claim", "receipt", "finish"])
async def test_a_handler_given_up_writes_nothing(sessions: Sessions, write: str) -> None:
    """Neither a write it begins, nor one that was under way."""
    teams, asked = app(sessions), ask()
    now = datetime.now(UTC)
    if write == "finish":
        await teams._admissions.claim(asked, now=now)
    before = await rows(sessions)
    calls: dict[str, tuple[str, Callable[[], Any]]] = {
        "claim": ("claim_teams_message", lambda: teams._admissions.claim(asked, now=now)),
        "receipt": (
            "claim_teams_message",
            lambda: teams._admissions.claim_receipt("19:c", "5", now=now),
        ),
        "finish": ("finish_teams_messages", lambda: teams._admissions.finish([asked])),
    }
    name, call = calls[write]
    real = getattr(admissions, name)

    async def given_up(*args: Any, **given: Any) -> Any:
        found = await real(*args, **given)
        teams._messages.revoke_handlers()
        return found

    with patch.object(admissions, name, given_up):
        for _ in range(2):
            with contextlib.suppress(HandlerRevoked):
                assert not await call()
    assert await rows(sessions) == before


async def test_what_already_happened_is_recorded_all_the_same(sessions: Sessions) -> None:
    teams, asked = app(sessions), ask()
    now = datetime.now(UTC)
    await teams._admissions.claim(asked, now=now)
    teams._messages.revoke_handlers()
    await teams._admissions.finish([asked], answered=True)
    await teams._admissions.record_settled(CHANNEL_ID, "settled", now=now)
    assert {key: found.ending for key, found in (await rows(sessions)).items()} == {
        asked.activity_id: "handled",
        "settled": "handled",
    }


async def test_nothing_is_written_after_the_end(sessions: Sessions) -> None:
    """Taking a holding notice's record back included, once the queue and the pass closed."""
    teams, asked = app(sessions), ask()
    await teams._admissions.claim(asked, now=datetime.now(UTC))
    assert await teams._admissions.hold(asked, proceed=lambda: True)
    teams._messages.revoke_handlers()
    await teams._admissions.unhold(asked)
    assert await teams._admissions.hold(asked, proceed=lambda: True)
    teams._messages.shut()
    for call in (
        teams._admissions.unhold(asked),
        teams._admissions.hold(asked, proceed=lambda: True),
    ):
        with pytest.raises(HandlerRevoked):
            await call


async def test_a_task_that_was_given_up_is_no_error(sessions: Sessions) -> None:
    teams = app(sessions)

    async def late() -> None:
        raise HandlerRevoked

    with patch.object(app_module, "log") as log:
        await asyncio.wait({teams.spawn(late(), name="teams.card-notice")})
        await asyncio.sleep(0)
    log.error.assert_not_called()


# --- work ---


@pytest.mark.parametrize("where", ["the slot", "the preparation"])
@pytest.mark.parametrize("how", ["lost", "stop", "its time is over", "cut off"])
async def test_a_card_that_waited_starts_no_work_after_the_loss(
    sessions: Sessions, scripted: Turns, where: str, how: str
) -> None:
    """Its card is up and its message decided. After a loss the next process closes the card;
    in an ordinary stop the turn still has its time, as nobody else could run it. A turn that
    was prepared is cleaned up either way."""
    sender, cleaned = FakeSender(), list[str]()
    teams, asked = app(sessions, sender), ask()
    prepare = app_module.bind_session

    async def prepares(*args: Any, **given: Any) -> Any:
        prepared = await prepare(*args, **given)

        async def clean_up() -> None:
            cleaned.append("prepared")

        return dataclasses.replace(prepared, _finalize=clean_up)

    def cease() -> None:
        if how == "lost":
            teams.runtime.heartbeat.lost.set()
            return
        teams.begin_stop(time.monotonic())
        teams._cut_off = how == "cut off"
        if how == "its time is over":
            teams._starts_end = time.monotonic()

    async def slot(*_: Any, **__: Any) -> str:
        if where == "the slot":
            cease()
        return "started"

    prepared: list[str] = []

    async def reachable(*_: Any, **__: Any) -> bool:
        prepared.append("files")
        if where == "the preparation":
            cease()
        return False

    with (
        patch.object(app_module, "wait_for_slot", slot),
        patch.object(app_module, "bind_session", prepares),
        patch.object(TeamsApp, "_files_reachable", reachable),
    ):
        await teams._admit(asked)
        await settle(teams)
    assert len(scripted.seen) == (1 if how == "stop" else 0)
    assert len(prepared) == (0 if where == "the slot" and how != "stop" else 1)
    assert len(cleaned) == len(prepared)
    assert await row(sessions, asked) == CARD
    if how != "stop":
        assert len(sender.sent) == 1, "only the card, which the next process closes"


@pytest.mark.parametrize("raises", ["known", "unknown"])
async def test_a_card_that_cannot_even_be_made_is_told_once(
    sessions: Sessions, scripted: Turns, raises: str
) -> None:
    """Between the decision's commit and the try of the post."""

    class Broken(Exception):
        pass

    error = app_module.DaimonError("no") if raises == "known" else Broken()
    sender = FakeSender()
    teams, asked = app(sessions, sender), ask()
    with patch.object(app_module, "TeamsTurnLifecycle", side_effect=error):
        with contextlib.suppress(Broken):
            await teams._admit(asked)
        await settle(teams)
    await rounds(teams, 2)
    assert len(texts(sender)) == 1 and scripted.seen == []
    assert await row(sessions, asked) == TOLD
    await end(teams)
