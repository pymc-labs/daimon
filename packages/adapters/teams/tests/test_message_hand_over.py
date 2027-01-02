"""From the chat's queue to the card: no message is lost, answered twice or told twice."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import time
from collections.abc import AsyncIterator, Iterator
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from daimon.adapters.teams import app as app_module
from daimon.adapters.teams import lifecycle as card_module
from daimon.adapters.teams.admissions import HOLDING, TeamsAdmissions
from daimon.adapters.teams.app import TeamsApp
from daimon.adapters.teams.card import INTERRUPTED_NOTICE
from daimon.adapters.teams.identity import TeamsInbound
from daimon.adapters.teams.message_lifecycle import Arrival
from daimon.adapters.teams.thread_reader import ThreadReader
from daimon.core.stores.teams_installations import record_teams_installation
from daimon.core.teams_graph import GraphClient, TeamGroups
from daimon.core.turn import message_endings as endings
from daimon.core.turn.notices import FAILED_NOTICE, UNSURE_NOTICE
from daimon.testing.db import db_committing_engine as db_committing_engine
from daimon.testing.db import db_committing_pool as db_committing_pool
from daimon.testing.hang_limit import hang_limit
from httpx import AsyncClient, HTTPStatusError, MockTransport, Request, Response
from microsoft_teams.api import MessageActivityInput
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from .conftest import (
    BOT_CLIENT_ID,
    GROUP_CHAT_ID,
    OTHER_AAD_OBJECT_ID,
    THREAD_ID,
    FakeSender,
    shown_text,
)
from .message_rows import (
    TENANT,
    GatedSender,
    Row,
    Sessions,
    Turns,
    app,
    ask,
    end,
    gone,
    idle,
    left_by,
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
OWED = Row("failed", False, True)
WAITING = Row(None, False, True)
LOST = OperationalError("COMMIT", {}, Exception("connection lost"))


class Broken(Exception):
    """An error that the adapter does not know."""


async def _intents(sessions: Sessions) -> int:
    async with sessions() as session:
        return await session.scalar(text("SELECT count(*) FROM turn_card_intents")) or 0


async def _busy(teams: TeamsApp, turns: Turns, *queued: TeamsInbound) -> asyncio.Event:
    """A reply is running, and `queued` wait behind it. Set the event to end it."""
    running, over = asyncio.Event(), asyncio.Event()

    async def first(_: str) -> None:
        if not running.is_set():
            running.set()
            await over.wait()

    turns.script = first
    teams.spawn(teams._admit(ask("zero", -9, user=OTHER_AAD_OBJECT_ID)), name="teams.turn")
    async with hang_limit("the first reply"):
        await running.wait()
    for inbound in queued:
        await teams._admit(inbound)
    return over


class _Losing:
    """The app's sessions, where the transaction that decides a turn loses its commit's answer."""

    def __init__(self, real: Sessions, written: bool, hangs: asyncio.Event | None) -> None:
        self._real, self._written, self._hangs = real, written, hangs

    def __call__(self) -> Any:
        return self._real()

    @contextlib.asynccontextmanager
    async def begin(self) -> AsyncIterator[AsyncSession]:
        async with self._real.begin() as session:
            yield session
            if "decides" in session.info:
                await (session.commit() if self._written else session.rollback())
                if self._hangs is not None:
                    self._hangs.set()
                    await asyncio.Event().wait()
                raise LOST


@contextlib.contextmanager
def _commit(
    teams: TeamsApp, written: bool, *, hangs: asyncio.Event | None = None
) -> Iterator[None]:
    create = TeamsApp._create_intent

    async def created(self: TeamsApp, session: Any, *args: Any) -> Any:
        session.info["decides"] = True
        return await create(self, session, *args)

    losing: Any = _Losing(teams.runtime.sessionmaker, written, hangs)
    teams.runtime = dataclasses.replace(teams.runtime, sessionmaker=losing)
    with patch.object(TeamsApp, "_create_intent", created):
        yield


async def test_two_messages_of_one_person_share_a_card(sessions: Sessions, scripted: Turns) -> None:
    teams, one, two = app(sessions), ask("alpha", 1), ask("beta", 2)
    over = await _busy(teams, scripted, one, two)
    over.set()
    await settle(teams)
    assert scripted.given("alpha", "beta") == [[], ["alpha", "beta"]]
    assert [await row(sessions, item) for item in (one, two)] == [CARD, CARD]
    assert await _intents(sessions) == 2, "one card for the first reply, one for both"
    idle(teams)


@pytest.mark.parametrize("when", ["before", "inside"])
async def test_a_message_another_process_took_runs_nowhere_here(
    sessions: Sessions, scripted: Turns, when: str
) -> None:
    """Before the turn, or between its last look and the decision."""
    sender = FakeSender()
    teams, mine = app(sessions, sender), [ask("alpha", 1), ask("gamma", 3)]
    taken = ask("beta", 2)
    over = await _busy(teams, scripted, mine[0], taken, mine[1])
    other = await left_by(sessions, ask("elsewhere", thread="19:x@thread.tacv2;messageid=1"))

    async def take() -> None:
        async with sessions.begin() as session:
            await session.execute(
                text("UPDATE teams_message_admissions SET owner_key = :o WHERE message_id = :m"),
                {"o": other, "m": taken.activity_id},
            )

    create, tried = TeamsApp._create_intent, list[int]()

    async def created(self: TeamsApp, *args: Any) -> Any:
        tried.append(1)
        if len(tried) == 1:
            await take()
        return await create(self, *args)

    if when == "before":
        await take()
    with patch.object(TeamsApp, "_create_intent", created if when == "inside" else create):
        over.set()
        await settle(teams)
    assert scripted.given("alpha", "beta", "gamma") == [[], ["alpha", "gamma"]]
    assert await row(sessions, taken) == WAITING
    assert [await row(sessions, item) for item in mine] == [CARD, CARD]
    assert await _intents(sessions) == 2, "the try that lost a message left none behind"
    idle(teams)


async def test_words_stay_until_the_card(sessions: Sessions, scripted: Turns) -> None:
    """The process dies while the turn waits for its admission: the next one has the words."""
    teams, asked, waiting = app(sessions), ask("alpha"), asyncio.Event()

    async def admit(*_: Any, **__: Any) -> None:
        waiting.set()
        await asyncio.Event().wait()

    with patch.object(app_module, "admit", admit):  # patch-ok: it dies inside the check
        handling = teams.spawn(teams._admit(asked), name="teams.turn")
        try:
            async with hang_limit("the first turn to reach admission"):
                await waiting.wait()
            assert await row(sessions, asked) == WAITING
        finally:
            teams.runtime.heartbeat.lost.set()
            handling.cancel()
            async with hang_limit("the lost turn to end"):
                await asyncio.wait({handling})
            await gone(teams)
    idle(teams)
    await end(teams)
    assert await row(sessions, asked) == WAITING
    successor = app(sessions)
    await rounds(successor)
    assert scripted.given("alpha") == [["alpha"]]
    assert await row(sessions, asked) == CARD
    idle(successor)


@pytest.mark.parametrize("where", ["admission", "intent"])
async def test_an_error_before_the_card_is_owed_is_told_once(
    sessions: Sessions, scripted: Turns, where: str
) -> None:
    sender = FakeSender()
    teams, asked = app(sessions, sender), ask()
    name = "admit" if where == "admission" else "create_turn_card_intent"
    with patch.object(app_module, name, AsyncMock(side_effect=LOST)):
        await teams._admit(asked)
        await settle(teams)
    await rounds(teams, 2)
    assert texts(sender) == [app_module._FAILED]
    assert await row(sessions, asked) == TOLD and await _intents(sessions) == 0
    idle(teams)


async def test_an_unknown_error_before_the_card_is_told_by_the_queue(
    sessions: Sessions, scripted: Turns
) -> None:
    sender = FakeSender()
    teams, asked = app(sessions, sender), ask()
    raises = AsyncMock(side_effect=Broken)
    with patch.object(app_module, "admit", raises), pytest.raises(Broken):  # patch-ok: it raises
        await teams._admit(asked)
    await settle(teams)
    assert texts(sender) == [app_module._FAILED]
    assert await row(sessions, asked) == TOLD
    idle(teams)


@pytest.mark.parametrize("written", [True, False])
async def test_commit_raises(sessions: Sessions, scripted: Turns, written: bool) -> None:
    """Nobody knows whether the card is owed, so the sender is told exactly that, once."""
    sender = FakeSender()
    teams, asked = app(sessions, sender), ask()
    with _commit(teams, written):
        await teams._admit(asked)
        await settle(teams)
    await rounds(teams, 2)
    assert texts(sender) == [UNSURE_NOTICE]
    assert scripted.seen == [] and await row(sessions, asked) == TOLD
    idle(teams)


@pytest.mark.parametrize("known", [True, False])
async def test_a_refused_card_is_told_once(
    sessions: Sessions, scripted: Turns, known: bool
) -> None:
    error = {0} if known else set[int]()
    sender = FakeSender(refuse_on=error)
    teams, asked = app(sessions, sender), ask()
    broken = patch.object(
        app_module.TeamsTurnLifecycle, "post_initial", AsyncMock(side_effect=Broken)
    )
    with contextlib.nullcontext() if known else broken:
        with contextlib.nullcontext() if known else pytest.raises(Broken):
            await teams._admit(asked)
        await settle(teams)
    await rounds(teams, 2)
    assert texts(sender)[-1] == app_module._FAILED and len(texts(sender)) == (2 if known else 1)
    assert await row(sessions, asked) == TOLD
    idle(teams)


async def test_a_lost_process_says_nothing_about_a_card_that_never_went_up(
    sessions: Sessions, scripted: Turns
) -> None:
    """Its send authority is gone for good: the next owner of the row tells the sender."""
    sender = FakeSender(refuse_on={0})
    teams, asked = app(sessions, sender), ask()
    refuse = sender.send

    async def lose(*args: Any, **given: Any) -> Any:
        teams.runtime.heartbeat.lost.set()
        return await refuse(*args, **given)

    with patch.object(sender, "send", lose):
        await teams._admit(asked)
        await settle(teams)
    assert len(sender.sent) == 1, "only the refused card"
    assert await row(sessions, asked) == OWED

    await end(teams)
    told = FakeSender()
    await rounds(app(sessions, told), 2)
    assert texts(told) == [FAILED_NOTICE]
    assert scripted.seen == [] and await row(sessions, asked) == TOLD


async def test_each_row_keeps_its_own_words(sessions: Sessions, scripted: Turns) -> None:
    async def refuse(_: str, activity: MessageActivityInput) -> None:
        if activity.id is None:  # a post, the edit of a card goes through
            request = Request("POST", "https://teams.test")
            raise HTTPStatusError("no", request=request, response=Response(400, request=request))

    sender = GatedSender()
    typed = ask("@daimon alpha", 1, by_name=True, unprompted=True, service_url="https://a.test")
    plain = ask("beta", 2, service_url="https://b.test")
    with patch.object(TeamsApp, "_typed_names_on", AsyncMock(return_value=True)):
        teams = app(sessions, sender)
        over = await _busy(teams, scripted, typed, plain)
        sender.gate = refuse
        over.set()
        await settle(teams)
        async with sessions() as session:
            kept = {
                found.message_id: (
                    found.message["service_url"],
                    found.message["by_name"],
                    found.message["unprompted"],
                )
                for found in await session.execute(
                    text(
                        "SELECT message_id, message FROM teams_message_admissions"
                        " WHERE ending = 'failed'"
                    )
                )
            }
        assert kept == {
            typed.activity_id: ("https://a.test", True, True),
            plain.activity_id: ("https://b.test", False, False),
        }
        sender.gate, before = None, len(sender.sent)
        await rounds(teams, 2)
    assert texts(sender)[before:] == [FAILED_NOTICE, FAILED_NOTICE]
    assert [await row(sessions, item) for item in (typed, plain)] == [TOLD, TOLD]
    idle(teams)


@pytest.mark.parametrize("fails", ["post-record", "id-raises", "id-refused"])
async def test_a_card_that_is_up_shows_the_failure_itself(
    sessions: Sessions, scripted: Turns, fails: str
) -> None:
    """Teams has the card; what failed is the bookkeeping. No second post, one failure."""
    sender = FakeSender()
    teams, asked = app(sessions, sender), ask()
    patched = {
        "post-record": patch.object(
            card_module, "record_turn_post", AsyncMock(side_effect=[LOST, None, None])
        ),
        "id-raises": patch.object(
            app_module, "record_turn_card_message", AsyncMock(side_effect=LOST)
        ),
        "id-refused": patch.object(
            app_module, "record_turn_card_message", AsyncMock(return_value=False)
        ),
    }[fails]
    with (
        patched,
        patch.object(
            app_module, "start_live_failure", wraps=app_module.start_live_failure
        ) as failures,
    ):
        await teams._admit(asked)
        await settle(teams)
    await rounds(teams, 2)
    assert failures.call_count == 1
    posts = [activity for activity in sender.activities if activity.id is None]
    edits = [activity for activity in sender.activities if activity.id == "m-1"]
    assert len(posts) == 1 and len(edits) == 1, "the card itself shows it"
    assert await row(sessions, asked) == TOLD
    idle(teams)


@pytest.mark.parametrize("edit", ["lands", "refused"])
async def test_relabel_hangs(sessions: Sessions, scripted: Turns, edit: str) -> None:
    """The closing edit is on screen; the database hangs while it is relabelled."""
    sender = FakeSender(refuse_on=set() if edit == "lands" else {1})
    teams, asked, hung = app(sessions, sender), ask(), asyncio.Event()

    async def hangs(*_: Any, **__: Any) -> None:
        hung.set()
        await asyncio.Event().wait()

    with (
        patch.object(app_module, "_NOTICE_S", 0.3),
        patch.object(app_module, "record_turn_card_message", AsyncMock(side_effect=LOST)),
        patch.object(card_module, "relabel_turn_post", hangs),
    ):
        await teams._admit(asked)

        async def recorded() -> bool:
            return (await row(sessions, asked) or WAITING).ending == "failed"

        await until(recorded, "the failure's record")
        for task in list(teams._tasks):
            if task.get_name() == "teams.card-notice":
                task.cancel()
        await settle(teams)
    await rounds(teams, 2)
    landed = [said for n, said in enumerate(texts(sender)) if n not in sender.refuse_on]
    assert sum(said in (app_module._FAILED, FAILED_NOTICE) for said in landed) == 1, landed
    assert await row(sessions, asked) == TOLD


@pytest.mark.parametrize("when", ["commit", "post"])
async def test_cancel_during_the_hand_over(sessions: Sessions, scripted: Turns, when: str) -> None:
    """Cut by a stop: recorded with its own words and not told, and no "I'll pick this up"."""
    hangs = asyncio.Event()

    async def gate(_: str, activity: MessageActivityInput) -> None:
        if when == "post" and scripted.seen:
            hangs.set()
            await asyncio.Event().wait()

    sender = GatedSender()
    teams, two = app(sessions, sender), [ask("alpha", 1), ask("beta", 2)]
    over = await _busy(teams, scripted, *two)
    posted = len(sender.sent)

    with _commit(teams, True, hangs=hangs) if when == "commit" else contextlib.nullcontext():
        create = TeamsApp._create_intent

        async def created(self: TeamsApp, *args: Any) -> Any:
            sender.gate = gate
            return await create(self, *args)

        with (
            patch.object(app_module, "REACTIONS_CLOSE_S", 0.2),
            patch.object(TeamsApp, "_create_intent", created),
        ):
            over.set()
            async with hang_limit("the hand-over"):
                await hangs.wait()
            await teams.drain(timeout=0.0)
    after = [said for said in texts(sender)[posted:] if said in (HOLDING, UNSURE_NOTICE)]
    assert after == []
    assert [await row(sessions, item) for item in two] == [OWED, OWED]

    await end(teams)
    told = FakeSender()
    await rounds(app(sessions, told), 2)
    assert texts(told) == [FAILED_NOTICE, FAILED_NOTICE]
    assert [await row(sessions, item) for item in two] == [TOLD, TOLD]


@pytest.mark.parametrize(
    ("kind", "how", "write"),
    [
        ("group", "cut", "lands"),
        ("channel", "cut", "lands"),
        ("group", "lost", "lands"),
        ("group", "cut", "fails"),
        ("group", "cut", "hangs"),
        ("channel", "cut", "fails"),
        ("channel", "cut", "fails, no Graph"),
        ("group", "stuck", "lands"),
    ],
)
async def test_a_card_whose_id_was_not_stored_is_closed_at_the_next_start(
    sessions: Sessions, scripted: Turns, kind: Any, how: str, write: str
) -> None:
    """Teams took the card, and the turn ended before the card's id was stored. Where it cannot
    be stored after all, the next start finds a channel's card through Graph, and the sender in
    a group chat is told by the pass. Never both. A `stuck` turn outlives its cancel; where its
    write lands it is a control."""
    record, storing, tries = app_module.record_turn_card_message, asyncio.Event(), list[int]()
    over = asyncio.Event()

    async def records(*args: Any, **given: Any) -> bool:
        tries.append(1)
        if len(tries) == 1:
            storing.set()
            if how == "lost":
                teams.runtime.heartbeat.lost.set()
                raise LOST
            while how == "stuck" and not over.is_set():
                with contextlib.suppress(asyncio.CancelledError):
                    await over.wait()
        if over.is_set():
            raise asyncio.CancelledError
        if len(tries) == 1 or write == "hangs":
            await asyncio.Event().wait()
        if write.startswith("fails"):
            raise LOST
        return await record(*args, **given)

    sender, thread = FakeSender(), GROUP_CHAT_ID if kind == "group" else THREAD_ID
    graph = None if write == "fails, no Graph" else MagicMock(spec=ThreadReader)
    teams, asked = app(sessions, sender, reader=graph), ask(kind=kind, thread=thread)
    with (
        patch.object(app_module, "record_turn_card_message", records),
        patch.object(app_module, "PASS_CLOSE_S", 2.0),  # the cut comes 1.5 s before its end
        patch.object(app_module, "CANCEL_JOIN_S", 0.05 if how == "stuck" else 2.0),
    ):
        turn = teams.spawn(teams._admit(asked), name="teams.turn")
        async with hang_limit("the card"):
            await storing.wait()
        if how == "lost":
            await settle(teams)
        try:
            await teams.drain(timeout=0.0)
        finally:
            over.set()
            await asyncio.wait({turn})
    assert len(tries) == 2 and len(sender.sent) == 1, "the card, and nothing about it"
    swept = write == "lands" or (kind == "channel" and graph is not None)
    assert await row(sessions, asked) == (CARD if swept else OWED)

    await end(teams)
    later = FakeSender()
    successor = app(sessions, later, reader=graph and await _finds_the_card(sessions))
    await successor._recover()
    await rounds(successor, 2)
    if swept:
        assert [(said.id, shown_text(said)) for said in later.activities] == [
            ("m-1", INTERRUPTED_NOTICE)
        ]
    else:
        assert texts(later) == [FAILED_NOTICE]
    assert scripted.seen == [] and await _intents(sessions) == 1
    assert await row(sessions, asked) == (CARD if swept else TOLD)


async def test_a_card_that_the_next_process_closed_is_not_told_about_too(
    sessions: Sessions, scripted: Turns
) -> None:
    """Its id was stored and the answer to that lost, with this process. Nobody finds a group
    chat's card but by its id, so the next process had it, and has closed the card."""
    record, later, closed = app_module.record_turn_card_message, FakeSender(), list[int]()

    async def records(session: AsyncSession, **given: Any) -> bool:
        if closed:
            return await record(session, **given)
        closed.append(1)
        assert await record(session, **given)
        await session.commit()
        await end(teams)
        await app(sessions, later)._recover()
        teams.runtime.heartbeat.lost.set()
        raise LOST

    sender = FakeSender()
    teams, asked = app(sessions, sender), ask(kind="group", thread=GROUP_CHAT_ID)
    with patch.object(app_module, "record_turn_card_message", records):
        await teams._admit(asked)
        await settle(teams)
    await teams.drain(timeout=0.0)
    await rounds(app(sessions, later), 2)

    assert [(said.id, shown_text(said)) for said in later.activities] == [
        ("m-1", INTERRUPTED_NOTICE)
    ]
    assert await row(sessions, asked) == CARD and len(sender.sent) == 1


async def _finds_the_card(sessions: Sessions) -> ThreadReader:
    """Graph, which lists a channel thread's card with the key of its Stop button."""
    async with sessions.begin() as session:
        key = (await session.execute(text("SELECT id FROM turn_card_intents"))).scalar_one().hex
        await record_teams_installation(
            session, tenant_id=TENANT, team_id="19:team@thread.tacv2", group_id="g-1", name="Team"
        )

    async def token() -> str:
        return "graph-token"

    async def no_lookup(_: str) -> str | None:
        raise AssertionError("the installation names the group")

    def replies(_: Request) -> Response:
        card = {
            "id": "m-1",
            "body": {"contentType": "html", "content": ""},
            "from": {"application": {"id": BOT_CLIENT_ID}},
            "attachments": [{"contentType": "card", "content": f'{{"turn": "{key}"}}'}],
        }
        return Response(200, json={"value": [card]})

    graph = GraphClient(AsyncClient(transport=MockTransport(replies)), token)
    return ThreadReader(graph, TeamGroups(no_lookup), bot_app_id=BOT_CLIENT_ID)


@pytest.mark.parametrize(
    ("at", "how"),
    [
        ("post", "ignores its cancel"),
        ("post", "drain given up"),
        ("post", "drain given up twenty times"),
        ("commit", "drain given up"),
    ],
)
async def test_a_turn_that_outlives_the_stop_is_recorded_before_it_ends(
    sessions: Sessions, scripted: Turns, at: str, how: str
) -> None:
    """Decided for a card that is not up. The turn comes too late to record that itself."""
    hangs, over = asyncio.Event(), asyncio.Event()

    async def gate(*_: Any) -> None:
        hangs.set()
        while not over.is_set():
            with contextlib.suppress(asyncio.CancelledError):
                await over.wait()
        raise asyncio.CancelledError

    sender = GatedSender(gate=gate)
    teams, asked = app(sessions, sender), ask()
    with (
        _commit(teams, True, hangs=hangs) if at == "commit" else contextlib.nullcontext(),
        patch.object(app_module, "CANCEL_JOIN_S", 0.05),
        patch.object(app_module, "REACTIONS_CLOSE_S", 0.2),
    ):
        turn = teams.spawn(teams._admit(asked), name="teams.turn")
        async with hang_limit("the hand-over"):
            await hangs.wait()
        try:
            if how == "ignores its cancel":
                await teams.drain(timeout=0)
            else:
                drain = asyncio.ensure_future(teams.drain(timeout=60))
                await asyncio.sleep(0)
                for _ in range(20 if "twenty" in how else 1):  # also while it already closes
                    drain.cancel()
                    await asyncio.sleep(0)
                async with hang_limit("the drain"):
                    await asyncio.wait({drain})
                assert drain.cancelled()
            assert turn.done() == (at == "commit"), "a turn in its post outlives every cancel"
            assert await row(sessions, asked) == OWED
            assert teams._pass.closed and not teams._messages.held._tokens
        finally:  # also when this fails, or nothing would end the turn
            over.set()
            turn.cancel()
            await asyncio.wait({turn})
    assert sender.sent == [] and await row(sessions, asked) == OWED

    await end(teams)
    told = FakeSender()
    await rounds(app(sessions, told), 2)
    assert texts(told) == [FAILED_NOTICE] and await row(sessions, asked) == TOLD


async def test_a_stop_that_is_given_up_cuts_the_turns_first(
    sessions: Sessions, scripted: Turns
) -> None:
    """Teams takes the card only now. A turn that went on would store its id, and the next
    start would close a card whose sender is told as well."""
    posting, taken = asyncio.Event(), asyncio.Event()

    async def gate(*_: Any) -> None:
        posting.set()
        await taken.wait()

    sender = GatedSender(gate=gate)
    teams, asked = app(sessions, sender), ask(kind="group", thread=GROUP_CHAT_ID)
    turn = teams.spawn(teams._admit(asked), name="teams.turn")
    async with hang_limit("the card"):
        await posting.wait()
    drain = asyncio.ensure_future(teams.drain(timeout=60))
    await asyncio.sleep(0)
    drain.cancel()
    await asyncio.sleep(0)
    taken.set()
    async with hang_limit("the drain"):
        await asyncio.wait({drain, turn})
    assert await row(sessions, asked) == OWED

    await end(teams)
    later = FakeSender()
    successor = app(sessions, later)
    await successor._recover()
    await rounds(successor, 2)
    assert texts(later) == [FAILED_NOTICE] and await row(sessions, asked) == TOLD


async def test_a_stop_given_up_as_a_turns_own_wait_runs_out_still_cuts_the_turn(
    sessions: Sessions,
) -> None:
    """A wait inside a turn that runs out cancels the turn for a moment, and takes that back.
    The stop must not take it for a cancel of its own."""
    teams, loop, waits = app(sessions), asyncio.get_running_loop(), asyncio.Event()
    limit = asyncio.timeout(None)

    async def turn() -> None:
        with contextlib.suppress(TimeoutError):
            async with limit:
                waits.set()
                await asyncio.Event().wait()
        await over.wait()  # the turn goes on after its wait

    over, seen = asyncio.Event(), list[int]()
    task = teams.spawn(turn(), name="teams.turn")
    await waits.wait()
    drain = asyncio.ensure_future(teams.drain(timeout=60))
    await asyncio.sleep(0)
    loop.call_soon(drain.cancel)
    limit.reschedule(loop.time() - 1)  # runs out in the same step, after the drain's cancel
    loop.call_soon(lambda: seen.append(task.cancelling()))
    async with hang_limit("the drain"):
        await asyncio.wait({drain})
    assert seen == [1], "the turn's own wait had cancelled it, before the stop did"
    await asyncio.sleep(0)
    still_runs = not task.done()
    over.set()
    await asyncio.wait({task})
    assert not still_runs and task.cancelled()
    await end(teams)


async def test_a_turn_that_the_stop_has_cancelled_is_not_cancelled_again(
    sessions: Sessions,
) -> None:
    """A second cancel would cut what the turn still records. A control against the base."""
    teams, over, cuts = app(sessions), asyncio.Event(), list[int]()

    async def turn() -> None:
        while not over.is_set():
            try:
                await over.wait()
            except asyncio.CancelledError:
                cuts.append(1)

    task = teams.spawn(turn(), name="teams.turn")
    await asyncio.sleep(0)
    with patch.object(app_module, "CANCEL_JOIN_S", 0.05):
        await teams.drain(timeout=0.0)
    await asyncio.sleep(0)
    still_runs = not task.done()
    over.set()
    await asyncio.wait({task})
    assert still_runs and cuts == [1]
    await end(teams)


async def test_a_failure_still_being_recorded_is_recorded_before_the_stop_ends(
    sessions: Sessions, scripted: Turns
) -> None:
    sender, hangs = FakeSender(refuse_on={0}), asyncio.Event()
    teams, asked, real = app(sessions, sender), ask(), endings.live_failure

    async def records(*args: Any, **given: Any) -> Any:
        if not hangs.is_set():
            hangs.set()
            await asyncio.Event().wait()
        return await real(*args, **given)

    with (
        patch.object(endings, "live_failure", records),
        patch.object(app_module, "PASS_CLOSE_S", 2.0),  # the cut comes 1.5 s before its end
    ):
        teams.spawn(teams._admit(asked), name="teams.turn")
        async with hang_limit("the record"):
            await hangs.wait()
        drain = asyncio.ensure_future(teams.drain(timeout=0))
        await asyncio.sleep(0)
        drain.cancel()
        await asyncio.wait({drain})
    assert texts(sender)[1:] == [app_module._FAILED] and await row(sessions, asked) == TOLD


async def test_an_error_after_the_card_is_recorded_is_the_cards(
    sessions: Sessions, scripted: Turns
) -> None:
    sender = FakeSender()
    teams, asked = app(sessions, sender), ask()

    async def fails(_: str) -> None:
        raise LOST

    scripted.script = fails
    await teams._admit(asked)
    await settle(teams)
    await rounds(teams, 2)
    assert len([activity for activity in sender.activities if activity.id is None]) == 1
    assert await row(sessions, asked) == CARD
    idle(teams)


async def test_a_reply_that_breaks_costs_the_follow_ups_nothing(
    sessions: Sessions, scripted: Turns
) -> None:
    """Queued behind it, each runs; when the chat itself breaks, each is told once."""
    sender = FakeSender()
    teams, one = app(sessions, sender), ask("alpha", 1)
    other = ask("beta", 2, user=OTHER_AAD_OBJECT_ID)
    over = await _busy(teams, scripted, one, other)
    with patch.object(TeamsApp, "_run_row_turn", AsyncMock(side_effect=Broken)):
        over.set()

        async def told() -> bool:
            return [await row(sessions, item) for item in (one, other)] == [TOLD, TOLD]

        await until(told, "the leavings")
    assert texts(sender).count(app_module._FAILED) == 2


async def test_a_read_that_fails_gives_the_turn_to_the_pass(
    sessions: Sessions, scripted: Turns
) -> None:
    sender = FakeSender()
    teams, asked = app(sessions, sender), ask("alpha")
    with patch.object(TeamsAdmissions, "still_mine", AsyncMock(side_effect=LOST)):
        await teams._admit(asked)
        await settle(teams)
    assert texts(sender) == [] and await row(sessions, asked) == WAITING
    await rounds(teams)
    assert scripted.given("alpha") == [["alpha"]]
    idle(teams)


@pytest.mark.parametrize("when", ["before the write", "after it"])
async def test_a_stop_under_the_decisions_lock_starts_no_turn(
    sessions: Sessions, scripted: Turns, when: str
) -> None:
    sender = FakeSender()
    teams, asked, create = app(sessions, sender), ask("alpha"), TeamsApp._create_intent
    decide, undecided = app_module.decide_at_card, list[set[Any]]()

    def stop() -> None:
        teams.taking_over_ended = True  # the signal, and the rest in the loop's next step
        asyncio.get_running_loop().call_soon(teams.begin_stop, time.monotonic())

    async def created(self: TeamsApp, *args: Any) -> Any:
        intent = await create(self, *args)
        if when == "before the write":
            stop()
        return intent

    async def decided(*args: Any, **given: Any) -> Any:
        undecided.append(left := await decide(*args, **given))
        if when == "after it":
            stop()
            await asyncio.sleep(0)
        return left

    with (
        patch.object(TeamsApp, "_create_intent", created),
        patch.object(app_module, "decide_at_card", decided),
    ):
        await teams._admit(asked)
        await settle(teams)
    key = teams._admissions.key_of(asked)
    assert undecided == [{key} if when == "before the write" else set()]
    assert scripted.seen == [] and await _intents(sessions) == 0
    assert await row(sessions, asked) == WAITING
    assert texts(sender) == [HOLDING]


async def test_a_composed_turn_has_each_messages_own_arrival() -> None:
    one, two, three = ask("alpha"), ask("beta", user=OTHER_AAD_OBJECT_ID), ask("gamma")
    button = dataclasses.replace(ask("go"), handover_agent_id="agent_x")
    queued = [Arrival(inbound, {"text": inbound.text}) for inbound in (one, two, button, three)]
    groups = app_module._arrivals_by_author(queued)
    assert [[queued.index(item) for item in group] for group in groups] == [[0], [1], [2], [3]]
    assert all(item is queued[queued.index(item)] for group in groups for item in group)
