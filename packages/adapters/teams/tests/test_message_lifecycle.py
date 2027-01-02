"""With `teams_message_lifecycle` on, every admitted channel message has one owner and one end.

From the claim to the end without a turn. Each app is a process of its own (`message_rows`).
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import functools
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from daimon.adapters.teams import app as app_module
from daimon.adapters.teams.admissions import HOLDING, NOT_HELD, TeamsAdmissions
from daimon.adapters.teams.app import TeamsApp
from daimon.adapters.teams.identity import DENIED, GraphSource, Refusal, TeamsInbound
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.stores.teams_message_admissions import Claim
from daimon.core.turn.notices import FAILED_NOTICE, REFUSED_NOTICE
from daimon.core.turn.protection import ProtectionState
from daimon.testing.db import db_committing_engine as db_committing_engine
from daimon.testing.db import db_committing_pool as db_committing_pool
from daimon.testing.hang_limit import hang_limit
from httpx import HTTPStatusError, Request, Response
from microsoft_teams.api import MessageActivityInput
from sqlalchemy.exc import OperationalError, SQLAlchemyError
from sqlalchemy.ext.asyncio import async_sessionmaker

from .conftest import (
    CHANNEL_ID,
    ENTRA_TENANT_ID,
    OTHER_AAD_OBJECT_ID,
    SERVICE_URL,
    THREAD_ID,
    FakeSender,
    make_channel_activity,
    patched_turns,
)
from .message_rows import (
    TENANT,
    GatedSender,
    Row,
    Sessions,
    app,
    ask,
    change,
    end,
    idle,
    left_by,
    message,
    private,
    rounds,
    row,
    rows,
    settle,
    texts,
    until,
)
from .message_rows import (
    sessions as sessions,
)

WAITING = Row(None, False, True)
REFUSED = Row("refused", True, False)
LOST = OperationalError("COMMIT", {}, Exception("connection lost"))


@pytest.fixture
def turns() -> Iterator[list[dict[str, Any]]]:
    with patched_turns() as seen:
        yield seen


@pytest.fixture
def workflows() -> Iterator[list[str]]:
    """Which workflow checks ran, in order; no workflow takes a message."""
    seen: list[str] = []

    async def check(name: str, *_: object, **_kw: object) -> bool:
        seen.append(name)
        return False

    with (
        patch.object(app_module.workflow_asks, "claim_inbound", functools.partial(check, "ask")),
        patch.object(
            app_module.workflow_cards, "claim_mention", functools.partial(check, "mention")
        ),
    ):
        yield seen


def _words(turns: list[dict[str, Any]], *words: str) -> list[list[str]]:
    """Which of `words` each turn was given."""
    return [[word for word in words if word in str(turn["user_message"])] for turn in turns]


@contextlib.contextmanager
def _typed_names(on: bool | None) -> Iterator[None]:
    with patch.object(TeamsApp, "_typed_names_on", AsyncMock(return_value=on)):
        yield


@contextlib.contextmanager
def _policy(state: ProtectionState) -> Iterator[None]:
    answer = AsyncMock(return_value=state)
    with patch.object(app_module, "protection_state", answer):  # patch-ok: it changes meanwhile
        yield


def _graph(teams: TeamsApp, *parsed: TeamsInbound) -> Any:
    """Read `parsed` back through the restart's catch-up."""
    source = GraphSource(
        kind="channel", channel_id=CHANNEL_ID, bot_name="daimon", service_url=SERVICE_URL
    )
    by_id = {item.activity_id: item for item in parsed}
    teams._parse_graph = lambda found, *_, **__: by_id[found]  # type: ignore[method-assign, assignment]
    return teams.catch_up_graph_messages(source, list(by_id))  # type: ignore[arg-type]


# --- claim and route ---


async def test_token_before_claim(sessions: Sessions, turns: list[dict[str, Any]]) -> None:
    """A round of the pass right after the claim's commit finds the message held."""
    teams, asked = app(sessions), ask()
    claim = TeamsAdmissions.claim

    async def claimed(self: TeamsAdmissions, inbound: TeamsInbound, **given: Any) -> Claim:
        answer = await claim(self, inbound, **given)
        await teams._run_pass()
        assert teams._replays == {}, "the pass must not run it beside its handler"
        return answer

    with patch.object(TeamsAdmissions, "claim", claimed):
        await teams._admit(asked)
    await settle(teams)

    assert len(turns) == 1
    assert await row(sessions, asked) == Row("card", False, False)
    idle(teams)


async def test_duplicate_keeps_the_first_token(
    sessions: Sessions, turns: list[dict[str, Any]]
) -> None:
    teams, asked = app(sessions), ask()
    key = teams._admissions.key_of(asked)
    held: list[bool] = []

    async def still_mine(self: TeamsAdmissions, items: Any) -> Any:
        await teams._admit(asked)  # the same message, delivered again meanwhile
        held.append(teams._messages.held.held(key))
        return {key}

    with patch.object(TeamsAdmissions, "still_mine", still_mine):
        await teams._admit(asked)
    await settle(teams)

    assert held == [True]
    assert len(turns) == 1
    idle(teams)


@pytest.mark.parametrize("way", ["live", "catch-up"])
@pytest.mark.parametrize(
    "left", ["mine", "dead-writer", "dead-reader", "told-failed", "card", "receipt"]
)
async def test_no_workflow_for_a_row(
    sessions: Sessions, workflows: list[str], turns: list[dict[str, Any]], left: str, way: str
) -> None:
    teams, asked = app(sessions), ask()
    if left == "mine":
        assert await teams._admissions.claim(asked, now=datetime.now(UTC)) == Claim.ROW
    elif left == "receipt":
        await teams._handled(asked)
    else:
        await left_by(sessions, asked, mode="reader" if left == "dead-reader" else "writer")
        if left in ("told-failed", "card"):
            ending = "failed" if left == "told-failed" else "card"
            done = f"handled = true, ending = '{ending}', shown_at = now(), message = NULL"
            await change(sessions, done, asked)
    before = await row(sessions, asked)

    with patch.object(TeamsAdmissions, "claim", AsyncMock(side_effect=AssertionError)):
        await (teams._answer_or_admit(asked) if way == "live" else _graph(teams, asked))
    await settle(teams)

    assert workflows == [] and turns == []
    assert await row(sessions, asked) == before


@pytest.mark.parametrize("way", ["live", "catch-up"])
async def test_workflow_goes_first(
    sessions: Sessions, turns: list[dict[str, Any]], way: str
) -> None:
    teams, asked, calls = app(sessions), ask(), list[str]()

    async def no_ask(*_: object, **_kw: object) -> bool:
        calls.append("ask")
        return False

    async def starts(*_: object) -> bool:
        calls.append("mention")
        assert await row(sessions, asked) is None, "nothing is claimed before the workflow's check"
        return True

    with (
        patch.object(app_module.workflow_asks, "claim_inbound", no_ask),
        patch.object(app_module.workflow_cards, "listens_for", AsyncMock(return_value=True)),
        patch.object(app_module.workflow_cards, "claim_mention", starts),
    ):
        await (teams._answer_or_admit(asked) if way == "live" else _graph(teams, asked))
        await settle(teams)
        await (teams._answer_or_admit(asked) if way == "live" else _graph(teams, asked))

    assert calls == ["ask", "mention"], "and the receipt stops the second delivery"
    assert turns == []
    assert await row(sessions, asked) == Row("handled", False, False)


async def test_replay_asks_no_workflow(
    sessions: Sessions, workflows: list[str], turns: list[dict[str, Any]]
) -> None:
    """The pass runs a dead writer's row, the reclaim a dead reader's."""
    written, read = ask("alpha"), ask("beta", thread=f"{CHANNEL_ID};messageid=2")
    await left_by(sessions, written)
    await left_by(sessions, read, mode="reader")
    teams = app(sessions)

    await rounds(teams)
    await teams._reclaim()
    await settle(teams)

    assert workflows == []
    assert sorted(_words(turns, "alpha", "beta")) == [["alpha"], ["beta"]]
    idle(teams)


@pytest.mark.parametrize("how", ["raises", "hangs"])
async def test_row_read_fails(
    sessions: Sessions,
    workflows: list[str],
    turns: list[dict[str, Any]],
    how: str,
) -> None:
    teams = app(sessions)

    async def exists(*_: object) -> bool:
        if how == "hangs":
            await asyncio.Event().wait()
        raise LOST

    found: list[bool | None] = []
    with patch.object(TeamsAdmissions, "exists", exists):
        with patch.object(app_module, "CALL_S", 0.01 if how == "hangs" else 5.0):
            found.append(await teams._has_row(ask()))
        with patch.object(TeamsApp, "_has_row", AsyncMock(return_value=found[0])):
            await teams._answer_or_admit(ask())
    assert found == [None]
    await settle(teams)

    assert workflows == ["ask", "mention"]
    assert len(turns) == 1


async def test_reader_does_not_look(
    sessions: Sessions, workflows: list[str], turns: list[dict[str, Any]]
) -> None:
    teams = app(sessions, writes=False)
    with patch.object(TeamsAdmissions, "exists", AsyncMock(side_effect=AssertionError)):
        await teams._answer_or_admit(ask())
        await settle(teams)

    assert workflows == ["ask", "mention"]
    assert len(turns) == 1


async def test_stored_words_win(sessions: Sessions, turns: list[dict[str, Any]]) -> None:
    """A second delivery never answers a dead reader's message: the reclaim does, with the
    words, the age and the body that were stored."""
    threads = [f"{CHANNEL_ID};messageid={n}" for n in range(3)]
    fresh, old, unreadable = (ask("alpha", thread=thread) for thread in threads)
    await left_by(sessions, fresh, old, unreadable, mode="reader")
    await change(sessions, "created_at = now() - interval '11 minutes'", old)
    await change(sessions, """message = '{"kind": "channel", "is_targeted": false}'""", unreadable)
    sender = FakeSender()
    teams = app(sessions, sender)

    for inbound in (fresh, old, unreadable):
        await teams._admit(dataclasses.replace(inbound, text="beta"))
    assert turns == []
    await teams._reclaim()
    await settle(teams)
    await rounds(teams, 2)

    assert _words(turns, "alpha", "beta") == [["alpha"]]
    assert [t for t in texts(sender) if t in (NOT_HELD, FAILED_NOTICE)] == [FAILED_NOTICE] * 2
    idle(teams)


@pytest.mark.parametrize("how", ["raises", "hangs", "cancelled"])
async def test_grip_survives_nothing(sessions: Sessions, how: str) -> None:
    teams, asked = app(sessions), ask()
    entered = asyncio.Event()

    async def claim(*_: object, **__: object) -> Claim:
        entered.set()
        if how == "raises":
            raise LOST
        await asyncio.Event().wait()
        raise AssertionError

    with (
        patch.object(app_module, "CALL_S", 5.0 if how == "cancelled" else 0.05),
        patch.object(TeamsAdmissions, "claim", claim),
        patch.object(TeamsAdmissions, "standing_of", AsyncMock(return_value="none")),
    ):
        for handles in (lambda: teams._admit(asked), lambda: _graph(teams, ask(), ask())):
            entered.clear()
            task = asyncio.ensure_future(handles())
            async with hang_limit("the claim"):
                await entered.wait()
                if how == "cancelled":
                    task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            assert dict(teams._messages.held._tokens) == {}
    assert teams._replays == {}


async def test_a_spawn_that_fails_gives_back_what_it_was_to_run(
    sessions: Sessions, turns: list[dict[str, Any]]
) -> None:
    """The second of three replays cannot start: the next round answers it and the third."""
    asked = [ask(f"w{n}", n, thread=f"{CHANNEL_ID};messageid={n}") for n in range(3)]
    teams, spawn, started = app(sessions), TeamsApp.spawn, list[str]()

    def fails(self: TeamsApp, coro: Any, *, name: str) -> Any:
        if name == "teams.replay":
            started.append(name)
            if len(started) == 2:
                coro.close()
                raise RuntimeError("no task")
        return spawn(self, coro, name=name)

    with patch.object(TeamsApp, "spawn", fails), pytest.raises(RuntimeError):
        await _graph(teams, *asked)
    await settle(teams)
    assert _words(turns, "w0", "w1", "w2") == [["w0"]]

    await rounds(teams)
    assert sorted(_words(turns, "w0", "w1", "w2")) == [["w0"], ["w1"], ["w2"]]
    idle(teams)


async def test_catch_up_keeps_order(sessions: Sessions, turns: list[dict[str, Any]]) -> None:
    teams = app(sessions)
    await _graph(teams, ask("alpha", -2), ask("beta", -1, user=OTHER_AAD_OBJECT_ID))
    await settle(teams)
    assert _words(turns, "alpha", "beta") == [["alpha"], ["beta"]]
    idle(teams)


async def test_a_handler_past_the_intake_holds_its_message(
    sessions: Sessions, workflows: list[str], turns: list[dict[str, Any]]
) -> None:
    """It passed the draining check before the stop: the workflow gates still run, as their
    answer has no other way back, and then the message waits for the next process."""
    sender = FakeSender()
    teams, asked, exists = app(sessions, sender), ask(), TeamsAdmissions.exists

    async def stop(self: TeamsAdmissions, inbound: TeamsInbound) -> bool:
        teams.begin_stop(0.0)
        return await exists(self, inbound)

    teams._recovery = sweep = asyncio.ensure_future(asyncio.Event().wait())  # type: ignore[assignment]
    with patch.object(TeamsAdmissions, "exists", stop):
        async with hang_limit("the message to be held while the start-up sweep still runs"):
            await teams._answer_or_admit(asked)
    sweep.cancel()
    await settle(teams)
    assert workflows == ["ask", "mention"]
    assert turns == [] and texts(sender) == [HOLDING]
    assert await row(sessions, asked) == WAITING

    await end(teams)
    successor = app(sessions)
    await rounds(successor, 2)
    assert len(turns) == 1


async def test_a_command_waiting_for_the_boot_sweep_is_held_at_a_stop(sessions: Sessions) -> None:
    sender, runs, swept = FakeSender(), list[str](), asyncio.Event()

    async def new(*_: object, **__: object) -> None:
        runs.append("new")

    teams = app(sessions, sender, commands={"new": new})
    teams._recovery = asyncio.ensure_future(swept.wait())  # type: ignore[assignment]
    asked = ask("new", kind="group", thread="19:g@thread.v2")
    handling = asyncio.ensure_future(teams._admit(asked))

    async def claimed() -> bool:
        return await row(sessions, asked) is not None

    await until(claimed, "the claim")
    teams.begin_stop(0.0)
    swept.set()
    await handling

    assert runs == [] and texts(sender) == [HOLDING]
    assert await row(sessions, asked) == WAITING


async def test_mine_is_not_proof(sessions: Sessions, turns: list[dict[str, Any]]) -> None:
    """A duplicate's claim fails before it writes, and the row it then finds is another
    task's of this process."""
    teams, asked = app(sessions), ask()
    claim, calls = TeamsAdmissions.claim, list[str]()

    async def claimed(self: TeamsAdmissions, inbound: TeamsInbound, **given: Any) -> Claim:
        calls.append("claim")
        if len(calls) == 2:
            raise LOST
        answer = await claim(self, inbound, **given)
        await teams._admit(asked)
        assert set(teams._processing) == set() and turns == [], "the duplicate starts nothing"
        return answer

    with patch.object(TeamsAdmissions, "claim", claimed):
        await teams._admit(asked)
    await settle(teams)
    assert calls == ["claim", "claim"]
    assert len(turns) == 1


@pytest.mark.parametrize(
    ("left", "policy", "said", "answers"),
    [
        ("mine", "readable", [], 1),
        ("other", "readable", [], 0),
        ("none", "readable", [], 1),
        ("unread", "readable", [FAILED_NOTICE], 1),
        ("unread", "unreadable", [], 1),
    ],
)
async def test_lost_claim_reply(
    sessions: Sessions,
    turns: list[dict[str, Any]],
    left: str,
    policy: str,
    said: list[str],
    answers: int,
) -> None:
    sender, claim, calls = FakeSender(), TeamsAdmissions.claim, list[int]()
    teams, asked = app(sessions, sender), ask()

    async def claimed(self: TeamsAdmissions, inbound: TeamsInbound, **given: Any) -> Claim:
        calls.append(1)
        if len(calls) == 1:
            if left == "other":
                await left_by(sessions, inbound, alive=True)
            elif left != "none":
                await claim(self, inbound, **given)
            raise LOST
        return await claim(self, inbound, **given)

    unread = patch.object(TeamsAdmissions, "standing_of", AsyncMock(side_effect=LOST))
    state = ProtectionState.UNKNOWN if policy == "unreadable" else None
    with (
        patch.object(TeamsAdmissions, "claim", claimed),
        unread if left == "unread" else contextlib.nullcontext(),
        contextlib.nullcontext() if state is None else _policy(state),
    ):
        await teams._admit(asked)
        await settle(teams)
    assert texts(sender)[: len(said)] == said
    assert len(turns) == (1 if left == "none" else 0)

    await rounds(teams, 2)
    assert len(turns) == answers
    idle(teams)


async def test_a_lost_claim_of_a_typed_name_says_nothing_while_names_are_off(
    sessions: Sessions,
) -> None:
    """A root post that only typed the name asked nothing then."""
    sender = FakeSender()
    teams = app(sessions, sender)
    failing = (
        patch.object(TeamsAdmissions, "claim", AsyncMock(side_effect=LOST)),
        patch.object(TeamsAdmissions, "standing_of", AsyncMock(side_effect=LOST)),
    )
    for on, said in ((False, []), (None, []), (True, [FAILED_NOTICE])):
        with failing[0], failing[1], _typed_names(on):
            await teams._admit(ask("@daimon hi", by_name=True))
        assert texts(sender) == said


async def test_no_organisation_at_all(db_clean: None, db_committing_engine: Any) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    sender = FakeSender()
    teams = app(sessions, sender)
    await teams._admit(ask())
    assert texts(sender) == [DENIED] and private(sender.activities[0])

    with patch.object(app_module, "live_tenant_id", AsyncMock(side_effect=LOST)):
        await teams._admit(ask())
    assert texts(sender) == [DENIED, app_module._FAILED]
    assert await rows(sessions) == {}
    idle(teams)


@pytest.mark.parametrize("second", ["row", "no", "raises", "raises, unread", "row, then a stop"])
async def test_rowless_becomes_a_row(
    db_clean: None, db_committing_engine: Any, turns: list[dict[str, Any]], second: str
) -> None:
    """The organisation is recorded while its first message waits."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    sender = FakeSender(refuse_on={0})
    teams, asked, claim = app(sessions, sender), ask(), TeamsAdmissions.claim
    calls: list[int] = []

    async def claimed(self: TeamsAdmissions, inbound: TeamsInbound, **given: Any) -> Claim:
        calls.append(1)
        if len(calls) > 1 and second == "no":
            return Claim.NO
        if len(calls) > 1 and second.startswith("raises"):
            raise LOST
        answer = await claim(self, inbound, **given)
        if len(calls) > 1 and second == "row, then a stop":
            teams.begin_stop(0.0)
        return answer

    async def recorded() -> None:
        await provision_tenant(sessions, platform="teams", workspace_id=ENTRA_TENANT_ID)

    teams._recovery = asyncio.ensure_future(asyncio.sleep(0))
    intake = TeamsApp._intake

    async def later(self: TeamsApp, inbound: TeamsInbound, **given: Any) -> None:
        await recorded()
        await intake(self, inbound, **given)

    with (
        patch.object(TeamsAdmissions, "claim", claimed),
        patch.object(
            TeamsAdmissions,
            "standing_of",
            AsyncMock(return_value="other", side_effect=LOST if "unread" in second else None),
        ),
        patch.object(TeamsApp, "_intake", later),
    ):
        await teams._admit(asked)
        await settle(teams)
    if second == "row":  # the card's post is refused, and that is told once
        assert len(texts(sender)) == 2 and texts(sender)[1] == app_module._FAILED
        assert await row(sessions, asked) == Row("failed", True, False)
    elif second == "row, then a stop":  # held like any other row, not told that it failed
        assert texts(sender) == [HOLDING] and await row(sessions, asked) == WAITING
    else:
        assert texts(sender) == [] and turns == []
    idle(teams)


# --- ends without a turn ---


async def test_a_protected_place_ends_in_silence(sessions: Sessions) -> None:
    sender = FakeSender()
    teams, asked = app(sessions, sender), ask()
    with _policy(ProtectionState.PROTECTED):
        await teams._admit(asked)
    assert texts(sender) == []
    assert await row(sessions, asked) == REFUSED


async def test_an_unreadable_policy_leaves_the_message_to_the_pass(
    sessions: Sessions, turns: list[dict[str, Any]]
) -> None:
    sender = FakeSender()
    teams, asked = app(sessions, sender), ask()
    with _policy(ProtectionState.UNKNOWN):
        await teams._admit(asked)
        await rounds(teams)
        assert texts(sender) == [] and await row(sessions, asked) == WAITING
    await rounds(teams)
    assert len(turns) == 1


@pytest.mark.parametrize("on", [False, None])
async def test_a_typed_name_that_asks_nothing_or_cannot_be_judged(
    sessions: Sessions, turns: list[dict[str, Any]], on: bool | None
) -> None:
    sender = FakeSender()
    teams, asked = app(sessions, sender), ask("@daimon hi", by_name=True, unprompted=True)
    with _typed_names(on):
        await teams._admit(asked)
        await settle(teams)
    assert texts(sender) == [] and turns == []
    assert await row(sessions, asked) == (REFUSED if on is False else WAITING)

    with _typed_names(True):
        await rounds(teams)
    assert len(turns) == (0 if on is False else 1)


async def test_an_archived_organisation_is_denied_and_a_replay_waits_for_it(
    sessions: Sessions,
) -> None:
    sender = FakeSender()
    teams, asked, replayed = app(sessions, sender), ask(), ask()
    await left_by(sessions, replayed)
    with patch.object(app_module, "live_tenant_id", AsyncMock(return_value=None)):
        await teams._admit(asked)
        await rounds(teams)
    assert texts(sender) == [DENIED] and private(sender.activities[0])
    assert await row(sessions, asked) == REFUSED
    assert await row(sessions, replayed) == WAITING


GROUP = "19:g@thread.v2"


def _command(words: str = "new", **given: Any) -> TeamsInbound:
    return ask(words, kind="group", thread=GROUP, **given)


async def test_a_command_is_decided_before_it_runs_and_its_error_is_told_once(
    sessions: Sessions,
) -> None:
    sender, asked, states = FakeSender(), _command(), list[Row | None]()

    async def new(*_: object, **__: object) -> None:
        states.append(await row(sessions, asked))
        raise SQLAlchemyError("broken")

    teams = app(sessions, sender, commands={"new": new})
    await teams._admit(asked)
    await rounds(teams, 2)

    assert states == [REFUSED]
    assert texts(sender) == [app_module._FAILED] and private(sender.activities[0])
    idle(teams)


async def test_a_cancelled_command_stays_silent(sessions: Sessions) -> None:
    sender, started, asked = FakeSender(), asyncio.Event(), _command()

    async def new(*_: object, **__: object) -> None:
        started.set()
        await asyncio.Event().wait()

    teams = app(sessions, sender, commands={"new": new})
    handling = asyncio.ensure_future(teams._admit(asked))
    await started.wait()
    handling.cancel()
    await asyncio.wait({handling})
    await rounds(teams, 2)
    assert texts(sender) == [] and await row(sessions, asked) == REFUSED


@pytest.mark.parametrize("written", [True, False])
async def test_command_runs_only_when_won(sessions: Sessions, written: bool) -> None:
    runs: list[str] = []

    async def new(*_: object, **__: object) -> None:
        runs.append("new")

    teams, asked, real = app(sessions, commands={"new": new}), _command(), app_module.end

    async def lost(*args: Any, **given: Any) -> Any:
        if written:
            await real(*args, **given)
        raise LOST

    with patch.object(app_module, "end", lost):
        await teams._admit(asked)
    assert runs == []
    assert await row(sessions, asked) == (REFUSED if written else WAITING)
    await rounds(teams, 2)
    assert runs == ([] if written else ["new"])


@pytest.mark.parametrize("when", ["before", "under-the-lock"])
async def test_a_command_is_not_decided_once_a_stop_began(sessions: Sessions, when: str) -> None:
    """Neither when the stop comes during the last reads, nor while the write waits."""
    sender, runs, asked = FakeSender(), list[str](), _command()

    async def new(*_: object, **__: object) -> None:
        runs.append("new")

    teams, real, find = app(sessions, sender, commands={"new": new}), app_module.end, AsyncMock()
    find.side_effect = app_module.live_tenant_id

    async def found(*args: Any) -> Any:
        if when == "before":
            teams.taking_over_ended = True
        return TENANT

    async def ending(*args: Any, **given: Any) -> Any:
        live = given["live"]
        assert live()
        teams.taking_over_ended = True  # the signal, in the step before the write
        return await real(*args, **given)

    with (
        patch.object(app_module, "live_tenant_id", found),
        patch.object(app_module, "end", ending if when != "before" else real),
    ):
        await teams._admit(asked)
    assert runs == [] and await row(sessions, asked) == WAITING
    assert texts(sender) == [HOLDING]


@pytest.mark.parametrize("targeted", [False, True])
async def test_new_acts_once(sessions: Sessions, targeted: bool) -> None:
    """Teams refuses to show the answer to one person: it is posted openly, without a second
    run, and never when only the bot could see the command."""
    runs: list[str] = []

    async def new(context: Any) -> None:
        runs.append("new")
        await context.send(app_module.notice_card("A fresh start.", error=False))

    sender = FakeSender(refuse_on={0}, refuse_status=400)
    teams, asked = app(sessions, sender, commands={"new": new}), _command(is_targeted=targeted)
    await teams._admit(asked)
    await rounds(teams, 2)

    assert runs == ["new"]
    assert private(sender.activities[0])
    assert texts(sender) == ["A fresh start."] * (1 if targeted else 2)
    if not targeted:
        [_, shown] = sender.activities
        assert not private(shown) and shown.recipient is None
    assert await row(sessions, asked) == REFUSED


@pytest.mark.parametrize("when", ["stopped", "protected"])
async def test_an_open_fallback_asks_again(sessions: Sessions, when: str) -> None:
    """Between the refused send to one person and the open one, the place became protected or
    this process gave its handlers up."""
    teams = app(sessions)

    async def refuse(conversation: str, activity: MessageActivityInput) -> None:
        if when == "stopped":
            teams._messages.revoke_handlers()
        else:
            closed.__enter__()

    closed = _policy(ProtectionState.PROTECTED)
    sender = GatedSender(refuse_on={0}, refuse_status=400, gate=refuse)
    teams._notices = sender
    try:
        assert not await teams._told(ask(), "For you.", sender_only=True)
    finally:
        if when == "protected":
            closed.__exit__(None, None, None)
    assert len(sender.sent) == 1 and private(sender.activities[0])


async def test_targeted_question_and_what_stays_unseen(sessions: Sessions) -> None:
    sender = FakeSender()
    teams, asked = app(sessions, sender), ask("what is this?", is_targeted=True)
    await teams._admit(asked)
    assert len(sender.sent) == 1 and private(sender.activities[0])
    assert await row(sessions, asked) == REFUSED

    refused = ask("what is this?", is_targeted=True)
    sender.refuse_on, sender.refuse_status = set(range(1, 99)), 400
    await teams._admit(refused)
    assert await row(sessions, refused) == Row("refused", False, True)
    await rounds(teams, 2)
    assert texts(sender)[2:] and set(texts(sender)[2:]) == {REFUSED_NOTICE}
    assert all(private(activity) for activity in sender.activities)
    await change(sessions, "pass_seen_at = now() - interval '11 minutes'", refused)
    await rounds(teams)
    assert (await row(sessions, refused) or WAITING).ending == "expired"


@pytest.mark.parametrize("replayed", [False, True])
@pytest.mark.parametrize("words", ["new", "memory forget-mine a1b2c3", "billing"])
async def test_targeted_commands_stay_strict(
    sessions: Sessions, words: str, replayed: bool
) -> None:
    sender = FakeSender(refuse_on=set(range(99)), refuse_status=400)

    async def answer(context: Any) -> None:
        await context.send(app_module.notice_card("Done.", error=False))

    commands = dict.fromkeys(("new", "memory", "billing"), answer)
    teams = app(sessions, sender, commands=commands)
    kind: Any = "channel" if words == "new" else "group"
    asked = ask(words, kind=kind, thread=THREAD_ID if words == "new" else GROUP, is_targeted=True)
    if replayed:
        await left_by(sessions, asked)
        await rounds(teams)
    else:
        await teams._admit(asked)
    await settle(teams)

    assert sender.sent and all(private(activity) for activity in sender.activities)
    assert not any("a1b2c3" in str(activity.model_dump()) for activity in sender.activities)
    assert await row(sessions, asked) == REFUSED


async def test_a_full_queue_refuses_once_and_a_failed_send_is_told_later(
    sessions: Sessions,
) -> None:
    sender = FakeSender(fail_on={1})
    teams = app(sessions, sender)
    told, untold = ask(), ask()
    with patch.object(type(teams.turn_queue), "admit", lambda *_, **__: None):
        await teams._admit(told)
        await teams._admit(untold)
    assert await row(sessions, told) == REFUSED
    assert await row(sessions, untold) == Row("refused", False, True)
    await rounds(teams, 2)
    assert texts(sender) == [app_module._SHED, app_module._SHED, REFUSED_NOTICE]
    assert await row(sessions, untold) == REFUSED
    idle(teams)


async def test_a_decision_that_fails_leaves_the_message_to_the_next_round(
    sessions: Sessions, turns: list[dict[str, Any]]
) -> None:
    sender = FakeSender()
    teams, asked = app(sessions, sender), ask()
    with (
        patch.object(type(teams.turn_queue), "admit", lambda *_, **__: None),
        patch.object(app_module, "end", AsyncMock(side_effect=LOST)),
    ):
        await teams._admit(asked)
    assert texts(sender) == [] and await row(sessions, asked) == WAITING
    await rounds(teams)
    assert len(turns) == 1


async def test_a_handlers_failure_is_told_once(sessions: Sessions) -> None:
    sender = FakeSender()
    teams, asked = app(sessions, sender), ask()
    with patch.object(app_module, "live_tenant_id", AsyncMock(side_effect=LOST)):
        await teams._admit(asked)
    await rounds(teams, 2)
    assert texts(sender) == [app_module._FAILED]
    assert await row(sessions, asked) == Row("failed", True, False)


@pytest.mark.parametrize("writes", [True, False])
async def test_a_refusal_of_a_targeted_message_is_posted_openly_only_by_a_reader(
    sessions: Sessions, writes: bool
) -> None:
    opened: list[Any] = []

    async def refuse(*_: object, **__: object) -> None:
        request = Request("POST", "https://teams.test")
        raise HTTPStatusError("no", request=request, response=Response(400, request=request))

    async def reply(activity: Any) -> None:
        opened.append(activity)

    teams = app(sessions, writes=writes)
    payload = make_channel_activity(
        targeted=True, tenant_id="00000000-0000-0000-0000-0000000000ff", channel_tenant_id=None
    )
    ctx = message(payload)
    ctx.send, ctx.reply = refuse, reply
    await teams.handle_message(ctx)
    await settle(teams)
    assert len(opened) == (0 if writes else 1)


async def test_a_refusal_after_the_handlers_were_given_up_leaves_no_receipt(
    sessions: Sessions,
) -> None:
    teams = app(sessions)
    refusal = Refusal("no")
    reply = AsyncMock()
    teams._messages.revoke_handlers()
    await teams._refuse(refusal, THREAD_ID, "a-1", "channel", reply)
    assert reply.await_count == 0 and await rows(sessions) == {}
