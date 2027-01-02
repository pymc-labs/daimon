"""A message meant for a workflow is never answered as chat, and never offered to one later.

With `teams_message_lifecycle` on: one that arrives during a stop, or is read from Graph after a
restart while nobody can tell whether it was routed or a workflow wants it, ends as failed and
its sender is asked to send it again. The workflow, its trigger and its open question are real
rows, the messages are what Bot Framework and Graph give, and reads fail or hang at the
database. A test marked as a control holds without this too.
"""

from __future__ import annotations

import contextlib
import time
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, NamedTuple, cast
from unittest.mock import AsyncMock, patch

import pytest
from daimon.adapters.teams import app as app_module
from daimon.adapters.teams.admissions import HOLDING
from daimon.adapters.teams.app import TeamsApp
from daimon.adapters.teams.identity import GraphSource, TeamsInbound, parse_inbound
from daimon.adapters.teams.message_lifecycle import CALL_S
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.stores import accounts, workflow_waits
from daimon.core.stores.tenants import get_tenant
from daimon.core.teams_graph import GraphMessage
from daimon.core.turn.notices import FAILED_NOTICE
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.db import db_committing_engine as db_committing_engine
from daimon.testing.db import db_committing_pool as db_committing_pool
from daimon.testing.factories import make_platform_principal
from daimon.testing.workflows import make_settings, make_world
from sqlalchemy import event, text
from sqlalchemy.exc import OperationalError

from .conftest import (
    AAD_OBJECT_ID,
    BOT_ACCOUNT_ID,
    BOT_CLIENT_ID,
    CHANNEL_ID,
    ENTRA_TENANT_ID,
    SERVICE_URL,
    FakeSender,
    make_channel_activity,
)
from .message_rows import (
    TENANT,
    Row,
    Sessions,
    Turns,
    app,
    end,
    idle,
    left_by,
    message,
    rounds,
    row,
    settle,
    texts,
)
from .message_rows import scripted as scripted
from .message_rows import sessions as sessions
from .test_graph_messages import CHANNEL

#: It arrives during a stop; a restart reads it back, and cannot read whether it was routed; or
#: it can. A private channel is read back by what keeps its subscription.
type Way = Literal["stop", "look fails", "read back", "private, look fails", "private, read back"]

OWED, TOLD = Row("failed", False, True), Row("failed", True, False)
ASKED_IN = f"{CHANNEL_ID};messageid=77"
LOST = OperationalError("SELECT", {}, Exception("connection lost"))
ON = {"workflows": "on", "workflow_mentions": "on", "plain_text_mentions": "on"}
UNREAD: list[Way] = ["look fails", "private, look fails"]
READ: list[Way] = ["read back", "private, read back"]
WAYS = pytest.mark.parametrize("way", ["stop", *UNREAD])
EVERY_WAY = pytest.mark.parametrize("way", ["stop", *UNREAD, *READ])
PRIVATE = CHANNEL.model_copy(update={"channel_id": CHANNEL_ID, "bot_name": "daimon"})
ROWS, QUESTIONS, TRIGGERS = "teams_message_admissions", "workflow_wait_posts", "workflow_triggers"


class Flow(NamedTuple):
    """One workflow: a mention that says "report" starts it, and a run of it waits for an
    answer in the thread `ASKED_IN`."""

    sessions: Sessions

    async def done(self) -> tuple[int, int]:
        """How many runs a mention started, and how many questions were answered."""
        async with self.sessions() as session:
            runs = "SELECT count(*) FROM workflow_runs WHERE trigger_kind = 'mention'"
            answered = "SELECT count(*) FROM workflow_waits WHERE status <> 'waiting'"
            return (
                (await session.execute(text(runs))).scalar_one(),
                (await session.execute(text(answered))).scalar_one(),
            )


@pytest.fixture
async def flow(sessions: Sessions) -> Flow:
    nodes = {
        "ok": {
            "kind": "approval",
            "next": "f",
            "approvers": ["thread"],
            "deliver": "thread",
            "answer": "text",
        },
        "f": {"kind": "finish"},
    }
    tag = {"id": "tag", "kind": "mention", "channels": [CHANNEL_ID]}
    async with sessions() as session:
        tenant = await get_tenant(session, TENANT)
        world = await make_world(
            session,
            nodes,
            "ok",
            home=CHANNEL_ID,
            tenant=tenant,
            spec_fields={"triggers": [tag | {"match": "message.text.contains('report')"}]},
        )
        owner = await accounts.get_account(session, world.owner)
        assert tenant is not None and owner is not None
        await make_platform_principal(
            session, platform="teams", external_id=AAD_OBJECT_ID, tenant=tenant, account=owner
        )
        await session.commit()
    run, now = await world.run(), datetime.now(UTC)
    wait_id = await world.park(run.id, "ok", now)
    async with sessions.begin() as session:
        await workflow_waits.record_post(
            session,
            tenant_id=TENANT,
            wait_id=wait_id,
            platform="teams",
            channel_id=CHANNEL_ID,
            thread_id=ASKED_IN,
            message_id="77",
            addressee_account_id=None,
        )
    return Flow(sessions)


def _process(sessions: Sessions, sender: FakeSender, *, writes: bool = True) -> TeamsApp:
    teams = app(sessions, sender, writes=writes)
    teams.runtime.settings.features.update(ON)
    teams.runtime.settings.workflows = make_settings().workflows  # type: ignore[misc]
    return teams


def _said(what: str, number: int = 1) -> dict[str, object]:
    """What Teams delivers. Only a typed name has no mention in it."""
    words, thread = {
        "mention": ("the report please", f"{CHANNEL_ID};messageid=5"),
        "answer": ("ship it", ASKED_IN),
        "typed answer": ("@daimon ship it", ASKED_IN),
        "chat": ("good morning", f"{CHANNEL_ID};messageid=5"),
        "plain answer": ("ship it", ASKED_IN),
    }[what]
    said = make_channel_activity(
        text=words,
        conversation_id=thread,
        activity_id=f"m-{number}",
        mention_bot=what in ("mention", "answer", "chat"),
    )
    return said | {"recipient": {"id": BOT_ACCOUNT_ID, "name": "daimon"}}


def _inbound(teams: TeamsApp, said: dict[str, object]) -> TeamsInbound:
    parsed = parse_inbound(
        message(said).activity, configured_tenant=teams._teams.tenant_id, service_url=SERVICE_URL
    )
    assert isinstance(parsed, TeamsInbound)
    return parsed


@contextlib.contextmanager
def _asked_of(
    sessions: Sessions, table: str, *, fail: int = 0, after: int = 0
) -> Iterator[list[str]]:
    """The statements that reach the database about `table`; `fail` of them fail, `after` the
    first ones."""
    engine, seen = sessions.kw["bind"].sync_engine, list[str]()

    def sent(_conn: Any, _cursor: Any, statement: str, *_: object) -> None:
        if table in statement:
            seen.append(statement)
            if after < len(seen) <= after + fail:
                raise LOST

    event.listen(engine, "before_cursor_execute", sent)
    try:
        yield seen
    finally:
        event.remove(engine, "before_cursor_execute", sent)


def _from_graph(said: dict[str, object]) -> GraphMessage:
    """The same message as Graph lists it."""
    words, conversation = str(said["text"]), cast("dict[str, str]", said["conversation"])["id"]
    tagged = bool(said["entities"])
    words = words.replace("<at>daimon</at>", '<at id="0">daimon</at>')
    bot = {"application": {"id": BOT_CLIENT_ID, "displayName": "daimon"}}
    return GraphMessage.model_validate(
        {
            "id": said["id"],
            "messageType": "message",
            "createdDateTime": said.get("sent") or datetime.now(UTC).isoformat(),
            "replyToId": conversation.partition(";messageid=")[2],
            "from": {"user": {"id": AAD_OBJECT_ID, "tenantId": ENTRA_TENANT_ID}},
            "body": {"contentType": "html", "content": f"<p>{words}</p>"},
            "mentions": [{"id": 0, "mentionText": "daimon", "mentioned": bot}] if tagged else [],
        }
    )


async def _catch_up(
    teams: TeamsApp, said: dict[str, object], *, readable: bool = True, private: bool = False
) -> None:
    """Read a message back from Graph after a restart; `readable`: whether its row can be."""
    with _asked_of(teams.runtime.sessionmaker, ROWS, fail=0 if readable else 1) as looks:
        if private:
            await teams.handle_graph_message(_from_graph(said), PRIVATE, mentions=True)
            await settle(teams)
        else:
            source = GraphSource.of_subscription(PRIVATE)
            await teams.catch_up_graph_messages(source, [_from_graph(said)])
    assert looks or not teams._writes, "its row was asked for"
    await settle(teams)


async def _comes_late(teams: TeamsApp, said: dict[str, object], way: Way) -> TeamsInbound:
    if way == "stop":
        teams.begin_stop(time.monotonic())
        teams.draining = True  # as the drain does, with the switch off
        await teams.handle_message(message(said))
        await settle(teams)
    else:
        await _catch_up(teams, said, readable=way in READ, private=way.startswith("private"))
    return _inbound(teams, said)


@WAYS
@pytest.mark.parametrize("what", ["mention", "answer", "typed answer"])
async def test_a_message_for_a_workflow_that_comes_late_is_asked_for_again(
    sessions: Sessions, flow: Flow, scripted: Turns, what: str, way: Way
) -> None:
    before = FakeSender()
    teams = _process(sessions, before)
    asked = await _comes_late(teams, _said(what), way)
    assert await row(sessions, asked) == OWED and texts(before) == []
    idle(teams)
    await end(teams)

    sender = FakeSender()
    teams = _process(sessions, sender)
    await teams._reclaim()
    await rounds(teams, 2)
    await _catch_up(teams, _said(what))
    await _catch_up(teams, _said(what), readable=False)
    await rounds(teams)
    assert texts(sender) == [FAILED_NOTICE] and await row(sessions, asked) == TOLD
    assert await flow.done() == (0, 0) and scripted.seen == []

    await teams.handle_message(message(_said(what, 2)))
    await settle(teams)
    assert await flow.done() == ((1, 0) if what == "mention" else (0, 1))
    assert scripted.seen == [], "sent again, the workflow has it"


@contextlib.asynccontextmanager
async def _unreadable(
    teams: TeamsApp, sessions: Sessions, table: str, how: str
) -> AsyncIterator[list[str]]:
    """Every read of `table` fails, or waits for a lock that is never let go."""
    bounded, limits = teams._messages.bounded, list[float]()

    def hurried(limit_s: float, work: Any) -> Any:  # only the question has no time
        if work.__name__ != "wanted":
            return bounded(limit_s, work)
        limits.append(limit_s)
        return bounded(0.3 if how == "hangs" else limit_s, work)

    async with sessions() as holder:
        if how == "hangs":
            await holder.execute(text(f"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"))
        with (
            _asked_of(sessions, table, fail=0 if how == "hangs" else 99) as asked,
            patch.object(teams._messages, "bounded", hurried),
        ):
            yield asked
    assert limits == [CALL_S], "asked once, with a limit"


@EVERY_WAY
@pytest.mark.parametrize("how", ["raises", "hangs"])
@pytest.mark.parametrize("table", [QUESTIONS, TRIGGERS])
async def test_when_nobody_can_tell_it_is_asked_for_again(
    sessions: Sessions, scripted: Turns, table: str, how: str, way: Way
) -> None:
    teams = _process(sessions, FakeSender())
    async with _unreadable(teams, sessions, table, how) as reads:
        asked = await _comes_late(teams, _said("chat"), way)
        assert len(reads) == 1, "the database was asked, once"
    assert await row(sessions, asked) == OWED
    await end(teams)

    sender = FakeSender()
    await rounds(_process(sessions, sender), 2)
    assert texts(sender) == [FAILED_NOTICE] and scripted.seen == []


@pytest.mark.parametrize("how", ["raises", "hangs"])
@pytest.mark.parametrize("way", READ)
async def test_a_plain_reply_nobody_can_place_is_left_alone(
    sessions: Sessions, flow: Flow, scripted: Turns, how: str, way: Way
) -> None:
    """Nobody asked Daimon: no notice, no row. The question stays open. For a read that raises,
    the end is a control; that it was asked with a limit is not."""
    sender = FakeSender()
    teams = _process(sessions, sender)
    async with _unreadable(teams, sessions, QUESTIONS, how) as reads:
        asked = await _comes_late(teams, _said("plain answer"), way)
        assert len(reads) == 1
    assert await row(sessions, asked) is None
    assert texts(sender) == [] and scripted.seen == [] and await flow.done() == (0, 0)


@pytest.mark.parametrize("way", READ)
async def test_an_answer_that_could_not_be_given_is_asked_for_again(
    sessions: Sessions, flow: Flow, scripted: Turns, way: Way
) -> None:
    """The workflow wants it, and the next read of its question fails."""
    teams = _process(sessions, FakeSender())
    with _asked_of(sessions, QUESTIONS, fail=1, after=1) as reads:
        asked = await _comes_late(teams, _said("answer"), way)
    assert len(reads) == 2 and await row(sessions, asked) == OWED
    await end(teams)

    sender = FakeSender()
    await rounds(_process(sessions, sender), 2)
    assert texts(sender) == [FAILED_NOTICE] and scripted.seen == [] and await flow.done() == (0, 0)


@pytest.mark.parametrize("way", READ)
async def test_a_plain_answer_that_could_not_be_given_is_left_alone(
    sessions: Sessions, flow: Flow, scripted: Turns, way: Way
) -> None:
    """Control: nobody asked Daimon, and the question stays open."""
    sender = FakeSender()
    teams = _process(sessions, sender)
    teams.runtime.settings.features["participation"] = "on"  # a plain reply can be chat
    with _asked_of(sessions, QUESTIONS, fail=1, after=1) as reads:
        asked = await _comes_late(teams, _said("plain answer"), way)
    assert len(reads) == 2 and await row(sessions, asked) is None
    assert texts(sender) == [] and scripted.seen == [] and await flow.done() == (0, 0)


@pytest.mark.parametrize("way", ["live", *READ])
async def test_an_error_while_answering_is_only_logged_live_or_with_the_switch_off(
    sessions: Sessions, flow: Flow, scripted: Turns, way: Literal["live"] | Way
) -> None:
    """Control."""
    sender = FakeSender()
    teams = _process(sessions, sender, writes=way == "live")
    with _asked_of(sessions, QUESTIONS, fail=1) as reads:
        if way == "live":
            await teams.handle_message(message(_said("answer")))
            await settle(teams)
        else:
            await _comes_late(teams, _said("answer"), way)
    assert len(reads) == 1 and await row(sessions, _inbound(teams, _said("answer"))) is None
    assert texts(sender) == [] and scripted.seen == [] and await flow.done() == (0, 0)


@pytest.mark.parametrize("what", ["mention", "answer", "plain answer"])
@pytest.mark.parametrize("way", READ)
async def test_a_message_from_the_gap_reaches_its_workflow(
    sessions: Sessions, flow: Flow, scripted: Turns, what: str, way: Way
) -> None:
    """Control: the restart's catch-up offers what it finds, when it can read everything."""
    sender = FakeSender()
    teams = _process(sessions, sender)
    asked = await _comes_late(teams, _said(what), way)
    assert await flow.done() == ((1, 0) if what == "mention" else (0, 1))
    assert await row(sessions, asked) == Row("handled", False, False)
    assert FAILED_NOTICE not in texts(sender) and scripted.seen == []


@EVERY_WAY
async def test_a_message_that_no_workflow_wants_is_answered_as_chat(
    sessions: Sessions, flow: Flow, scripted: Turns, way: Way
) -> None:
    """Control."""
    sender = FakeSender()
    teams = _process(sessions, sender)
    asked = await _comes_late(teams, _said("chat"), way)
    if way == "stop":
        assert texts(sender) == [HOLDING] and await row(sessions, asked) == Row(None, False, True)
        await end(teams)
        await rounds(_process(sessions, sender))
    assert scripted.given("good morning") == [["good morning"]]
    assert await row(sessions, asked) == Row("card", False, False)
    assert FAILED_NOTICE not in texts(sender) and await flow.done() == (0, 0)


@pytest.mark.parametrize("way", [*UNREAD, *READ])
async def test_a_message_older_than_the_question_is_chat(
    sessions: Sessions, flow: Flow, scripted: Turns, way: Way
) -> None:
    """It cannot be this question's answer, so nobody has to send it again. Where the look
    succeeds this is a control: the answer's own check of the time says so too."""
    sender = FakeSender()
    teams = _process(sessions, sender)
    sent = (datetime.now(UTC) - timedelta(minutes=5)).isoformat()
    asked = await _comes_late(teams, _said("answer") | {"sent": sent}, way)
    assert scripted.given("ship it") == [["ship it"]] and await flow.done() == (0, 0)
    assert await row(sessions, asked) == Row("card", False, False)
    assert FAILED_NOTICE not in texts(sender)


async def test_a_message_the_workflows_passed_up_before_the_stop_is_chat(
    sessions: Sessions, flow: Flow, scripted: Turns
) -> None:
    """The trigger that matches it now was switched on since. A control against main: it fails
    only when such a message is asked about again."""
    teams = _process(sessions, FakeSender())
    asked = _inbound(teams, _said("mention"))

    async def passes(*_: object) -> bool:
        teams.begin_stop(time.monotonic())
        return False

    with patch.object(app_module.workflow_cards, "claim_mention", passes):
        await teams._answer_or_admit(asked)
    await settle(teams)
    assert await row(sessions, asked) == Row(None, False, True)
    await end(teams)
    await rounds(_process(sessions, FakeSender()))
    assert scripted.given("report") == [["report"]] and await flow.done() == (0, 0)


@pytest.mark.parametrize("left", ["receipt", "waiting"])
@WAYS
async def test_a_message_that_has_a_row_keeps_it(
    sessions: Sessions, flow: Flow, scripted: Turns, left: str, way: Way
) -> None:
    """Control: it was answered, or a living process has it. Nothing is said or started."""
    sender = FakeSender()
    teams = _process(sessions, sender)
    asked = _inbound(teams, _said("mention"))
    if left == "receipt":
        await teams._handled(asked)
    else:
        await left_by(sessions, asked, alive=True)
    before = await row(sessions, asked)
    await _comes_late(teams, _said("mention"), way)
    assert await row(sessions, asked) == before
    await rounds(teams)
    assert texts(sender) == [] and scripted.seen == [] and await flow.done() == (0, 0)


@pytest.mark.parametrize("still_open", [True, False])
@pytest.mark.parametrize("way", UNREAD)
async def test_a_plain_answer_read_again_unseen_is_left_alone(
    sessions: Sessions, flow: Flow, scripted: Turns, still_open: bool, way: Way
) -> None:
    """It may have answered a question before, and nobody asked Daimon: no notice, no row."""
    if not still_open:
        async with sessions.begin() as session:
            await session.execute(text("UPDATE workflow_waits SET status = 'completed'"))
    sender = FakeSender()
    teams = _process(sessions, sender)
    teams.runtime.settings.features["participation"] = "on"  # a plain reply can be chat
    asked = await _comes_late(teams, _said("plain answer"), way)
    assert await row(sessions, asked) is None
    assert texts(sender) == [] and scripted.seen == []
    assert await flow.done() == (0, 0 if still_open else 1)


async def test_a_live_notice_is_offered_although_its_row_cannot_be_read(
    sessions: Sessions, flow: Flow, scripted: Turns
) -> None:
    """Control: it is most likely new. Only what a boot reads back is held to the rule."""
    teams = _process(sessions, FakeSender())
    with _asked_of(sessions, ROWS, fail=1) as looks:
        await teams.handle_graph_message(_from_graph(_said("plain answer")), PRIVATE)
        await settle(teams)
    assert looks and await flow.done() == (0, 1) and scripted.seen == []


@WAYS
async def test_nothing_is_posted_in_a_protected_channel(
    sessions: Sessions, flow: Flow, scripted: Turns, way: Way
) -> None:
    """A control for `stop`, where the channel's protection is read first."""
    async with sessions.begin() as session:
        rule = {CHANNEL_ID: {"writers": "none"}}
        policy = TenantAccessPolicy.model_validate({"channel_rules": rule})
        await seed_access_policy(session, tenant_id=TENANT, policy=policy)
    sender = FakeSender()
    teams = _process(sessions, sender)
    await _comes_late(teams, _said("mention"), way)
    await end(teams)
    await rounds(_process(sessions, sender), 2)
    assert texts(sender) == [] and scripted.seen == [] and await flow.done() == (0, 0)


@pytest.fixture
def unasked() -> Iterator[list[AsyncMock]]:
    """The two questions of this release."""
    with (
        patch.object(app_module.workflow_asks, "awaits", AsyncMock()) as awaits,
        patch.object(app_module.workflow_cards, "listens_for", AsyncMock()) as listens,
    ):
        yield [awaits, listens]


@WAYS
async def test_with_the_switch_off_nothing_new_is_asked(
    sessions: Sessions, flow: Flow, scripted: Turns, unasked: list[AsyncMock], way: Way
) -> None:
    """Control."""
    sender = FakeSender()
    teams = _process(sessions, sender, writes=False)
    asked = await _comes_late(teams, _said("mention"), way)
    assert [question.await_count for question in unasked] == [0, 0]
    if way == "stop":
        assert texts(sender) == [HOLDING] and await row(sessions, asked) == Row(None, False, True)
    else:
        assert await flow.done() == (1, 0) and scripted.seen == []
