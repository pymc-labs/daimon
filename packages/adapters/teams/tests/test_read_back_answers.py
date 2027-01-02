"""A message that answered a workflow question is done with, however often it comes again.

Bot Framework sends it again, or a boot reads the channel back from Graph. The workflow, its
questions, its runs and the answers are real rows; Graph is a `MockTransport`. With message
recovery on, the row a message leaves stops most of this too: those cases are controls.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from daimon.adapters.teams.identity import Refusal, TeamsInbound
from daimon.core._models import (
    TeamsChannelSubscription,
    TeamsMessageAdmission,
    WorkflowRun,
    WorkflowWait,
)
from daimon.core.stores.accounts import get_account
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workflow_waits import record_post
from daimon.core.teams_graph import GraphMessage
from daimon.core.workflows.access import Who
from daimon.core.workflows.waits import Answer, decide_wait
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.factories import make_account, make_platform_principal
from daimon.testing.teams_claims import end_process
from daimon.testing.workflows import make_settings, make_world
from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import async_sessionmaker

from . import test_channel_subscriptions as subscribed
from . import test_restart_catch_up as standard
from .conftest import AAD_OBJECT_ID, CHANNEL_ID, TEAM_GROUP_ID, FakeSender, make_channel_activity
from .test_restart_catch_up import db_session_factory as db_session_factory
from .test_restart_catch_up import no_restart_catch_up as no_restart_catch_up

type Sessions = async_sessionmaker[Any]

pytestmark = pytest.mark.usefixtures("provisioned_tenant")

TENANT = standard.TENANT
ROOT, ANSWER, LATER = "1700000000010", "1700000000011", "1700000000012"


class Thread:
    """A thread where a run asks "a" and then "b", in a standard or a private channel. Once
    `mentions_start`, any mention of Daimon that answers nothing starts another run."""

    def __init__(self, sessions: Sessions, *, private: bool, recovery: bool) -> None:
        self.mentions_start = False
        self.private = private
        self._sessions = sessions
        self.recovery = recovery
        self._channel = subscribed.PRIVATE if private else CHANNEL_ID
        self._id = f"{self._channel};messageid={ROOT}"
        self._root = standard._graph(ROOT, 6, "<p>Approve?</p>", sender=standard.BOT)  # pyright: ignore[reportPrivateUsage]
        self._root["replies"] = []
        self.sender = FakeSender()
        #: What the last restart read back and gave to the app.
        self.again: list[str] = []

    async def start(self, *, a_is_for_someone_else: bool = False) -> None:
        ask = {"kind": "approval", "approvers": ["thread"], "deliver": "thread"}
        async with self._sessions() as session:
            tenant = await get_tenant(session, TENANT)
            assert tenant is not None
            self._other = (await make_account(session, tenant=tenant)).id
            first = {"approvers": [f"person:{self._other}"]} if a_is_for_someone_else else {}
            nodes = {
                "a": {**ask, **first, "next": "b"},
                "b": {**ask, "next": "f"},
                "f": {"kind": "finish"},
            }
            tag = {"id": "tag", "kind": "mention", "channels": [self._channel]}
            self._world = await make_world(
                session,
                nodes,
                "a",
                home=self._channel,
                tenant=tenant,
                spec_fields={"triggers": [tag]},
            )
            owner = await get_account(session, self._world.owner)
            assert owner is not None
            await make_platform_principal(
                session, platform="teams", external_id=AAD_OBJECT_ID, tenant=tenant, account=owner
            )
            await session.commit()
        self._run = (await self._world.run()).id
        # Only a channel with a recent message is read back.
        await standard._admitted_before(self._sessions, self._channel)  # pyright: ignore[reportPrivateUsage]
        if self.private:
            until = datetime.now(UTC) + timedelta(days=2)
            await subscribed._stored(self._sessions, expires_at=until)  # pyright: ignore[reportPrivateUsage]

    async def ask(self, key: str, *, minutes_ago: float) -> None:
        wait_id = self._wait_id = await self._world.park(self._run, key, datetime.now(UTC))
        asked = datetime.now(UTC) - timedelta(minutes=minutes_ago)
        async with self._sessions.begin() as session:
            await session.execute(
                update(WorkflowWait).where(WorkflowWait.id == wait_id).values(opened_at=asked)
            )
            await record_post(
                session,
                tenant_id=TENANT,
                wait_id=wait_id,
                platform="teams",
                channel_id=self._channel,
                thread_id=self._id,
                message_id=ROOT if key == "a" else "1700000000015",
                addressee_account_id=None,
            )

    async def closed(self, *, minutes_ago: float) -> None:
        """The last question was over by then, and not only now."""
        at = datetime.now(UTC) - timedelta(minutes=minutes_ago)
        async with self._sessions.begin() as session:
            await session.execute(
                update(WorkflowWait).where(WorkflowWait.id == self._wait_id).values(closed_at=at)
            )

    async def someone_else_answers(self) -> None:
        await decide_wait(
            self._sessions,
            self._world.settings,
            Who(TENANT, self._other),
            self._wait_id,
            Answer(route="approve"),
            via="web",
            now=datetime.now(UTC),
        )

    async def lose_receipts(self) -> None:
        """The process ended after an answer and before it recorded the message."""
        mine = TeamsMessageAdmission.message_id.in_([ANSWER, LATER])
        async with self._sessions.begin() as session:
            await session.execute(delete(TeamsMessageAdmission).where(mine))

    def sent(self, message_id: str, *, minutes_ago: float) -> None:
        """Someone sent "@Daimon approve": Graph lists it."""
        reply = standard._mention(message_id, minutes_ago, "approve", reply_to=ROOT)  # pyright: ignore[reportPrivateUsage]
        self._root["replies"].append(reply)

    def _process(self) -> tuple[standard.Boot, standard.FakeGraph]:
        graph = standard.FakeGraph()
        graph.channels[CHANNEL_ID] = [] if self.private else [self._root]
        boot = standard.Boot(
            self._sessions, graph, sender=self.sender, writes_messages=self.recovery
        )
        settings = cast("Any", boot.app.runtime.settings)
        settings.workflows = make_settings().workflows
        mentions = "on" if self.mentions_start else "off"
        settings.features |= {"workflows": "on", "workflow_mentions": mentions}
        return boot, graph

    async def delivered(self, message_id: str, *, stopping: bool = False) -> int:
        """Bot Framework delivers it to a fresh process; that one's key."""
        boot, _ = self._process()
        boot.app.draining = stopping
        await boot.bot_framework(
            make_channel_activity(conversation_id=self._id, activity_id=message_id, text="approve")
        )
        assert boot.paths == [], "no turn"
        return boot.app.runtime.owner_key

    async def notified(self, message_id: str) -> None:
        """Graph gives a live notice of a plain "approve" in the private channel."""
        boot, _ = self._process()
        listing = subscribed.FakeGraph()
        reply = standard._graph(message_id, 0, "<p>approve</p>", reply_to=ROOT)  # pyright: ignore[reportPrivateUsage]
        listing.messages[message_id] = reply
        reader = subscribed.Harness(self._sessions, listing, deliver=boot.app.handle_graph_message)
        reader.now = datetime.now(UTC)
        row = await reader.row()
        assert row is not None
        path = f"teams('{TEAM_GROUP_ID}')/channels('{self._channel}')/messages('{ROOT}')"
        notice = subscribed._notice(  # pyright: ignore[reportPrivateUsage]
            changeType="created", resource=f"{path}/replies('{message_id}')"
        )
        await boot._run(reader.subscriptions.on_change(notice, row))  # pyright: ignore[reportPrivateUsage]

    async def restart(self, *, reads: bool = True) -> list[tuple[str, str]]:
        """Boot, and read the channel back unless it ends before that; what reached a turn or
        the conversation."""
        boot, graph = self._process()
        self.again = []
        parse = boot.app._parse_graph  # pyright: ignore[reportPrivateUsage]

        def given(message: GraphMessage, *args: Any, **kwargs: Any) -> TeamsInbound | Refusal:
            parsed = parse(message, *args, **kwargs)
            if isinstance(parsed, TeamsInbound):
                self.again.append(parsed.activity_id)
            return parsed

        boot.app._parse_graph = given  # pyright: ignore[reportPrivateUsage]
        if not reads:
            graph.refused.add(CHANNEL_ID)
        await boot.boot()
        if self.private and reads:
            await self._watermark()  # as when the write after the last read was lost
            listing = subscribed.FakeGraph()
            listing.page = [self._root]
            reader = subscribed.Harness(
                self._sessions, listing, deliver=boot.app.handle_graph_message
            )
            reader.now = datetime.now(UTC)
            await boot._run(reader.subscriptions._catch_up_at_boot())  # pyright: ignore[reportPrivateUsage]
        return boot.ran(self._channel)

    async def _watermark(self) -> None:
        at = datetime.now(UTC) - timedelta(minutes=30)
        async with self._sessions.begin() as session:
            await session.execute(
                update(TeamsChannelSubscription).values(last_message_id="1", last_message_at=at)
            )

    async def started(self) -> int:
        """How many runs a mention started."""
        runs = select(func.count()).where(WorkflowRun.trigger_kind == "mention")
        async with self._sessions() as session:
            return (await session.execute(runs)).scalar_one()

    async def decided(self) -> list[str | None]:
        """Each question's decision, in order; None while it is open."""
        asked = select(WorkflowWait.status, WorkflowWait.decision).order_by(WorkflowWait.opened_at)
        async with self._sessions() as session:
            return [
                None if status == "waiting" else decision
                for status, decision in await session.execute(asked)
            ]


@pytest.fixture(params=["standard", "private", "standard, recovery on", "private, recovery on"])
async def thread(request: pytest.FixtureRequest, db_session_factory: Sessions) -> Thread:
    case: str = request.param
    made = Thread(
        db_session_factory, private=case.startswith("private"), recovery=case.endswith("on")
    )
    await made.start()
    return made


async def _answered(thread: Thread, *, receipt: bool = True) -> None:
    """ "a" was asked, and a mention of Daimon that says "approve" answered it live."""
    await thread.ask("a", minutes_ago=5)
    thread.sent(ANSWER, minutes_ago=3)
    await thread.delivered(ANSWER)
    assert (await thread.decided(), await thread.started()) == (["approve"], 0)
    await thread.closed(minutes_ago=3)
    if not receipt:
        await thread.lose_receipts()


PLACES = pytest.mark.parametrize("private", [False, True])
RECEIPT = pytest.mark.parametrize("receipt", [True, False])


@RECEIPT
async def test_an_answer_read_back_decides_no_later_question(thread: Thread, receipt: bool) -> None:
    await _answered(thread, receipt=receipt)
    await thread.ask("b", minutes_ago=1)
    said = len(thread.sender.sent)

    for boot in ("first", "second"):
        assert await thread.restart() == [], f"no turn on the {boot} boot"
        assert thread.again == [ANSWER], "it was read back"
        assert await thread.decided() == ["approve", None], f"b is open after the {boot} boot"
    assert len(thread.sender.sent) == said, "and nobody is told anything"


@RECEIPT
async def test_an_answer_read_back_starts_no_run(thread: Thread, receipt: bool) -> None:
    thread.mentions_start = True
    await _answered(thread, receipt=receipt)
    said = len(thread.sender.sent)

    for boot in ("first", "second"):
        assert await thread.restart() == [], f"no turn on the {boot} boot"
        assert thread.again == [ANSWER], "it was read back"
        assert await thread.started() == 0, f"no run on the {boot} boot"
    assert len(thread.sender.sent) == said, "and nobody is told anything"


@RECEIPT
@pytest.mark.parametrize("b_is_open", [True, False])
async def test_an_answer_that_bot_framework_sends_again_does_nothing(
    thread: Thread, receipt: bool, b_is_open: bool
) -> None:
    """To a process that has not seen it: it neither answers "b" nor starts a run."""
    thread.mentions_start = True
    await _answered(thread, receipt=receipt)
    if b_is_open:
        await thread.ask("b", minutes_ago=1)
    await thread.delivered(ANSWER)
    assert await thread.decided() == (["approve", None] if b_is_open else ["approve"])
    assert await thread.started() == 0


@PLACES
async def test_a_refused_reply_read_back_decides_no_later_question(
    db_session_factory: Sessions, private: bool
) -> None:
    """A refusal leaves no answer: only the time it was sent tells that "b" came later."""
    thread = Thread(db_session_factory, private=private, recovery=False)
    await thread.start(a_is_for_someone_else=True)
    await thread.ask("a", minutes_ago=5)
    thread.sent(ANSWER, minutes_ago=3)
    await thread.delivered(ANSWER)
    assert await thread.decided() == [None] and len(thread.sender.sent) == 1, "it was refused"
    await thread.lose_receipts()
    await thread.someone_else_answers()
    await thread.ask("b", minutes_ago=1)

    assert await thread.restart() == [("turn", ANSWER)], "a mention that answered nothing"
    assert thread.again == [ANSWER]
    assert await thread.decided() == ["approve", None]


async def test_an_answer_from_the_gap_decides_the_question_it_followed(thread: Thread) -> None:
    await _answered(thread)
    await thread.ask("b", minutes_ago=2)
    thread.sent(LATER, minutes_ago=1)

    assert await thread.restart() == []
    assert thread.again == [ANSWER, LATER]
    assert await thread.decided() == ["approve", "approve"]


@pytest.mark.parametrize("live", [True, False])
async def test_a_mention_starts_its_run_once(thread: Thread, live: bool) -> None:
    """Delivered before the restart, or sent in the gap."""
    thread.mentions_start = True
    thread.sent(LATER, minutes_ago=1)
    if live:
        await thread.delivered(LATER)
    for _ in range(2):
        assert await thread.restart() == []
        assert await thread.started() == 1


async def test_a_live_notice_answers_although_the_database_clock_is_ahead(
    db_session_factory: Sessions,
) -> None:
    """A guard for the time check: it is for what a boot reads back, not for what comes live."""
    thread = Thread(db_session_factory, private=True, recovery=False)
    await thread.start()
    await thread.ask("a", minutes_ago=-2 / 60)
    await thread.notified(ANSWER)
    assert await thread.decided() == ["approve"]


@PLACES
async def test_an_answer_held_by_a_stopping_process_still_counts(
    db_session_factory: Sessions, private: bool
) -> None:
    """Control. The next process runs it as a turn and ends before it reads the channel back;
    the one after that reads it back, and it was never offered to the question."""
    thread = Thread(db_session_factory, private=private, recovery=False)
    await thread.start()
    await thread.ask("a", minutes_ago=5)
    thread.sent(ANSWER, minutes_ago=3)
    holder = await thread.delivered(ANSWER, stopping=True)
    await end_process(db_session_factory, holder)

    assert await thread.restart(reads=False) == [("turn", ANSWER)]
    assert await thread.decided() == [None]
    assert await thread.restart() == []
    assert await thread.decided() == ["approve"]
