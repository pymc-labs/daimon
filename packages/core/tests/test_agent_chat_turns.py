"""Agent chat on another provider: one turn at a time, steered or queued messages, a stop
from any process, a silent runner claimed, and the turn's cost before markup."""

from __future__ import annotations

import asyncio
import uuid
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast

import pytest
import pytest_asyncio
from daimon.core import agent_chat_turns as chats
from daimon.core._models import AgentChatConversation, Journal
from daimon.core.agent_chat_turns import AgentChats, ChatCaller, ConversationRefused, DriveRequest
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import ResolvedConfig
from daimon.core.stores import agent_backends, mux_state
from daimon.core.stores import agent_chat_conversations as conversations
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.core.turn import selfhosted_state, steering
from daimon.core.turn.admission import Admission
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.hosted_io import SelfHostedTurnIO
from daimon.core.turn.state import TurnState
from daimon.core.turn.unattended import SHELL_UNATTENDED
from daimon.testing.coordination import wait_parked
from daimon.testing.factories import make_account
from daimon.testing.hang_limit import hang_limit
from daimon.testing.images import png_bytes
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.session_outputs import SessionOutputs
from daimon.testing.steering_orders import offer_orders
from mux.contracts.actions import UserMessage
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.contracts.events import Event, TextPart, UserMessagePayload
from mux.contracts.ids import ChannelRef, ResourceRef, Scope, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.errors import ProviderError
from mux.state.lease import Slot
from sqlalchemy import text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2026, 12, 18, 12, tzinfo=UTC)


def revision(backend: str, profile: str, model: str = "gpt-6-luna") -> ConfigRevision:
    channel = ChannelRef(tenant_id="t", platform="discord", channel_id="c")
    config = BackendConfig.model_validate({"backend": backend, "profile": profile, "model": model})
    return ConfigRevision.create(channel, 1, resolve_default(config))


class Harness:
    """Keep requests and signal each turn after its session and reply are ready."""

    def __init__(self) -> None:
        self.requests: list[DriveRequest] = []
        self.release = asyncio.Event()
        self.ready: dict[str, asyncio.Event] = {}
        self.waiters: set[asyncio.Task[bool]] = set()
        self.take = True
        self.refuse_offer = False
        self.lose_offer = False
        self.offer_gate: asyncio.Event | None = None
        self.offer_entered = asyncio.Event()
        self.offered: list[tuple[str, str]] = []
        self.steered: list[str] = []
        self.outputs: SessionOutputs | None = None

    def boundary(self, operation_key: str) -> asyncio.Event:
        return self.ready.setdefault(operation_key, asyncio.Event())

    async def __call__(self, deps: TurnDeps, request: DriveRequest) -> TurnState:
        self.requests.append(request)
        await request.on_session("session-1")
        reply = steering.bind(request.caller.external_user_id, "session-1")

        async def steer(text: str, key: str, media: object) -> str:
            self.offered.append((text, key))
            if self.offer_gate is not None:
                self.offer_entered.set()
                await self.offer_gate.wait()
            if self.lose_offer:
                raise ConnectionError("harness answer lost")
            if self.refuse_offer:
                raise ProviderError("conflict", retryable=False, native_code="turn_not_running")
            if not self.take:
                return "queued"
            self.steered.append(text)
            return "processed"

        async def end() -> None:
            return None

        assert reply is not None, "the runner begins a reply for each turn"
        reply.open("session-1", steer, end)
        cancelled = asyncio.create_task(request.cancel.wait())
        released = asyncio.create_task(self.release.wait())
        waiting = (cancelled, released)
        self.waiters.update(waiting)
        try:
            reached = self.boundary(request.operation_key)
            reached.set()
            assert reached.is_set(), f"turn {request.operation_key} did not announce readiness"
            done, _ = await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                assert not task.cancelled(), "a provider waiter was unexpectedly cancelled"
                assert task.result(), "a provider waiter returned without its signal"
        finally:
            for task in waiting:
                task.cancel()
            await asyncio.gather(*waiting, return_exceptions=True)
            self.waiters.difference_update(waiting)
        await steering.settle(reply)
        await request.on_outputs(self.outputs)
        return TurnState()


@pytest.fixture(autouse=True)
def no_gap(monkeypatch):
    monkeypatch.setattr(steering, "_ASK_GAP_S", 0)


@pytest_asyncio.fixture
async def world(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], monkeypatch
):
    account = await make_account(db_session)
    await db_session.commit()
    current = {
        "admission": Admission(
            account_id=account.id,
            agent=ma_agent(tenant_id=account.tenant_id),
            environment=ma_environment(),
            config=ResolvedConfig(agent_name="helper", environment_name="default"),
            backend_revision=revision("selfhosted", "selfhosted.loop"),
            backend_revision_origin="agent",
        )
    }

    async def admit(deps: Any, **_: Any) -> Admission:
        return current["admission"]

    debits: list[Any] = []

    class Costs:
        def turn_debit(self, totals: Any, *, markup: Decimal, show: Any) -> float:
            debits.append(show)
            return 3.0

    monkeypatch.setattr(chats, "admit", admit)
    monkeypatch.setattr(chats, "LATE_TURN_COSTS", Costs())
    deps = cast(
        TurnDeps,
        SimpleNamespace(
            sessionmaker=db_session_factory,
            markup=Decimal(2),
            state_store=None,
            openai_project=None,
        ),
    )
    caller = ChatCaller(tenant_id=account.tenant_id, platform="discord", external_user_id="ann")
    return SimpleNamespace(
        account=account, current=current, deps=deps, caller=caller, debits=debits
    )


class ChatWork:
    """Own the processes, provider gates and heartbeat steps in one test."""

    def __init__(self, world):
        self.world = world
        self.harnesses = {}
        self.runners = []
        self.beats = []
        self.checked = set()
        self.errors = []
        self.joining = set()
        self.tick = asyncio.Queue()
        self.sleeping = asyncio.Event()
        self.next_sleep = None
        self.heartbeat_count = 0

    def __getattr__(self, name):
        return getattr(asyncio, name)

    def create_task(self, coro, **kwargs):
        task = asyncio.create_task(coro, **kwargs)
        if coro.cr_code is AgentChats._run.__code__:
            self.runners.append(task)
        elif coro.cr_code is AgentChats._beat.__code__:
            self.beats.append(task)
        return task

    async def sleep(self, delay):
        assert delay == chats.HEARTBEAT_S
        self.heartbeat_count += 1
        if self.next_sleep is None:
            self.sleeping.set()
            assert self.sleeping.is_set(), "heartbeat did not announce its first sleep"
        else:
            assert asyncio.current_task() is self.beats[0]
            self.next_sleep.set_result(None)
            assert self.next_sleep.done(), "heartbeat did not announce its next sleep"
        await self.tick.get()

    def process(self, harness):
        async def drive(deps, request):
            try:
                owner = asyncio.current_task()
                ids = [key for key, task in process._tasks.items() if task is owner]
                assert len(ids) == 1, "the provider must belong to one chat runner"
                expected = process._runners[ids[0]].turn_id
                assert request.operation_key == expected, "the runner opened the wrong turn"
                assert process not in self.joining or harness.release.is_set(), (
                    "a new provider turn parked during a join"
                )
                return await harness(deps, request)
            except Exception as error:
                # The product translates provider exceptions into conversation errors.
                self.errors.append(error)
                raise

        process = AgentChats(self.world.deps, drive=drive, clock=lambda: NOW)
        self.harnesses[process] = harness
        return process

    def check(self):
        errors, self.errors = self.errors, []
        for task in (*self.runners, *self.beats):
            if not task.done() or task in self.checked:
                continue
            self.checked.add(task)
            if task.cancelled():
                if task in self.runners:
                    errors.append(AssertionError("a chat runner was unexpectedly cancelled"))
            elif (error := task.exception()) is not None:
                errors.append(error)
            elif task in self.beats:
                errors.append(AssertionError("a heartbeat returned unexpectedly"))
        if len(errors) == 1:
            raise errors[0]
        if errors:
            raise BaseExceptionGroup("chat background work failed", errors)

    def runner(self, process, row):
        self.check()
        assert row.turn_id is not None
        task = process._tasks.get(row.id)
        assert task is not None, f"turn {row.turn_id} ended before readiness"
        assert process._runners[row.id].turn_id == row.turn_id, "the active turn changed"
        return task

    async def ready(self, process, harness, row):
        task = self.runner(process, row)
        assert self.harnesses[process] is harness
        try:
            await wait_parked(
                harness.boundary(row.turn_id),
                task,
                f"conversation {row.id}, turn {row.turn_id}",
            )
        finally:
            self.check()
        requests = [r for r in harness.requests if r.operation_key == row.turn_id]
        assert len(requests) == 1
        assert not requests[0].cancel.is_set()
        assert not harness.release.is_set()

    async def advance_stop(self, request):
        """Observe one attempt, including a retry caught inside the product."""
        (beat,) = self.beats
        (runner,) = self.runners
        sessions = self.world.deps.sessionmaker
        begin = sessions.begin

        @asynccontextmanager
        async def observed_transaction():
            try:
                async with begin() as db:
                    yield db
            except Exception as error:
                if asyncio.current_task() is beat:
                    self.errors.append(error)
                raise

        reached = asyncio.get_running_loop().create_future()
        self.next_sleep = reached
        try:
            with pytest.MonkeyPatch.context() as patch:
                patch.setattr(sessions, "begin", observed_transaction)
                self.tick.put_nowait(None)
                await asyncio.wait((reached, beat, runner), return_when=asyncio.FIRST_COMPLETED)
            self.check()
            assert reached.done(), "heartbeat ended before completing the released attempt"
            assert self.heartbeat_count == 2, "one release must advance exactly one heartbeat"
            assert request.cancel.is_set(), "heartbeat retried without observing the stop"
        finally:
            self.next_sleep = None
            reached.cancel()

    async def join(self, process):
        self.check()
        harness = self.harnesses[process]
        tasks = tuple(process._tasks.values())
        assert harness.release.is_set() or all(
            runner.cancel.is_set() for runner in process._runners.values()
        ), "joining a provider that has neither been released nor cancelled"
        self.joining.add(process)
        try:
            if tasks:
                await asyncio.wait(tasks)
            self.check()
            assert not process._tasks, "a completed runner stayed registered"
            assert not process._runners, "a completed turn stayed registered"
        finally:
            self.joining.remove(process)

    async def close(self):
        for harness in self.harnesses.values():
            harness.release.set()

        # A task cancelled before its first instruction cannot unregister itself.
        # Join the retained tasks even when the product registry is wrong.
        await asyncio.gather(*self.runners, return_exceptions=True)
        for beat in self.beats:
            if not beat.done():
                beat.cancel()
        await asyncio.gather(*self.beats, return_exceptions=True)

        waiters = {task for harness in self.harnesses.values() for task in harness.waiters}
        for task in waiters:
            task.cancel()
        await asyncio.gather(*waiters, return_exceptions=True)

        self.check()
        assert not waiters, "a provider returned without joining its waiters"
        for process in self.harnesses:
            assert not process._tasks, "a chat task stayed registered after cleanup"
            assert not process._runners, "a chat runner stayed registered after cleanup"


@asynccontextmanager
async def owned_chats(world, engine, monkeypatch):
    work = ChatWork(world)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    with monkeypatch.context() as patch:
        patch.setattr(world.deps, "sessionmaker", sessions)
        patch.setattr(chats, "asyncio", work)
        try:
            yield work
        finally:
            cleanup = asyncio.create_task(work.close())
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                await cleanup
                raise


@pytest_asyncio.fixture
async def turns(world, db_committing_engine, monkeypatch):
    async with owned_chats(world, db_committing_engine, monkeypatch) as work:
        yield work


async def test_a_failed_assertion_releases_every_chat_runner(
    world, db_committing_engine, monkeypatch
):
    with pytest.raises(AssertionError, match="deliberate failure"):
        async with owned_chats(world, db_committing_engine, monkeypatch) as work:
            stopped = Harness()
            gone = work.process(stopped)
            rows = [
                await gone.start(world.caller, agent_name="helper", message=message)
                for message in "abc"
            ]
            for row in rows:
                await work.ready(gone, stopped, row)
            waiters = tuple(stopped.waiters)
            assert len(waiters) == 6
            assert len(work.runners) == 3
            assert len(work.beats) == 3
            assert all(not task.done() for task in (*waiters, *work.runners, *work.beats))
            raise AssertionError("deliberate failure")

    assert stopped.release.is_set()
    assert not stopped.waiters
    assert all(task.done() for task in waiters)
    assert len(work.runners) == 3
    assert all(task.done() for task in work.runners)
    assert len(work.beats) == 3
    assert all(task.done() for task in work.beats)
    assert not gone._tasks
    assert not gone._runners


async def test_a_cancelled_harness_joins_its_waiters():
    harness = Harness()
    waiters = ()
    finished_at_return = []

    async def on_session(session_id):
        assert session_id == "session-1"

    request = SimpleNamespace(
        caller=SimpleNamespace(external_user_id="ann"),
        operation_key="cancelled-turn",
        cancel=asyncio.Event(),
        on_session=on_session,
    )

    async def drive():
        steering.begin()
        try:
            await harness(cast(TurnDeps, None), cast(DriveRequest, request))
        finally:
            finished_at_return.extend(task.done() for task in waiters)

    owner = asyncio.create_task(drive())
    try:
        await wait_parked(harness.boundary(request.operation_key), owner, "provider waiters")
        waiters = tuple(harness.waiters)
        assert len(waiters) == 2
        assert all(not task.done() for task in waiters)
        owner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await owner
        assert finished_at_return == [True, True]
        assert not harness.waiters
    finally:
        harness.release.set()
        owner.cancel()
        await asyncio.gather(owner, return_exceptions=True)
        for task in waiters:
            task.cancel()
        await asyncio.gather(*waiters, return_exceptions=True)


async def test_a_conversation_runs_its_turns_on_one_session_and_keeps_their_cost(world) -> None:
    harness = Harness()
    harness.release.set()
    agent_chats = AgentChats(world.deps, drive=harness)
    row = await agent_chats.start(world.caller, agent_name="helper", message="hi", wait=True)
    assert (row.status, row.session_id, row.cost_usd) == ("idle", "session-1", Decimal("1.5")), (
        "the turn ends idle on its session, its debit shown before markup"
    )
    assert await world.debits[0](8.0), "a cost settled after the turn is written while it is last"
    row = await agent_chats.continue_(
        row.tenant_id, row.id, account_id=world.account.id, message="more", wait=True
    )
    assert [r.reuse_existing for r in harness.requests] == [False, True], "one session"
    assert row.cost_usd == Decimal("1.5") and await world.debits[0](8.0), (
        "a late cost is kept with its own turn"
    )
    async with world.deps.sessionmaker() as db:
        latest = await conversations.get(db, tenant_id=row.tenant_id, conversation_id=row.id)
    assert latest is not None and latest.cost_usd == Decimal("1.5"), "never a later turn's"
    world.current["admission"] = replace(
        world.current["admission"], backend_revision=revision("selfhosted", "selfhosted.loop", "m2")
    )
    with pytest.raises(ConversationRefused) as refused:
        await agent_chats.continue_(row.tenant_id, row.id, account_id=world.account.id, message="x")
    assert refused.value.reason == "agent_changed", "a changed agent is never continued"
    with pytest.raises(ConversationRefused) as stranger:
        await agent_chats.continue_(row.tenant_id, row.id, account_id=row.tenant_id, message="x")
    assert stranger.value.reason == "not_found", "only its own account continues it"


async def test_a_replys_charts_stay_with_the_conversation_until_the_next_reply(world) -> None:
    harness = Harness()
    harness.release.set()
    chart = png_bytes()
    harness.outputs = SessionOutputs({"chart.png": chart, "data.csv": b"a,b"})
    agent_chats = AgentChats(world.deps, drive=harness)
    row = await agent_chats.start(world.caller, agent_name="helper", message="hi", wait=True)
    kept = [(c.display_filename, c.content) for c in await agent_chats.charts(row)]
    assert kept == [("chart.png", chart)], "the reply's chart is kept with the conversation"
    assert list(harness.outputs.files) == ["data.csv"], "any other file stays with the agent"
    harness.outputs = None
    row = await agent_chats.continue_(
        row.tenant_id, row.id, account_id=world.account.id, message="more", wait=True
    )
    assert await agent_chats.charts(row) == [], "the next reply has none of the last one's"


async def test_a_report_bundle_rides_with_the_turns_until_one_ends(world) -> None:
    from .turn.test_selfhosted_host import agent_chat_request

    harness = Harness()
    harness.release.set()
    world.current["admission"] = replace(
        world.current["admission"], request=agent_chat_request("plain")[0]
    )
    fail = {"next": True}

    async def drive(deps: TurnDeps, request: DriveRequest) -> TurnState:
        if fail.pop("next", False):
            await request.on_session("session-1")
            raise RuntimeError("the provider failed")
        return await harness(deps, request)

    agent_chats = AgentChats(world.deps, drive=drive, clock=lambda: NOW)
    tenant_id = world.account.tenant_id
    owner = str(
        derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=world.current["admission"].agent.id)
    )
    keep = {"tenant_id": tenant_id, "agent_id": owner, "sha256": "a" * 64}
    async with world.deps.sessionmaker.begin() as db:
        bundle = await conversations.put_bundle(
            db, **keep, content=b"\x1f\x8barchive", expires_at=NOW + timedelta(days=1)
        )
        gone = await conversations.put_bundle(
            db, **keep, content=b"x", expires_at=NOW - timedelta(seconds=1)
        )
    args = {"agent_name": "helper", "message": "read it", "wait": True}
    row = await agent_chats.start(world.caller, bundle_id=bundle.id, **args)
    assert row.status == "failed" and row.bundle_id == bundle.id, "a failed turn keeps its bundle"
    row = await agent_chats.continue_(
        tenant_id, row.id, account_id=world.account.id, message="again", wait=True
    )
    files = [request.files for request in harness.requests]
    assert [await f.read() for f in files[0]] == [b"\x1f\x8barchive"], "the next turn carries it"
    assert files[0][0].name == "bundle.tar.gz", "as a file of the workspace"
    assert row.status == "idle" and row.bundle_id is None, "a turn that ends frees the row of it"
    row = await agent_chats.continue_(
        tenant_id, row.id, account_id=world.account.id, message="more", wait=True
    )
    assert harness.requests[-1].files == (), "later turns carry none"
    assert row.isolated, "a conversation started with a bundle stays marked"
    assert all(r.admission.request.isolated_chat for r in harness.requests), "each turn isolated"
    row = await agent_chats.start(world.caller, bundle_id=gone.id, **args)
    assert (row.status, row.error) == ("failed", chats.BUNDLE_EXPIRED), "an expired one is refused"
    assert len(harness.requests) == 2, "and nothing was sent"
    row = await agent_chats.start(world.caller, **args)
    assert not row.isolated and not harness.requests[-1].admission.request.isolated_chat, (
        "one started without a bundle runs as any other"
    )


async def test_a_message_sent_meanwhile_is_steered_or_runs_next(world, turns) -> None:
    harness = Harness()
    agent_chats = turns.process(harness)
    row = await agent_chats.start(world.caller, agent_name="helper", message="first")
    await turns.ready(agent_chats, harness, row)
    key = {"account_id": world.account.id}
    await agent_chats.continue_(row.tenant_id, row.id, **key, message="steered")
    harness.take = False
    queued = await agent_chats.continue_(row.tenant_id, row.id, **key, message="later")
    assert harness.steered == ["steered"], "the running turn took the first"
    assert queued.status == "running" and queued.next_message == "later"
    assert queued.next_turn_id is not None
    assert queued.processed_offers == {}, "the sender consumed its definitive receipt"
    harness.release.set()
    await turns.join(agent_chats)
    messages = [request.message for request in harness.requests]
    assert messages == ["first", "later"], "the one it never took runs next"
    done = await agent_chats.get(row.tenant_id, row.id)
    assert done is not None and done.status == "idle", "then the conversation rests"


async def test_a_late_taken_input_removes_only_its_mcp_follow_up(world, turns) -> None:
    harness = Harness()
    agent_chats = turns.process(harness)
    row = await agent_chats.start(world.caller, agent_name="helper", message="first")
    await turns.ready(agent_chats, harness, row)
    key = {"account_id": world.account.id}
    harness.lose_offer = True
    queued = await agent_chats.continue_(row.tenant_id, row.id, **key, message="taken late")
    assert queued.next_message == "taken late"
    assert queued.next_turn_id is not None
    runner = agent_chats._runners[row.id]
    assert runner.reply is not None
    runner.reply.confirm(queued.next_turn_id)
    async with world.deps.sessionmaker.begin() as db:
        await conversations.record_processed_offer(
            db,
            tenant_id=row.tenant_id,
            conversation_id=row.id,
            key=queued.next_turn_id,
            text="taken late",
        )
    harness.lose_offer = False
    harness.take = False
    await agent_chats.continue_(row.tenant_id, row.id, **key, message="still waiting")
    harness.release.set()
    await turns.join(agent_chats)
    assert [request.message for request in harness.requests] == ["first", "still waiting"]


async def test_mcp_keeps_the_receipt_of_the_reply_it_offered_to(world, turns) -> None:
    harness = Harness()
    harness.offer_gate = asyncio.Event()
    agent_chats = turns.process(harness)
    row = await agent_chats.start(world.caller, agent_name="helper", message="first")
    await turns.ready(agent_chats, harness, row)
    sending = asyncio.create_task(
        agent_chats.continue_(
            row.tenant_id, row.id, account_id=world.account.id, message="processed late"
        )
    )
    await harness.offer_entered.wait()
    runner = agent_chats._runners[row.id]
    reply = runner.reply
    assert reply is not None
    runner.reply = steering.begin()  # another turn may bind while the offer returns
    harness.offer_gate.set()
    queued = await sending
    assert queued.next_message is None and queued.processed_offers == {}
    runner.reply = reply
    harness.release.set()
    await turns.join(agent_chats)
    assert [request.message for request in harness.requests] == ["first"]


async def test_refused_successor_keeps_an_active_senders_receipt(world, turns, monkeypatch) -> None:
    harness = Harness()
    agent_chats = turns.process(harness)
    row = await agent_chats.start(world.caller, agent_name="helper", message="A")
    await turns.ready(agent_chats, harness, row)
    sessions = world.deps.sessionmaker
    sender_parked, release_sender = asyncio.Event(), asyncio.Event()
    sending: asyncio.Task[Any] | None = None

    class GatedSessions:
        def __call__(self):
            return sessions()

        def __getattr__(self, name: str) -> Any:
            return getattr(sessions, name)

        @asynccontextmanager
        async def begin(self):
            if asyncio.current_task() is sending:
                sender_parked.set()
                await release_sender.wait()
            async with sessions.begin() as db:
                yield db

    world.deps.sessionmaker = GatedSessions()
    sending = asyncio.create_task(
        agent_chats.continue_(row.tenant_id, row.id, account_id=world.account.id, message="B")
    )
    await sender_parked.wait()  # B has a committed processed receipt, before its row decision.
    reply = agent_chats._runners[row.id].reply
    assert reply is not None
    (offer_key,) = reply._offers
    async with sessions.begin() as db:
        queued = await conversations.queue_next(
            db,
            tenant_id=row.tenant_id,
            conversation_id=row.id,
            turn_id="C",
            message="C",
            sender=conversations.Sender(
                platform="discord", external_user_id="revoked", surface="agent_chat"
            ),
            now=NOW,
        )
        assert queued is not None
    prior = chats.admit

    async def refuse_c(deps: Any, **kw: Any) -> Admission:
        if kw.get("external_user_id") == "revoked":
            raise AdmissionDenied(reason="invoker_not_allowed")
        return await prior(deps, **kw)

    monkeypatch.setattr(chats, "admit", refuse_c)
    harness.release.set()
    await turns.join(agent_chats)
    release_sender.set()
    sent = await sending
    await turns.join(agent_chats)
    assert sent.next_message is None
    assert [request.message for request in harness.requests] == ["A"], (
        "B's committed receipt survives C's refused admission"
    )
    assert offer_key not in sent.processed_offers, "B's sender consumes its receipt"


@pytest.mark.parametrize("proof", ["receipt", "event"])
async def test_sender_rechecks_proof_after_reply_finishes_before_row_lock(
    world, turns, proof
) -> None:
    """Settlement starts after the unlocked check but before the sender's row lock."""
    key = {"tenant_id": world.account.tenant_id, "conversation_id": uuid.uuid4()}
    async with world.deps.sessionmaker.begin() as db:
        await conversations.create(
            db,
            **key,
            account_id=world.account.id,
            external_user_id="ann",
            agent_id="agent",
            agent_name="helper",
            platform="discord",
            channel_id="channel",
            surface="agent_chat",
            personal_memory=False,
            billing_exempt=None,
            agent_revision=chats.agent_revision(world.current["admission"]),
            title=None,
            now=NOW,
        )
        row = await conversations.begin_turn(db, **key, turn_id="first", message="first", now=NOW)
        await conversations.set_session(db, **key, session_id="session-1")
    assert row is not None
    await PostgresStateStore(world.deps.sessionmaker).put_binding(
        ProviderBinding(
            id="binding-" + uuid.uuid4().hex,
            thread=ThreadRef(
                channel=ChannelRef(
                    tenant_id=str(row.tenant_id), platform="discord", channel_id="channel"
                ),
                thread_id=chats.agent_chat_scope(row.id),
            ),
            provider="selfhosted",
            profile="selfhosted.loop",
            native_refs={"session": "session-1"},
            generation=1,
            config_revision=0,
        ),
        expected_generation=0,
    )
    first_answer, requery_entered, requery_release = (
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
    )
    attempts = 0

    async def steer(text: str, offer_key: str, media: Any) -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            first_answer.set()
            raise ConnectionError("harness answer lost")
        requery_entered.set()
        await requery_release.wait()
        return "processed" if proof == "receipt" else "queued"

    async def end() -> None:
        return None

    reply = steering.begin()
    assert steering.bind("ann", "session-1") is reply
    reply.open("session-1", steer, end)

    async def persist_processed(offer_key: str, text: str) -> None:
        async with sessions.begin() as db:
            await conversations.record_processed_offer(db, **key, key=offer_key, text=text)

    reply.persist_processed = persist_processed
    harness = Harness()
    harness.release.set()
    agent_chats = turns.process(harness)
    agent_chats._runners[key["conversation_id"]] = chats._Runner("first", reply=reply)
    sessions = world.deps.sessionmaker
    entered, release, decided = asyncio.Event(), asyncio.Event(), asyncio.Event()
    armed = asyncio.Event()
    sending: asyncio.Task[Any] | None = None

    class GatedSessions:
        def __call__(self):
            return sessions()

        def __getattr__(self, name: str) -> Any:
            return getattr(sessions, name)

        @asynccontextmanager
        async def begin(self):
            gated = armed.is_set() and asyncio.current_task() is sending
            if gated:
                entered.set()
                await release.wait()
            try:
                async with sessions.begin() as db:
                    yield db
            finally:
                if gated:
                    decided.set()

    world.deps.sessionmaker = GatedSessions()
    sending = asyncio.create_task(
        agent_chats._send(
            row,
            world.current["admission"],
            world.caller,
            "taken before lock",
            lifecycle=None,
            wait=False,
        )
    )
    await first_answer.wait()
    armed.set()
    await entered.wait()
    offer_key = next(iter(reply._offers))
    settling = asyncio.create_task(reply.settle())
    await requery_entered.wait()
    async with sessions.begin() as db:
        finished = await conversations.finish_turn(
            db, **key, turn_id="first", error=None, cost_usd=None, now=NOW
        )
    assert finished is not None and finished.status == "idle"
    release.set()
    await decided.wait()  # the old code committed a second claim before proof arrived
    if proof == "event":
        async with sessions.begin() as db:
            db.add_all(
                [
                    Journal(
                        session_id="session-1",
                        sequence=sequence,
                        tenant_id=row.tenant_id,
                        source_key=source,
                        revision=0,
                        preview=False,
                        event=event,
                    )
                    for sequence, source, event in (
                        (
                            0,
                            "selfhosted:message:steer:" + offer_key,
                            {
                                "type": "user.message",
                                "payload": {
                                    "input_id": offer_key,
                                    "mode": "steer",
                                    "content": [{"type": "text", "text": "taken before lock"}],
                                },
                                "native": {"event_type": "user_input"},
                            },
                        ),
                        (
                            1,
                            "selfhosted:taken:" + offer_key,
                            {
                                "type": "native.daimon.steer_taken",
                                "payload": {
                                    "key": offer_key,
                                    "input_id": offer_key,
                                },
                            },
                        ),
                    )
                ]
            )
        reply.confirm(offer_key)
    requery_release.set()
    await settling
    sent = await sending
    if not agent_chats._tasks:
        agent_chats._runners.pop(key["conversation_id"], None)
    await turns.join(agent_chats)
    assert sent.status == "idle"
    assert not harness.requests, "the already answered message starts no new reply"


async def test_a_queued_key_between_an_early_read_and_finish_is_checked(world) -> None:
    conversation_id = uuid.uuid4()
    key = {"tenant_id": world.account.tenant_id, "conversation_id": conversation_id}
    async with world.deps.sessionmaker.begin() as db:
        await conversations.create(
            db,
            **key,
            account_id=world.account.id,
            external_user_id="ann",
            agent_id="agent",
            agent_name="helper",
            platform="discord",
            channel_id="channel",
            surface="agent_chat",
            personal_memory=False,
            billing_exempt=None,
            agent_revision="revision",
            title=None,
            now=NOW,
        )
        await conversations.begin_turn(db, **key, turn_id="first", message="first", now=NOW)
    read_done, finish_allowed = asyncio.Event(), asyncio.Event()

    async def finish() -> chats.AgentChatConversationRow | None:
        async with world.deps.sessionmaker() as db:
            early = await conversations.get(db, **key)
            assert early is not None and early.next_message is None
        read_done.set()
        await finish_allowed.wait()
        async with world.deps.sessionmaker.begin() as db:
            return await conversations.finish_turn(
                db, **key, turn_id="first", error=None, cost_usd=None, now=NOW
            )

    finishing = asyncio.create_task(finish())
    await read_done.wait()
    async with world.deps.sessionmaker.begin() as db:
        await conversations.queue_next(
            db, **key, turn_id="late", message="late", offer_key="late", now=NOW
        )
    finish_allowed.set()
    following = await finishing
    assert following is not None and (following.turn_id, following.message) == ("late", "late")


async def test_successor_finishes_a_prior_replys_unsettled_offer_without_sticking(
    world, turns, monkeypatch
) -> None:
    """The successor has no offers of its own, yet must resolve the previous one's key."""
    monkeypatch.setattr(steering, "_ASKS", 1)
    key = {"tenant_id": world.account.tenant_id, "conversation_id": uuid.uuid4()}
    async with world.deps.sessionmaker.begin() as db:
        await conversations.create(
            db,
            **key,
            account_id=world.account.id,
            external_user_id="ann",
            agent_id="agent",
            agent_name="helper",
            platform="discord",
            channel_id="channel",
            surface="agent_chat",
            personal_memory=False,
            billing_exempt=None,
            agent_revision=chats.agent_revision(world.current["admission"]),
            title=None,
            now=NOW,
        )
        await conversations.begin_turn(db, **key, turn_id="A", message="A", now=NOW)
        await conversations.queue_next(db, **key, turn_id="B", message="B", offer_key="B", now=NOW)
        await db.execute(
            update(AgentChatConversation)
            .where(AgentChatConversation.id == key["conversation_id"])
            .values(runner_seen_at=NOW - timedelta(days=1))
        )

    async def queued(text: str, offer_key: str, media: Any) -> str:
        return "queued"

    async def end() -> None:
        return None

    reply = steering.begin()
    assert steering.bind("ann", "session-1") is reply
    reply.open("session-1", queued, end)
    await steering.offer(reply, "ann", "B", "B")
    await reply.settle()
    harness = Harness()
    harness.release.set()
    agent_chats = turns.process(harness)
    stale = await agent_chats.get(**key)
    assert stale is not None and await agent_chats.reattach(stale)
    await turns.join(agent_chats)
    done = await agent_chats.get(**key)
    assert done is not None and done.status == "idle"
    assert [request.message for request in harness.requests] == ["A", "B"]


async def test_processed_offer_after_successor_starts_is_not_queued(world, turns) -> None:
    harness = Harness()
    harness.offer_gate = asyncio.Event()
    agent_chats = turns.process(harness)
    row = await agent_chats.start(world.caller, agent_name="helper", message="first")
    await turns.ready(agent_chats, harness, row)
    key = {"tenant_id": row.tenant_id, "conversation_id": row.id}
    async with world.deps.sessionmaker.begin() as db:
        await conversations.queue_next(db, **key, turn_id="successor", message="A", now=NOW)
    sending = asyncio.create_task(
        agent_chats.continue_(row.tenant_id, row.id, account_id=world.account.id, message="B")
    )
    await harness.offer_entered.wait()
    async with world.deps.sessionmaker.begin() as db:
        successor = await conversations.finish_turn(
            db, **key, turn_id=row.turn_id or "", error=None, cost_usd=None, now=NOW
        )
    assert successor is not None and successor.turn_id == "successor"
    harness.offer_gate.set()
    sent = await sending
    assert sent.turn_id == "successor" and sent.next_message is None
    harness.release.set()
    await turns.join(agent_chats)


@pytest.mark.parametrize("proof", ["event", "raw_event", "processed_receipt"])
async def test_a_restarted_mcp_queue_reads_taken_proof_before_starting_a_reply(
    world, db_session_factory, proof
) -> None:
    conversation_id = uuid.uuid4()
    key = {"tenant_id": world.account.tenant_id, "conversation_id": conversation_id}
    session_id = "session-" + uuid.uuid4().hex
    async with db_session_factory.begin() as db:
        await conversations.create(
            db,
            **key,
            account_id=world.account.id,
            external_user_id="ann",
            agent_id="agent",
            agent_name="helper",
            platform="discord",
            channel_id="channel",
            surface="agent_chat",
            personal_memory=False,
            billing_exempt=None,
            agent_revision="revision",
            title=None,
            now=NOW,
        )
        await conversations.begin_turn(db, **key, turn_id="first", message="first", now=NOW)
        await conversations.set_session(db, **key, session_id=session_id)
        await conversations.queue_next(
            db,
            **key,
            turn_id="taken",
            message="taken late",
            offer_key="taken",
            receipt_processed=proof == "processed_receipt",
            now=NOW,
        )
        await conversations.queue_next(
            db, **key, turn_id="waiting", message="still waiting", now=NOW
        )
    channel = ChannelRef(tenant_id=str(world.account.tenant_id), platform="discord", channel_id="c")
    await PostgresStateStore(db_session_factory).put_binding(
        ProviderBinding(
            id="binding-" + uuid.uuid4().hex,
            thread=ThreadRef(channel=channel, thread_id=chats.agent_chat_scope(conversation_id)),
            provider="selfhosted",
            profile="selfhosted.loop",
            native_refs={"session": session_id},
            generation=1,
            config_revision=0,
        ),
        expected_generation=0,
    )
    assert not steering.take_processed("taken"), "the resumed process has no in-memory fact"
    if proof in ("event", "raw_event"):
        async with db_session_factory.begin() as db:
            db.add(
                Journal(
                    session_id=session_id,
                    sequence=0,
                    tenant_id=world.account.tenant_id,
                    source_key=(
                        "selfhosted:taken:taken" if proof == "event" else "harness:user_input:taken"
                    ),
                    revision=0,
                    preview=False,
                    event=(
                        {"type": "native.daimon.steer_taken"}
                        if proof == "event"
                        else {
                            "type": "user.message",
                            "payload": {"input_id": "taken", "content": [], "mode": "steer"},
                            "native": {"event_type": "user_input"},
                        }
                    ),
                )
            )
    async with db_session_factory.begin() as db:
        following = await conversations.finish_turn(
            db, **key, turn_id="first", error=None, cost_usd=None, now=NOW
        )
    assert following is not None
    if proof == "processed_receipt":
        assert (following.turn_id, following.message) == ("waiting", "still waiting")
    else:
        # A scalar queue cannot separate an older append from its first offer.
        assert (following.turn_id, following.message) == (
            "taken",
            "taken late\n\nstill waiting",
        )


async def test_reattach_keeps_a_receipt_lost_before_commit_uncertain(world, turns) -> None:
    """A receipt that was never saved cannot turn queued work into proof."""
    key = {"tenant_id": world.account.tenant_id, "conversation_id": uuid.uuid4()}
    async with world.deps.sessionmaker.begin() as db:
        await conversations.create(
            db,
            **key,
            account_id=world.account.id,
            external_user_id="ann",
            agent_id="agent",
            agent_name="helper",
            platform="discord",
            channel_id="channel",
            surface="agent_chat",
            personal_memory=False,
            billing_exempt=None,
            agent_revision=chats.agent_revision(world.current["admission"]),
            title=None,
            now=NOW,
        )
        await conversations.begin_turn(db, **key, turn_id="first", message="first", now=NOW)
        await conversations.set_session(db, **key, session_id="session-1")
        await conversations.queue_next(
            db, **key, turn_id="lost-receipt", message="follow-up", now=NOW
        )
        await db.execute(
            update(AgentChatConversation)
            .where(AgentChatConversation.id == key["conversation_id"])
            .values(runner_seen_at=NOW - timedelta(days=1))
        )
    processed, commit_gate = asyncio.Event(), asyncio.Event()

    async def delivered(text: str, offer_key: str, media: Any) -> str:
        assert (text, offer_key) == ("follow-up", "lost-receipt")
        processed.set()
        return "processed"

    async def end() -> None:
        return None

    async def lost_commit(offer_key: str, text: str) -> None:
        await commit_gate.wait()
        raise ConnectionError("the old process stopped before its receipt commit")

    old_reply = steering.begin()
    assert steering.bind("ann", "session-1") is old_reply
    old_reply.persist_processed = lost_commit
    old_reply.open("session-1", delivered, end)
    old_offer = asyncio.create_task(steering.offer(old_reply, "ann", "follow-up", "lost-receipt"))
    await processed.wait()
    async with world.deps.sessionmaker() as db:
        before = await conversations.get(db, **key)
    assert before is not None and before.processed_offers == {}
    commit_gate.set()
    with pytest.raises(ConnectionError, match="before its receipt commit"):
        await old_offer
    harness = Harness()
    restarted = turns.process(harness)
    row = await restarted.get(**key)
    assert row is not None and row.processed_offers == {}
    assert await restarted.reattach(row)
    await turns.ready(restarted, harness, row)
    harness.release.set()
    await turns.join(restarted)
    done = await restarted.get(**key)
    assert done is not None and done.status == "idle"
    assert done.next_message is None and done.processed_offers == {}
    assert [request.message for request in harness.requests] == ["first", "follow-up"]


@pytest.mark.parametrize(
    ("saved_offer", "recovery_processed"), [(False, False), (True, False), (True, True)]
)
async def test_reattached_turn_drops_a_follow_up_taken_before_its_marker(
    world, turns, monkeypatch, saved_offer, recovery_processed
) -> None:
    monkeypatch.setattr(steering, "_ASKS", 1)
    stopped = Harness()
    gone = turns.process(stopped)
    row = await gone.start(world.caller, agent_name="helper", message="first")
    await turns.ready(gone, stopped, row)
    assert row.turn_id is not None
    sender = row.sender
    assert sender is not None
    key = {"tenant_id": row.tenant_id, "conversation_id": row.id}
    channel = ChannelRef(tenant_id=str(row.tenant_id), platform="discord", channel_id="c")
    await PostgresStateStore(world.deps.sessionmaker).put_binding(
        ProviderBinding(
            id="binding-" + uuid.uuid4().hex,
            thread=ThreadRef(channel=channel, thread_id=chats.agent_chat_scope(row.id)),
            provider="selfhosted",
            profile="selfhosted.loop",
            native_refs={"session": "session-1"},
            generation=1,
            config_revision=0,
        ),
        expected_generation=0,
    )
    async with world.deps.sessionmaker.begin() as db:
        queued = await conversations.queue_next(
            db,
            **key,
            turn_id="taken",
            message="taken once",
            sender=sender,
            offer_key="taken",
            now=NOW,
        )
        assert queued is not None and queued.next_message == "taken once"
        db.add(
            Journal(
                session_id="session-1",
                sequence=0,
                tenant_id=row.tenant_id,
                source_key="harness:user_input:taken",
                revision=0,
                preview=False,
                event={
                    "type": "user.message",
                    "payload": {"input_id": "taken", "content": [], "mode": "steer"},
                    "native": {"event_type": "user_input"},
                },
            )
        )
        if saved_offer:
            db.add(
                Journal(
                    session_id="session-1",
                    sequence=1,
                    tenant_id=row.tenant_id,
                    source_key="selfhosted:message:steer:taken",
                    revision=0,
                    preview=False,
                    event={
                        "type": "user.message",
                        "payload": {
                            "input_id": "selfhosted:message:steer:taken",
                            "content": [{"type": "text", "text": "taken once"}],
                            "mode": "steer",
                        },
                    },
                )
            )
        marked = await conversations.heartbeat(
            db, **key, turn_id=row.turn_id, now=NOW - timedelta(minutes=5)
        )
        assert marked is not None
    resumed = Harness()
    resumed.refuse_offer = not recovery_processed
    resumed.take = recovery_processed
    resumed.release.set()
    sweeper = turns.process(resumed)
    assert await sweeper.reattach_stale() == 1
    await turns.join(sweeper)
    assert [request.message for request in resumed.requests] == (
        ["first"] if saved_offer else ["first", "taken once"]
    )
    assert resumed.steered == (["taken once"] if recovery_processed else [])
    assert set(resumed.offered) == ({("taken once", "taken")} if saved_offer else set())
    current = await sweeper.get(row.tenant_id, row.id)
    assert current is not None and current.status == "idle"
    assert current.processed_offers == {}, "completed recovery has no sender waiting"
    stopped.release.set()
    await turns.join(gone)


@pytest.mark.parametrize("revoked_sender", [False, True])
async def test_reattach_keeps_uncertain_queued_work_for_its_own_admission(
    world, turns, monkeypatch, revoked_sender
) -> None:
    """A taken A without a local offer record cannot prove B was taken too."""
    key = {"tenant_id": world.account.tenant_id, "conversation_id": uuid.uuid4()}
    async with world.deps.sessionmaker.begin() as db:
        await conversations.create(
            db,
            **key,
            account_id=world.account.id,
            external_user_id="ann",
            agent_id="agent",
            agent_name="helper",
            platform="discord",
            channel_id="channel",
            surface="agent_chat",
            personal_memory=False,
            billing_exempt=None,
            agent_revision=chats.agent_revision(world.current["admission"]),
            title=None,
            now=NOW,
        )
        await conversations.begin_turn(db, **key, turn_id="first", message="first", now=NOW)
        await conversations.set_session(db, **key, session_id="session-1")
    channel = ChannelRef(tenant_id=str(key["tenant_id"]), platform="discord", channel_id="c")
    await PostgresStateStore(world.deps.sessionmaker).put_binding(
        ProviderBinding(
            id="binding-" + uuid.uuid4().hex,
            thread=ThreadRef(
                channel=channel, thread_id=chats.agent_chat_scope(key["conversation_id"])
            ),
            provider="selfhosted",
            profile="selfhosted.loop",
            native_refs={"session": "session-1"},
            generation=1,
            config_revision=0,
        ),
        expected_generation=0,
    )
    async with world.deps.sessionmaker.begin() as db:
        if revoked_sender:
            queued_sender = conversations.Sender(
                platform="discord", external_user_id="bob", surface="agent_chat"
            )
            await conversations.queue_next(
                db,
                **key,
                turn_id="B",
                message="B",
                sender=queued_sender,
                now=NOW,
            )
        else:
            await conversations.queue_next(db, **key, turn_id="A", message="A", now=NOW)
            await conversations.queue_next(db, **key, turn_id="B", message="B", now=NOW)
            # The harness took A, but the answer and local text write were lost.
            db.add(
                Journal(
                    session_id="session-1",
                    sequence=0,
                    tenant_id=key["tenant_id"],
                    source_key="harness:user_input:A",
                    revision=0,
                    preview=False,
                    event={
                        "type": "user.message",
                        "payload": {"input_id": "A", "content": [], "mode": "steer"},
                        "native": {"event_type": "user_input"},
                    },
                )
            )
        await db.execute(
            update(AgentChatConversation)
            .where(AgentChatConversation.id == key["conversation_id"])
            .values(runner_seen_at=NOW - timedelta(days=1))
        )
    if revoked_sender:
        prior = chats.admit

        async def refuse_revoked(deps: Any, **kw: Any) -> Admission:
            if kw.get("external_user_id") == "bob":
                raise AdmissionDenied(reason="invoker_not_allowed")
            return await prior(deps, **kw)

        monkeypatch.setattr(chats, "admit", refuse_revoked)
    harness = Harness()
    harness.release.set()
    restarted = turns.process(harness)
    assert await restarted.reattach_stale() == 1
    await turns.join(restarted)
    assert harness.steered == [], "an unproven queue is never re-offered"
    done = await restarted.get(**key)
    assert done is not None
    if revoked_sender:
        assert [request.message for request in harness.requests] == ["first"]
        assert done.status == "failed"
    else:
        assert [request.message for request in harness.requests] == ["first", "A\n\nB"]
        assert done.status == "idle"


async def test_recovery_offer_uses_the_opener_bound_to_the_running_reply(world, turns) -> None:
    key = {"tenant_id": world.account.tenant_id, "conversation_id": uuid.uuid4()}
    other_surface = conversations.Sender(platform="slack", external_user_id="U2", surface="web")
    async with world.deps.sessionmaker.begin() as db:
        await conversations.create(
            db,
            **key,
            account_id=world.account.id,
            external_user_id="ann",
            agent_id="agent",
            agent_name="helper",
            platform="discord",
            channel_id="channel",
            surface="agent_chat",
            personal_memory=False,
            billing_exempt=None,
            agent_revision=chats.agent_revision(world.current["admission"]),
            title=None,
            now=NOW,
        )
        await conversations.begin_turn(
            db, **key, turn_id="first", message="first", sender=other_surface, now=NOW
        )
        await conversations.set_session(db, **key, session_id="session-1")
    await PostgresStateStore(world.deps.sessionmaker).put_binding(
        ProviderBinding(
            id="binding-" + uuid.uuid4().hex,
            thread=ThreadRef(
                channel=ChannelRef(
                    tenant_id=str(key["tenant_id"]), platform="discord", channel_id="channel"
                ),
                thread_id=chats.agent_chat_scope(key["conversation_id"]),
            ),
            provider="selfhosted",
            profile="selfhosted.loop",
            native_refs={"session": "session-1"},
            generation=1,
            config_revision=0,
        ),
        expected_generation=0,
    )
    async with world.deps.sessionmaker.begin() as db:
        queued = await conversations.queue_next(
            db,
            **key,
            turn_id="follow-up",
            message="follow-up",
            sender=other_surface,
            offer_key="follow-up",
            now=NOW,
        )
        assert queued is not None
        db.add(
            Journal(
                session_id="session-1",
                sequence=0,
                tenant_id=key["tenant_id"],
                source_key="selfhosted:message:steer:follow-up",
                revision=0,
                preview=False,
                event={
                    "type": "user.message",
                    "payload": {
                        "input_id": "follow-up",
                        "mode": "steer",
                        "content": [{"type": "text", "text": "follow-up"}],
                    },
                },
            )
        )
        await db.execute(
            update(AgentChatConversation)
            .where(AgentChatConversation.id == key["conversation_id"])
            .values(runner_seen_at=NOW - timedelta(days=1))
        )
    harness = Harness()
    harness.release.set()
    restarted = turns.process(harness)
    assert await restarted.reattach_stale() == 1
    await turns.join(restarted)
    assert harness.offered == [("follow-up", "follow-up")]
    assert [request.message for request in harness.requests] == ["first"]


@pytest.mark.parametrize(("route", "answer_lost", "order"), offer_orders())
async def test_generated_mcp_offer_orders_start_one_reply_per_message(
    world, route, answer_lost, order
) -> None:
    """The send stores an uncertain offer before a later proof, then the store starts once."""
    conversation_id = uuid.uuid4()
    key = {"tenant_id": world.account.tenant_id, "conversation_id": conversation_id}
    async with world.deps.sessionmaker.begin() as db:
        await conversations.create(
            db,
            **key,
            account_id=world.account.id,
            external_user_id="ann",
            agent_id="agent",
            agent_name="helper",
            platform="discord",
            channel_id="channel",
            surface="agent_chat",
            personal_memory=False,
            billing_exempt=None,
            agent_revision="revision",
            title=None,
            now=NOW,
        )
        row = await conversations.begin_turn(db, **key, turn_id="first", message="first", now=NOW)
        await conversations.set_session(db, **key, session_id="s")
    assert row is not None
    entered, answer_gate, answered = asyncio.Event(), asyncio.Event(), asyncio.Event()
    ended = False
    journal: dict[str, Event] = {}

    async def send(text: str, offer_key: str, media: Any) -> str:
        entered.set()
        await answer_gate.wait()
        answered.set()
        if ended:
            raise ConnectionError("turn ended")
        if answer_lost:
            raise ConnectionError("harness answer lost")
        return "processed"

    async def end() -> None:
        nonlocal ended
        ended = True

    reply = steering.begin()
    assert steering.bind("ann", "s", profile="selfhosted.loop") is reply
    reply.open("s", send, end)

    async def persist_processed(offer_key: str, text: str) -> None:
        async with world.deps.sessionmaker.begin() as db:
            await conversations.record_processed_offer(db, **key, key=offer_key, text=text)

    reply.persist_processed = persist_processed
    agent_chats = AgentChats(world.deps)
    runner = chats._Runner("first", reply=reply)
    agent_chats._runners[conversation_id] = runner
    sending = asyncio.create_task(
        agent_chats._send(
            row, world.current["admission"], world.caller, "also this", lifecycle=None, wait=False
        )
    )
    await entered.wait()
    offer_key = next(iter(reply._offers))
    await PostgresStateStore(world.deps.sessionmaker).put_binding(
        ProviderBinding(
            id="binding-" + uuid.uuid4().hex,
            thread=ThreadRef(
                channel=ChannelRef(
                    tenant_id=str(row.tenant_id), platform="discord", channel_id="c"
                ),
                thread_id=chats.agent_chat_scope(conversation_id),
            ),
            provider="selfhosted",
            profile="selfhosted.loop",
            native_refs={"session": "s"},
            generation=1,
            config_revision=0,
        ),
        expected_generation=0,
    )

    class Events:
        def steer_key(self, session: ResourceRef, input_id: str) -> str | None:
            return offer_key if input_id == offer_key else None

    class JournalEdge:
        async def record(self, session: ResourceRef, event: Event, *, source_key=None) -> None:
            if source_key not in journal:
                journal[source_key] = event
                async with world.deps.sessionmaker.begin() as db:
                    db.add(
                        Journal(
                            session_id="s",
                            sequence=len(journal) - 1,
                            tenant_id=row.tenant_id,
                            source_key=source_key or event.id,
                            revision=0,
                            preview=False,
                            event=event.model_dump(mode="json"),
                        )
                    )

    session = ResourceRef(
        id="s",
        kind="session",
        provider="selfhosted",
        account_scope_id="t",
        tenant_id="t",
        account_id="a",
    )
    scope = Scope(tenant_id="t", account_id="a", principal_id="p", authorization_id="z")
    io = SelfHostedTurnIO(
        cast(
            Any,
            SimpleNamespace(
                events=Events(),
                capabilities=lambda: SimpleNamespace(profile_id="selfhosted.loop"),
            ),
        ),
        scope,
        session,
        persistence=cast(Any, JournalEdge()),
        root_turn_id="root",
    )
    io._steer_messages[offer_key] = UserMessage(content=(TextPart(text="also this"),), mode="steer")
    raw_event = selfhosted_state.message_event(
        session, UserMessage(content=(), mode="steer"), offer_key, cursor=None
    )
    input_event = raw_event.model_copy(
        update={
            "turn_id": "root",
            "payload": UserMessagePayload(input_id=offer_key, content=(), mode="steer").model_dump(
                mode="json"
            ),
            "native": raw_event.native.model_copy(update={"event_type": "user_input"}),
        }
    )
    settling: asyncio.Task[None] | None = None
    for event in order:
        if event == "answer":
            answer_gate.set()
            if settling is None or not settling.done():
                await answered.wait()
            if route == "none" or order.index("answer") < order.index("taken"):
                await sending  # the MCP caller has stored False before a late proof
        elif event == "taken":
            if route == "stream":
                await io.accept_record(input_event)
            else:
                await io._record_event(input_event)
        elif event == "complete":
            started = asyncio.Event()

            async def close(started: asyncio.Event = started) -> None:
                started.set()
                await reply.settle()

            settling = asyncio.create_task(close())
            await started.wait()
        else:
            assert settling is not None
            if sending.done():
                await settling
            elif not settling.done():
                settling.cancel()
            async with hang_limit("MCP offer settlement window"):
                await asyncio.gather(settling, return_exceptions=True)
    queued = await sending
    assert queued.next_turn_id == offer_key or queued.next_message is None
    for _ in range(2):
        try:
            async with world.deps.sessionmaker.begin() as db:
                following = await conversations.finish_turn(
                    db, **key, turn_id="first", error=None, cost_usd=None, now=NOW
                )
            break
        except conversations.UnsettledOffers as pending:
            for unresolved in pending.keys:
                await steering.resolve_unsettled(unresolved)
    assert following is not None
    taken = route != "none" or not answer_lost and order.index("answer") < order.index("window")
    assert (following.status == "idle") == taken
    assert len(following.turn_costs) == (1 if taken else 2), "only an untaken message starts again"
    assert len([event for event in journal.values() if event.type == "user.message"]) == (
        0 if route == "none" else 1
    )
    if route != "none":
        message = next(event for event in journal.values() if event.type == "user.message")
        assert [
            part.text for part in UserMessagePayload.model_validate(message.payload).content
        ] == ["also this"]


async def test_each_message_is_admitted_with_its_own_senders_role(
    world, turns, monkeypatch
) -> None:
    async def admit(deps: Any, **facts: Any) -> Admission:
        if "R1" not in facts["role_ids"]:
            raise AdmissionDenied(reason="invoker_not_allowed")
        return world.current["admission"]

    monkeypatch.setattr(chats, "admit", admit)
    harness = Harness()
    harness.take = False
    agent_chats = turns.process(harness)
    member = replace(world.caller, role_ids=("R1",))
    row = await agent_chats.start(member, agent_name="helper", message="first")
    await turns.ready(agent_chats, harness, row)
    key = {"account_id": world.account.id}
    await agent_chats.continue_(row.tenant_id, row.id, **key, message="later", role_ids=("R1",))
    with pytest.raises(AdmissionDenied):
        await agent_chats.continue_(row.tenant_id, row.id, **key, message="no role")
    harness.release.set()
    await turns.join(agent_chats)
    assert [r.message for r in harness.requests] == ["first", "later"], (
        "the queued message is admitted with the role its sender had"
    )
    assert [r.caller.role_ids for r in harness.requests] == [("R1",), ("R1",)]


async def stop_from_another_process(world, turns):
    harness = Harness()
    running = turns.process(harness)
    row = await running.start(world.caller, agent_name="helper", message="long")
    await turns.ready(running, harness, row)
    assert len(turns.beats) == 1
    await wait_parked(turns.sleeping, turns.beats[0], "heartbeat waiting")
    assert turns.heartbeat_count == 1
    elsewhere = turns.process(harness)
    assert await elsewhere.cancel(row.tenant_id, row.id), "a running turn is asked to stop"
    request = harness.requests[0]
    assert not request.cancel.is_set(), "the other process cannot set a local event"
    await turns.advance_stop(request)
    await turns.join(running)
    assert request.cancel.is_set()
    assert turns.heartbeat_count == 2
    assert not harness.release.is_set()
    done = await running.get(row.tenant_id, row.id)
    assert done is not None and (done.status, done.error) == ("idle", None)
    assert not await elsewhere.cancel(row.tenant_id, row.id), "nothing runs any more"


async def test_a_stop_reaches_the_turn_from_another_process(world, turns) -> None:
    await stop_from_another_process(world, turns)


async def test_a_failed_heartbeat_reports_the_error_before_joining(
    world, db_committing_engine, monkeypatch
):
    heartbeat = conversations.heartbeat
    failure = TimeoutError("released heartbeat failed")
    attempts = 0

    async def fail_once(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise failure
        return await heartbeat(*args, **kwargs)

    async def unexpected_join(process):
        pytest.fail("joined the runner before observing the failed heartbeat")

    async with owned_chats(world, db_committing_engine, monkeypatch) as work:
        monkeypatch.setattr(conversations, "heartbeat", fail_once)
        monkeypatch.setattr(work, "join", unexpected_join)
        with pytest.raises(TimeoutError, match="released heartbeat failed") as raised:
            await stop_from_another_process(world, work)
        assert raised.value is failure
        assert attempts == 1
        assert work.heartbeat_count == 2
        (harness,) = set(work.harnesses.values())
        (request,) = harness.requests
        assert not request.cancel.is_set()
        assert not harness.release.is_set()
        waiters = tuple(harness.waiters)
        assert len(waiters) == 2

    assert harness.release.is_set()
    assert all(task.done() for task in waiters)
    assert len(work.runners) == len(work.beats) == 1
    assert all(task.done() for task in (*work.runners, *work.beats))
    assert all(not process._tasks and not process._runners for process in work.harnesses)


@pytest.mark.parametrize(
    ("backend", "profile", "status"),
    [("selfhosted", "selfhosted.loop", "idle"), ("gemini", "gemini.inline_reuse", "failed")],
)
async def test_a_silent_runner_is_claimed_by_the_next_reader(
    world, turns, backend, profile, status
) -> None:
    world.current["admission"] = replace(
        world.current["admission"], backend_revision=revision(backend, profile, "gemini-3.8-flash")
    )
    stopped = Harness()
    gone = turns.process(stopped)
    row = await gone.start(world.caller, agent_name="helper", message="hi")
    await turns.ready(gone, stopped, row)
    assert row.turn_id is not None
    stale = NOW - timedelta(minutes=5)
    async with world.deps.sessionmaker.begin() as db:
        marked = await conversations.heartbeat(
            db, tenant_id=row.tenant_id, conversation_id=row.id, turn_id=row.turn_id, now=stale
        )
        assert marked is not None and marked.runner_seen_at == stale

    harness = Harness()
    harness.release.set()
    reader = turns.process(harness)
    news = await reader.news(row.tenant_id, row.id)
    await turns.join(reader)
    done = await reader.get(row.tenant_id, row.id)
    assert news is not None and done is not None and done.status == status, "claimed once"
    if status == "idle":
        (request,) = harness.requests
        assert (request.operation_key, request.reuse_existing) == (row.turn_id, True)
    else:
        assert done.error == chats.RESTARTED and not harness.requests
    stopped.release.set()
    await turns.join(gone)


async def test_openai_is_refused_as_its_shell_cannot_run_unwatched(world, monkeypatch) -> None:
    openai = replace(
        world.current["admission"],
        backend_revision=revision("openai", "openai.persistent_workspace"),
    )

    async def admit(deps: Any, **_: Any) -> Admission:
        return openai

    monkeypatch.setattr(chats, "admit", admit)
    with pytest.raises(AdmissionDenied) as refused:
        await AgentChats(world.deps).start(world.caller, agent_name="helper", message="hi")
    assert refused.value.detail == SHELL_UNATTENDED, "OpenAI stays refused unattended"


async def test_archive_releases_the_slot_of_its_scope_even_when_shared(
    world, db_session_factory
) -> None:
    harness = Harness()
    harness.release.set()
    agent_chats = AgentChats(world.deps, drive=harness)
    row = await agent_chats.start(world.caller, agent_name="helper", message="hi", wait=True)
    channel = ChannelRef(tenant_id=str(row.tenant_id), platform="discord", channel_id="any")
    # A shared slot has no account: a caller-slot lookup would never find it.
    slot = Slot(thread=ThreadRef(channel=channel, thread_id=chats.agent_chat_scope(row.id)))
    store = PostgresStateStore(db_session_factory)
    await store.put_binding(
        ProviderBinding(
            id=f"binding-{row.id}",
            thread=slot.thread,
            provider="selfhosted",
            profile="selfhosted.loop",
            native_refs={"session": "session-1"},
            generation=1,
            config_revision=0,
        ),
        expected_generation=0,
    )
    archived = await agent_chats.archive(row.tenant_id, row.id)
    assert archived is not None and archived.archived_at is not None, "archived"
    assert await store.get_binding(slot) is None, "its slot is released, not left bound"
    again = await agent_chats.archive(row.tenant_id, row.id)
    assert again is not None and again.archived_at == archived.archived_at, "archive is idempotent"


async def test_an_agents_threads_are_the_sessions_its_revisions_bind(
    world, db_session_factory
) -> None:
    tenant_id = world.account.tenant_id
    agent_id = uuid.uuid4()
    channel = ChannelRef(tenant_id=str(tenant_id), platform="slack", channel_id="C1")
    async with db_session_factory.begin() as db:
        agent_revision = await agent_backends.put_revision(
            db,
            tenant_id=tenant_id,
            agent_id=agent_id,
            local=1,
            backend="selfhosted",
            digest="d",
            previous_local=None,
            agent_name="helper",
            preview_digest="d",
        )
        await mux_state.put_config_revision(
            db,
            ConfigRevision.create(
                channel,
                1,
                resolve_default(
                    BackendConfig.model_validate(
                        {"backend": "selfhosted", "profile": "selfhosted.loop", "model": "m"}
                    )
                ),
            ),
            origin="agent",
            agent_revision=agent_revision,
        )
    for thread_id, config_revision in (("T1", 1), ("T2", 0)):
        await PostgresStateStore(db_session_factory).put_binding(
            ProviderBinding(
                id=f"binding-{thread_id}",
                thread=ThreadRef(channel=channel, thread_id=thread_id),
                provider="selfhosted",
                profile="selfhosted.loop",
                native_refs={"session": f"session-{thread_id}"},
                generation=1,
                config_revision=config_revision,
            ),
            expected_generation=0,
        )
    async with db_session_factory.begin() as db:
        await db.execute(
            text(
                'UPDATE journal_session SET projection = \'{"state": "running"}\'::jsonb'
                " WHERE session_id = 'session-T1'"
            )
        )
    async with db_session_factory() as db:
        found = await mux_state.agent_threads(db, tenant_id=tenant_id, agent_id=agent_id)
        other = await mux_state.agent_threads(db, tenant_id=tenant_id, agent_id=uuid.uuid4())
    assert [(t.session_id, t.channel_id, t.thread_id, t.state) for t in found] == [
        ("session-T1", "C1", "T1", "running")
    ], "only the thread bound to the agent's revision, as its journal last stood"
    assert other == [], "another agent's threads are not its own"


def test_a_conversation_whose_reply_lost_its_working_files_says_so() -> None:
    from daimon.core.errors import TurnError
    from mux.errors import ProviderError

    cause = ProviderError("upstream", retryable=False, native_code="sandbox_lost")
    error = TurnError(kind="upstream", message="provider ended the turn", cause=cause)
    assert chats._described(error) == (  # pyright: ignore[reportPrivateUsage]
        "This reply couldn't continue: its working files are gone. "
        "Your next message starts a fresh reply."
    )
    stale = ProviderError("conflict", retryable=False, native_code="action_not_pending")
    assert (
        chats._described(  # pyright: ignore[reportPrivateUsage]
            TurnError(kind="upstream", message="stale", cause=stale)
        )
        == "This approval is no longer waiting. Send your request again to carry on."
    )


def test_a_conversation_whose_hosted_ai_service_is_busy_says_so() -> None:
    from daimon.core.errors import TurnError
    from mux.errors import ProviderError

    busy = ProviderError("overloaded", retryable=True)
    for refused in (busy, TurnError(kind="upstream", message="busy", cause=busy)):
        assert (
            chats._described(refused)  # pyright: ignore[reportPrivateUsage]
            == "Daimon's AI service is busy. Try again in a minute."
        )


def test_a_conversation_on_a_model_that_only_answers_in_chat_says_where_to_ask() -> None:
    from daimon.core.turn.errors import SHELL_UNATTENDED, AdmissionDenied

    denied = AdmissionDenied(reason="backend_unsupported", detail=SHELL_UNATTENDED)
    assert chats._described(denied) == (  # pyright: ignore[reportPrivateUsage]
        "This agent's model can't answer here. Ask the agent in your team's chat instead."
    )


async def test_a_stale_turn_and_its_follow_up_go_on_with_no_reader(world, turns) -> None:
    gemini = revision("gemini", "gemini.inline_reuse", "gemini-3.8-flash")
    world.current["admission"] = replace(world.current["admission"], backend_revision=gemini)
    stopped = Harness()
    gone = turns.process(stopped)
    rows = [await gone.start(world.caller, agent_name="helper", message=m) for m in ("a", "b")]
    for row in rows:
        await turns.ready(gone, stopped, row)

    stale = NOW - timedelta(minutes=5)
    sessions = world.deps.sessionmaker
    for row in rows:
        assert row.turn_id is not None
        async with sessions.begin() as db:
            if row is rows[0]:
                queued = await conversations.queue_next(
                    db,
                    tenant_id=row.tenant_id,
                    conversation_id=row.id,
                    turn_id="t2",
                    message="queued",
                    now=stale,
                )
                assert queued is not None and queued.next_message == "queued"
            marked = await conversations.heartbeat(
                db, tenant_id=row.tenant_id, conversation_id=row.id, turn_id=row.turn_id, now=stale
            )
            assert marked is not None

    harness = Harness()
    harness.release.set()
    sweeper = turns.process(harness)
    selfhosted = revision("selfhosted", "selfhosted.loop", "m2")
    async with sessions.begin() as db:
        await db.execute(
            text("UPDATE agent_chat_conversation SET agent_revision = :r WHERE id = :id"),
            {"r": "selfhosted.loop|x|1|d", "id": rows[1].id},
        )
    world.current["admission"] = replace(world.current["admission"], backend_revision=selfhosted)
    assert await sweeper.reattach_stale() == 2
    await turns.join(sweeper)
    first, second = [await sweeper.get(r.tenant_id, r.id) for r in rows]
    assert [r.message for r in harness.requests] == []
    assert first is not None and (first.status, first.error) == ("failed", chats.AGENT_CHANGED)
    assert second is not None and (second.status, second.error) == ("failed", chats.AGENT_CHANGED)

    world.current["admission"] = replace(world.current["admission"], backend_revision=gemini)
    third = await gone.start(world.caller, agent_name="helper", message="c")
    await turns.ready(gone, stopped, third)
    assert third.turn_id is not None
    async with sessions.begin() as db:
        queued = await conversations.queue_next(
            db,
            tenant_id=third.tenant_id,
            conversation_id=third.id,
            turn_id="t3",
            message="queued",
            now=stale,
        )
        assert queued is not None
        marked = await conversations.heartbeat(
            db,
            tenant_id=third.tenant_id,
            conversation_id=third.id,
            turn_id=third.turn_id,
            now=stale,
        )
        assert marked is not None
    assert await sweeper.reattach_stale() == 1
    await turns.join(sweeper)
    done = await sweeper.get(third.tenant_id, third.id)
    assert [r.message for r in harness.requests] == ["queued"]
    assert done is not None and done.status == "idle"
    stopped.release.set()
    await turns.join(gone)


@pytest.mark.parametrize("order", ["abc", "cab"])
async def test_a_stale_turn_of_an_archived_or_stopped_conversation_is_ended_not_re_run(
    world, turns, order
) -> None:
    entered = {message: asyncio.Event() for message in "bc"}
    resume = asyncio.Event()

    class HeldSessions(Harness):
        async def __call__(self, deps, request):
            async def on_session(session_id):
                await request.on_session(session_id)
                if request.message in entered:
                    reached = entered[request.message]
                    reached.set()
                    assert reached.is_set(), "a held session did not announce its arrival"
                    await resume.wait()

            return await super().__call__(deps, replace(request, on_session=on_session))

    stopped = HeldSessions()
    gone = turns.process(stopped)
    try:
        rows = [await gone.start(world.caller, agent_name="helper", message=m) for m in "abc"]
        await turns.ready(gone, stopped, rows[0])
        for message, row in zip("bc", rows[1:], strict=True):
            assert row.message == message
            await wait_parked(
                entered[message],
                turns.runner(gone, row),
                f"{message} inside on_session",
            )
        for message, row in zip("bc", rows[1:], strict=True):
            assert row.turn_id is not None
            assert not stopped.boundary(row.turn_id).is_set(), (
                f"{message} cannot be ready before on_session completes"
            )
    finally:
        resume.set()

    for row in rows[1:]:
        await turns.ready(gone, stopped, row)
    assert len(stopped.requests) == 3
    assert len(gone._tasks) == 3
    assert all(not task.done() for task in gone._tasks.values())

    sessions = world.deps.sessionmaker
    for message, row in zip("abc", rows, strict=True):
        assert row.turn_id is not None
        stale = NOW - timedelta(minutes=5) + timedelta(seconds=order.index(message))
        key = {"tenant_id": row.tenant_id, "conversation_id": row.id}
        async with sessions.begin() as db:
            if message == "a":
                changed = await conversations.archive(db, **key, now=stale)
                assert changed is not None and changed.archived_at is not None
            else:
                changed = await conversations.request_cancel(db, **key, now=stale)
                assert changed is not None and changed.cancel_requested
            if message == "c":
                queued = await conversations.queue_next(
                    db, **key, turn_id="t2", message="queued", now=stale
                )
                assert queued is not None and queued.next_message == "queued"
            marked = await conversations.heartbeat(db, **key, turn_id=row.turn_id, now=stale)
            assert marked is not None and marked.runner_seen_at == stale

    async with sessions() as db:
        candidates = await conversations.list_stale(
            db, stale_before=NOW - chats.STALE_AFTER, limit=100
        )
    assert [row.id for row in candidates] == [rows["abc".index(m)].id for m in order]

    harness = Harness()
    harness.release.set()
    sweeper = turns.process(harness)
    assert await sweeper.reattach_stale() == 3
    await turns.join(sweeper)
    done = [await sweeper.get(r.tenant_id, r.id) for r in rows]
    assert [r.message for r in harness.requests] == ["queued"]
    assert [r.operation_key for r in harness.requests] == ["t2"]
    assert [(r.status, r.error) for r in done if r] == [("idle", None)] * 3
    assert all(row is not None and row.next_message is None for row in done)
    assert await sweeper.reattach_stale() == 0

    stopped.release.set()
    await turns.join(gone)
    final = [await sweeper.get(r.tenant_id, r.id) for r in rows]
    assert [(r.status, r.error) for r in final if r] == [("idle", None)] * 3
    assert [r.message for r in harness.requests] == ["queued"]


async def stopped_stale_turn(world, turns):
    stopped = Harness()
    gone = turns.process(stopped)
    row = await gone.start(world.caller, agent_name="helper", message="stop")
    await turns.ready(gone, stopped, row)
    assert row.turn_id is not None
    key = {"tenant_id": row.tenant_id, "conversation_id": row.id}
    stale = NOW - timedelta(minutes=5)
    async with world.deps.sessionmaker.begin() as db:
        changed = await conversations.request_cancel(db, **key, now=stale)
        assert changed is not None and changed.cancel_requested
        marked = await conversations.heartbeat(db, **key, turn_id=row.turn_id, now=stale)
        assert marked is not None and marked.runner_seen_at == stale

    answering = Harness()
    answering.release.set()
    reader = turns.process(answering)
    before = await reader.get(row.tenant_id, row.id)
    assert before is not None and before.status == "running"
    assert before.turn_id == row.turn_id and before.cancel_requested
    return stopped, gone, answering, reader, before


async def test_a_finished_stale_turn_survives_another_transactions_rollback(world, turns):
    _, _, answering, reader, before = await stopped_stale_turn(world, turns)

    async with world.deps.sessionmaker() as other:
        await other.scalar(text("SELECT pg_backend_pid()"))
        claim = asyncio.create_task(reader.reattach(before))
        assert await claim
        await turns.join(reader)
        await other.rollback()

    done = await reader.get(before.tenant_id, before.id)
    assert done is not None
    assert (done.status, done.error) == ("idle", None)
    assert answering.requests == []


async def test_an_obsolete_runner_cannot_finish_or_price_a_newer_turn(world, turns):
    stopped, gone, answering, reader, before = await stopped_stale_turn(world, turns)
    assert await reader.reattach(before)
    await turns.join(reader)
    assert answering.requests == []

    idle = await reader.get(before.tenant_id, before.id)
    assert idle is not None and (idle.status, idle.error) == ("idle", None)
    assert idle.turn_id == before.turn_id
    assert [(turn.turn_id, turn.usd) for turn in idle.turn_costs] == [(before.turn_id, None)]

    active = Harness()
    newer = turns.process(active)
    current = await newer.continue_(
        before.tenant_id, before.id, account_id=world.account.id, message="newer"
    )
    await turns.ready(newer, active, current)
    assert current.turn_id is not None and current.turn_id != before.turn_id
    measured = Decimal("4.25")
    async with world.deps.sessionmaker.begin() as db:
        assert await conversations.note_request_cost(
            db,
            tenant_id=before.tenant_id,
            session_id="session-1",
            turn_id="newer-provider-turn",
            request_id="measured-request",
            cost=conversations.RequestCost(usd=measured, estimated=False, revision=1),
            measured=True,
            running=True,
        )

    priced = await reader.get(before.tenant_id, before.id)
    assert priced is not None and priced.status == "running"
    assert priced.turn_id == current.turn_id
    assert [(turn.turn_id, turn.usd) for turn in priced.turn_costs] == [
        (before.turn_id, None),
        (current.turn_id, measured),
    ]
    assert not priced.cost_estimated

    stopped.release.set()
    await turns.join(gone)
    final = await reader.get(before.tenant_id, before.id)
    assert final is not None
    assert (final.status, final.turn_id) == ("running", current.turn_id)
    assert final.turn_costs == priced.turn_costs, "the obsolete turn must not add its own debit"
    assert final.cost_usd == priced.cost_usd
    assert not final.cost_estimated
    assert not active.release.is_set()
    assert [request.message for request in active.requests] == ["newer"]
    assert answering.requests == []

    active.release.set()
    await turns.join(newer)
    finished = await reader.get(before.tenant_id, before.id)
    assert finished is not None
    assert (finished.status, finished.turn_id, finished.cost_usd) == (
        "idle",
        current.turn_id,
        measured,
    )
    assert finished.turn_costs == priced.turn_costs


async def test_an_admission_error_that_is_no_refusal_ends_the_follow_up_with_a_plain_error(
    world, turns, monkeypatch
) -> None:
    harness = Harness()
    harness.take = False
    agent_chats = turns.process(harness)
    row = await agent_chats.start(world.caller, agent_name="helper", message="a")
    await turns.ready(agent_chats, harness, row)
    await agent_chats.continue_(
        row.tenant_id, row.id, account_id=world.account.id, message="queued"
    )

    async def gone(deps: Any, **_: Any) -> Admission:
        raise RuntimeError("the environment is gone")

    monkeypatch.setattr(chats, "admit", gone)
    harness.release.set()
    await turns.join(agent_chats)
    done = await agent_chats.get(row.tenant_id, row.id)
    assert done is not None
    assert (done.status, done.error) == ("failed", chats.FAILED)


async def test_a_chart_or_a_bundle_that_fails_costs_only_itself(world, monkeypatch) -> None:
    harness = Harness()
    harness.release.set()
    harness.outputs = SessionOutputs({"a.png": png_bytes(), "b.png": png_bytes()})
    staged = chats.file_uploads.stage_upload

    async def stage_upload(db: Any, **kw: Any) -> Any:
        if kw["display_filename"] == "a.png":
            raise RuntimeError("the database failed")
        return await staged(db, **kw)

    monkeypatch.setattr(chats.file_uploads, "stage_upload", stage_upload)
    agent_chats = AgentChats(world.deps, drive=harness)
    row = await agent_chats.start(world.caller, agent_name="helper", message="hi", wait=True)
    assert row.status == "idle", "the reply stands"
    assert [c.display_filename for c in await agent_chats.charts(row)] == ["b.png"]

    async def delete_uploads(db: Any, **_: Any) -> None:
        raise RuntimeError("the database failed")

    monkeypatch.setattr(chats.file_uploads, "delete_uploads", delete_uploads)
    row = await agent_chats.continue_(
        row.tenant_id, row.id, account_id=world.account.id, message="more", wait=True
    )
    assert (row.status, row.error) == ("failed", chats.FAILED), "never left running"


async def test_an_expired_bundle_ends_only_a_conversation_that_never_got_it(world) -> None:
    harness = Harness()
    harness.release.set()
    now = {"at": NOW}
    tries = {"left": 1}

    async def drive(deps: TurnDeps, request: DriveRequest) -> TurnState:
        if tries["left"]:
            tries["left"] -= 1
            await request.on_session("session-1")
            raise RuntimeError("the provider failed")
        return await harness(deps, request)

    agent_chats = AgentChats(world.deps, drive=drive, clock=lambda: now["at"])
    tenant_id = world.account.tenant_id
    agent = world.current["admission"].agent.id
    owner = str(derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent))
    async with world.deps.sessionmaker.begin() as db:
        bundle = await conversations.put_bundle(
            db,
            tenant_id=tenant_id,
            agent_id=owner,
            sha256="a" * 64,
            content=b"x",
            expires_at=NOW + timedelta(hours=1),
        )
    row = await agent_chats.start(
        world.caller, agent_name="helper", message="read", bundle_id=bundle.id, wait=True
    )
    assert row.status == "failed" and row.session_id is not None, "its session got the bundle"
    now["at"] = NOW + timedelta(days=2)
    row = await agent_chats.continue_(
        tenant_id, row.id, account_id=world.account.id, message="again", wait=True
    )
    assert (row.status, harness.requests[-1].files) == ("idle", ()), "it goes on, as on Claude"


async def test_a_message_is_admitted_for_its_live_sender_on_the_key_agent(
    world, monkeypatch
) -> None:
    from daimon.core.helpers import person_asked

    from .turn.test_selfhosted_host import agent_chat_request

    grant = SimpleNamespace(human_invocation=False, asked_by=None)
    world.current["admission"] = replace(
        world.current["admission"], request=agent_chat_request("plain")[0], grant=grant
    )
    facts: list[dict[str, Any]] = []

    async def admit(deps: Any, **kw: Any) -> Admission:
        facts.append(kw)
        return world.current["admission"]

    monkeypatch.setattr(chats, "admit", admit)
    harness = Harness()
    harness.release.set()
    agent_chats = AgentChats(world.deps, drive=harness)
    person = replace(world.caller, signed_in_person=True)
    agent = world.current["admission"].agent.id
    row = await agent_chats.start(
        person, agent_name="helper", agent_id=agent, message="hi", wait=True
    )
    key = replace(world.caller, platform="slack", external_user_id="U2")
    await agent_chats.continue_(
        row.tenant_id, row.id, account_id=world.account.id, message="more", sender=key, wait=True
    )
    assert [f["own_agent_id"] for f in facts] == [agent, agent], "by the key's agent, not a name"
    assert [(f["platform"], f["external_user_id"]) for f in facts] == [
        ("discord", "ann"),
        ("slack", "U2"),
    ], "each message is admitted for whoever sent it"
    assert [r.caller.external_user_id for r in harness.requests] == ["ann", "ann"], (
        "on the opener's session"
    )
    assert [person_asked(r.admission) for r in harness.requests] == [True, False], (
        "a signed-in person's message runs workers; an agent key's does not"
    )


async def test_a_message_queued_in_another_process_is_admitted_for_its_sender(
    world, turns, monkeypatch
) -> None:
    from daimon.core.authz import Surface
    from daimon.core.helpers import person_asked

    from .turn.test_selfhosted_host import agent_chat_request

    gemini = revision("gemini", "gemini.inline_reuse", "gemini-3.8-flash")
    grant = SimpleNamespace(human_invocation=False, asked_by=None)
    world.current["admission"] = replace(
        world.current["admission"],
        backend_revision=gemini,
        request=agent_chat_request("plain")[0],
        grant=grant,
    )
    facts: list[dict[str, Any]] = []

    async def admit(deps: Any, **kw: Any) -> Admission:
        facts.append(kw)
        return world.current["admission"]

    monkeypatch.setattr(chats, "admit", admit)
    stopped = Harness()
    gone = turns.process(stopped)
    row = await gone.start(world.caller, agent_name="helper", message="hi")
    await turns.ready(gone, stopped, row)
    assert row.turn_id is not None
    person = replace(
        world.caller,
        platform="slack",
        external_user_id="U2",
        surface=Surface.WEB,
        role_ids=("R2",),
        signed_in_person=True,
    )
    elsewhere = turns.process(stopped)
    queued = await elsewhere.continue_(
        row.tenant_id, row.id, account_id=world.account.id, message="more", sender=person
    )
    assert queued.next_message == "more"
    async with world.deps.sessionmaker.begin() as db:
        marked = await conversations.heartbeat(
            db,
            tenant_id=row.tenant_id,
            conversation_id=row.id,
            turn_id=row.turn_id,
            now=NOW - timedelta(minutes=5),
        )
        assert marked is not None

    harness = Harness()
    harness.release.set()
    sweeper = turns.process(harness)
    assert await sweeper.reattach_stale() == 1
    await turns.join(sweeper)
    follow_up = facts[-1]
    assert (
        follow_up["platform"],
        follow_up["external_user_id"],
        follow_up["surface"],
        follow_up["role_ids"],
    ) == ("slack", "U2", Surface.WEB, ("R2",))
    (request,) = harness.requests
    assert request.message == "more" and request.caller.external_user_id == "ann"
    assert person_asked(request.admission)
    stopped.release.set()
    await turns.join(gone)


def test_a_failure_shows_a_fixed_line_and_a_turns_own_message() -> None:
    """A raw exception (a query, a URL) never reaches the conversation; a turn's own message
    and authored guidance do."""
    from daimon.core.errors import SessionRetired, TurnError

    raw = RuntimeError("connection to postgres://user:secret@db/daimon failed")
    assert chats._described(raw) == chats.FAILED  # pyright: ignore[reportPrivateUsage]
    refused = TurnError(kind="refused", message="the model refused the request (policy)")
    assert chats._described(refused) == refused.message  # pyright: ignore[reportPrivateUsage]
    retired = SessionRetired("This conversation ended. Start a new one to go on.")
    assert chats._described(retired) == str(retired)  # pyright: ignore[reportPrivateUsage]


def _runners() -> list[asyncio.Task[Any]]:
    return [t for t in asyncio.all_tasks() if t.get_coro().__qualname__ == "AgentChats._run"]


@pytest.mark.timeout(5)
async def test_wait_returns_after_a_turn_cancelled_before_it_ran(world) -> None:
    """Such a task never removes itself; waiting on it must not spin."""
    process = AgentChats(world.deps, drive=Harness(), clock=lambda: NOW)
    await process.start(world.caller, agent_name="helper", message="a")
    (task,) = _runners()
    task.cancel()
    while not task.done():
        await asyncio.sleep(0)
    await process.wait()


async def test_a_cancelled_wait_stops_the_turns_it_waited_for(world, turns) -> None:
    """The scheduler bounds `wait` at shutdown; the turns must not outlive its clients."""
    harness = Harness()
    process = turns.process(harness)
    row = await process.start(world.caller, agent_name="helper", message="a")
    await turns.ready(process, harness, row)
    (task,) = turns.runners
    waiter = asyncio.create_task(process.wait())
    await asyncio.sleep(0)
    turns.checked.add(task)  # the cancellation below is the expected one
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    assert task.cancelled()
