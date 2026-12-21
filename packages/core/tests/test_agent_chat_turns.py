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
from daimon.core.agent_chat_turns import AgentChats, ChatCaller, ConversationRefused, DriveRequest
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import ResolvedConfig
from daimon.core.stores import agent_backends, mux_state
from daimon.core.stores import agent_chat_conversations as conversations
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.core.turn import steering
from daimon.core.turn.admission import Admission
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.state import TurnState
from daimon.core.turn.unattended import SHELL_UNATTENDED
from daimon.testing.coordination import wait_parked
from daimon.testing.factories import make_account
from daimon.testing.images import png_bytes
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.session_outputs import SessionOutputs
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.state.lease import Slot
from sqlalchemy import text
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
        self.steered: list[str] = []
        self.outputs: SessionOutputs | None = None

    def boundary(self, operation_key: str) -> asyncio.Event:
        return self.ready.setdefault(operation_key, asyncio.Event())

    async def __call__(self, deps: TurnDeps, request: DriveRequest) -> TurnState:
        self.requests.append(request)
        await request.on_session("session-1")
        reply = steering.bind(request.caller.external_user_id, "session-1")

        async def steer(text: str, key: str, media: object) -> str:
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
        self.boundary(request.operation_key).set()
        try:
            await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)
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
        self.processes = []
        self.harnesses = []
        self.runners = []
        self.beats = []
        self.tick = asyncio.Queue()
        self.sleeping = asyncio.Event()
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
        self.sleeping.set()
        await self.tick.get()

    def process(self, harness):
        process = AgentChats(self.world.deps, drive=harness, clock=lambda: NOW)
        self.processes.append(process)
        self.harnesses.append(harness)
        return process

    async def ready(self, process, harness, row):
        assert row.turn_id is not None
        task = process._tasks.get(row.id)
        if task is None:
            for runner in self.runners:
                if runner.done() and not runner.cancelled():
                    runner.result()
            raise AssertionError(f"turn {row.turn_id} ended before readiness")
        await wait_parked(
            harness.boundary(row.turn_id),
            task,
            f"conversation {row.id}, turn {row.turn_id}",
        )
        requests = [r for r in harness.requests if r.operation_key == row.turn_id]
        assert len(requests) == 1
        assert not requests[0].cancel.is_set()
        assert not harness.release.is_set()

    async def join(self, process):
        await process.wait()
        assert not process._tasks
        for task in self.runners:
            if task.done():
                assert not task.cancelled(), "a chat runner was unexpectedly cancelled"
                task.result()

    async def close(self):
        for harness in self.harnesses:
            harness.release.set()
        await asyncio.gather(*(process.wait() for process in reversed(self.processes)))
        results = await asyncio.gather(*self.runners, return_exceptions=True)
        for beat in self.beats:
            if not beat.done():
                beat.cancel()
        beat_results = await asyncio.gather(*self.beats, return_exceptions=True)
        for harness in self.harnesses:
            assert not harness.waiters
        for process in self.processes:
            assert not process._tasks
            assert not process._runners
        for result in results:
            if isinstance(result, BaseException):
                raise result
        for result in beat_results:
            if isinstance(result, BaseException) and not isinstance(result, asyncio.CancelledError):
                raise result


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
            await work.close()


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
            assert len(stopped.waiters) == 6
            raise AssertionError("deliberate failure")

    assert stopped.release.is_set()
    assert not stopped.waiters
    assert len(work.runners) == 3
    assert all(task.done() for task in work.runners)
    assert all(task.done() for task in work.beats)
    assert not gone._tasks
    assert not gone._runners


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
    assert queued.status == "running" and queued.next_message is None, "held by the reply"
    harness.release.set()
    await turns.join(agent_chats)
    messages = [request.message for request in harness.requests]
    assert messages == ["first", "later"], "the one it never took runs next"
    done = await agent_chats.get(row.tenant_id, row.id)
    assert done is not None and done.status == "idle", "then the conversation rests"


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


async def test_a_stop_reaches_the_turn_from_another_process(world, turns) -> None:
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
    turns.tick.put_nowait(None)
    await turns.join(running)
    assert request.cancel.is_set()
    assert turns.heartbeat_count == 2
    assert not harness.release.is_set()
    done = await running.get(row.tenant_id, row.id)
    assert done is not None and (done.status, done.error) == ("idle", None)
    assert not await elsewhere.cancel(row.tenant_id, row.id), "nothing runs any more"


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
    stopped = Harness()
    gone = turns.process(stopped)
    rows = [await gone.start(world.caller, agent_name="helper", message=m) for m in "abc"]
    for row in rows:
        await turns.ready(gone, stopped, row)
    assert len(stopped.requests) == 3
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


async def test_a_finished_stale_turn_survives_another_transactions_rollback(world, turns):
    stopped = Harness()
    gone = turns.process(stopped)
    row = await gone.start(world.caller, agent_name="helper", message="stop")
    await turns.ready(gone, stopped, row)
    assert row.turn_id is not None
    key = {"tenant_id": row.tenant_id, "conversation_id": row.id}
    stale = NOW - timedelta(minutes=5)
    async with world.deps.sessionmaker.begin() as db:
        await conversations.request_cancel(db, **key, now=stale)
        await conversations.heartbeat(db, **key, turn_id=row.turn_id, now=stale)

    answering = Harness()
    answering.release.set()
    reader = turns.process(answering)
    before = await reader.get(row.tenant_id, row.id)
    assert before is not None and before.status == "running"

    async with world.deps.sessionmaker() as other:
        await other.scalar(text("SELECT pg_backend_pid()"))
        claim = asyncio.create_task(reader.reattach(before))
        assert await claim
        await reader.wait()
        await other.rollback()

    done = await reader.get(row.tenant_id, row.id)
    assert done is not None
    assert (done.status, done.error) == ("idle", None)
    assert answering.requests == []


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
