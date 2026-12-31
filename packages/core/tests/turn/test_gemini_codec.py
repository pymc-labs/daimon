"""Offline real-driver/host codec proofs, with no credentials or live transport."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from itertools import count
from typing import Any, cast

import pytest
from anthropic.types.beta.sessions import BetaManagedAgentsEventParams
from daimon.core.mux_backend import TurnBackendRequest
from daimon.core.pricing import ProviderPrice
from daimon.core.turn import gemini as gemini_turn
from daimon.core.turn.driver import InterruptedDuringRecovery, run_turn
from daimon.core.turn.gemini import PROFILE, GeminiTurnIO
from daimon.core.turn.host_spend_cap import SpendGuard
from daimon.core.turn.io import TurnConnectionLost
from daimon.core.turn.outcomes import TurnObservation
from daimon.core.turn.posture import BillingExempt
from daimon.core.turn.provider_events import UnsavedText
from daimon.core.turn.state import TurnState
from daimon.core.turn.termination import TerminationReason
from daimon.testing.turn_fakes import RecordingLifecycle
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ChannelRef, ModelRef, ResourceRef, Scope, ThreadRef
from mux.contracts.resources import AgentSpec, EnvironmentSpec, SessionSpec
from mux.contracts.usage import UsageObservation
from mux.drivers.gemini import GeminiManagedAgents
from mux.drivers.gemini.transport import Object, OwnedStream
from mux.errors import ScopeViolation, UnsupportedCapability
from mux.state.memory import MemoryStateStore
from mux.testing.drivers.anthropic.ma_transport import ScriptedTransport
from mux.testing.drivers.gemini.fake import FakeTransport, MemoryStorage
from pydantic import JsonValue

SCOPE = Scope(tenant_id="t", account_id="a", principal_id="host", authorization_id="offline")
CHANNEL = ChannelRef(tenant_id="t", platform="test", channel_id="c")
THREAD = ThreadRef(channel=CHANNEL, thread_id="thread")


def interaction(id_: str, *, status: str = "completed", text: str = "answer") -> Object:
    stamp = datetime.now(UTC).isoformat()
    return {
        "id": id_,
        "status": status,
        "created": stamp,
        "updated": stamp,
        "environment_id": "workspace",
        "steps": [{"type": "model_output", "content": [{"type": "text", "text": text}]}],
        "usage": {
            "total_input_tokens": 64,
            "total_cached_tokens": 16,
            "total_output_tokens": 8,
            "total_thought_tokens": 3,
        },
    }


class TrackedTransport(FakeTransport):
    def __init__(self) -> None:
        super().__init__()
        self.opened: list[str] = []
        self.close_count = 0
        self.block = False
        self.read_started = asyncio.Event()

    async def open_stream(
        self, interaction_id: str, *, after: str | None = None
    ) -> AsyncIterator[Object]:
        self.opened.append(interaction_id)
        if not self.block:
            return await super().open_stream(interaction_id, after=after)

        async def wait() -> AsyncIterator[Object]:
            self.read_started.set()
            await asyncio.Event().wait()
            if False:
                yield {}

        async def close() -> None:
            self.close_count += 1

        return OwnedStream(wait(), close)


@dataclass
class Harness:
    backend: GeminiManagedAgents
    transport: TrackedTransport
    storage: MemoryStorage
    state: MemoryStateStore
    session: ResourceRef


@pytest.fixture
async def harness() -> Harness:
    transport, storage, state = TrackedTransport(), MemoryStorage(), MemoryStateStore()
    backend = GeminiManagedAgents(
        transport, storage=storage, state_store=state, account_scope_id="project"
    )
    agent = await backend.agents.create(
        SCOPE,
        AgentSpec(
            name="offline-host",
            model=ModelRef(provider="gemini", id="gemini-3.8-flash"),
        ),
        key="agent",
    )
    environment = await backend.environments.create(
        SCOPE, EnvironmentSpec(name="inline"), key="env"
    )
    session = await backend.sessions.create(
        SCOPE,
        SessionSpec(
            agent=agent.ref,
            agent_revision=agent.revision,
            environment=environment.ref,
            config_revision=1,
            extensions={
                "gemini.session": ExtensionConfig(
                    namespace="gemini.session",
                    version=1,
                    value={"binding_id": "binding", "thread": THREAD.model_dump(mode="json")},
                )
            },
        ),
        key="session",
    )
    return Harness(backend, transport, storage, state, session.ref)


@pytest.mark.asyncio
async def test_cold_close_never_opens_a_provider_stream(harness: Harness) -> None:
    io = GeminiTurnIO(harness.backend, SCOPE, harness.session)
    stream = await io.open_stream(read_timeout_s=1)
    assert not harness.transport.opened and not harness.transport.requests
    await stream.close()
    await stream.close()
    with pytest.raises(StopAsyncIteration):
        await stream.__anext__()
    assert not harness.transport.opened


@pytest.mark.asyncio
async def test_the_host_stream_reads_usage_only_for_usage_events(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    harness.transport.responses.append(interaction("first", text="one"))
    io = GeminiTurnIO(harness.backend, SCOPE, harness.session)
    snapshots, reads = io.usage_snapshots, 0

    async def counted() -> dict[tuple[str, int], UsageObservation]:
        nonlocal reads
        reads += 1
        return await snapshots()

    monkeypatch.setattr(io, "usage_snapshots", counted)
    stream = await io.open_stream(read_timeout_s=1)
    await io.send([{"type": "user.message", "content": [{"type": "text", "text": "question"}]}])
    frames = [frame async for frame in stream]
    usage = [frame for frame in frames if frame.usage is not None]
    assert len(frames) > len(usage) == reads == 1, (len(frames), reads)


@pytest.mark.asyncio
async def test_two_host_turns_lazy_stream_reuse_and_real_interaction_usage(
    harness: Harness,
) -> None:
    harness.transport.responses.extend(
        [interaction("first", text="one"), interaction("second", text="two")]
    )
    for id_, text in (("first", "one"), ("second", "two")):
        io = GeminiTurnIO(harness.backend, SCOPE, harness.session)
        stream = await io.open_stream(read_timeout_s=1)
        assert harness.transport.opened == ([] if id_ == "first" else ["first"])
        await io.send([{"type": "user.message", "content": [{"type": "text", "text": "question"}]}])
        frames = [frame async for frame in stream]
        assert [
            frame.native.content[0].text
            for frame in frames
            if frame.native is not None
            and frame.native.type == "agent.message"
            and frame.native.content
        ] == [text]
        observations = [frame.usage for frame in frames if frame.usage is not None]
        assert len(observations) == 1
        assert all(frame.native is None for frame in frames if frame.usage is not None)
        usage = observations[0]
        assert usage.id == f"gemini:{id_}:usage" and usage.turn_id == id_
        assert usage.grain == "turn" and usage.basis == "cumulative"
        assert usage.output_tokens == 11 and usage.output_reasoning_tokens == 3
        assert usage.input_cached_tokens == 16 and usage.input_cache_write_tokens is None
        assert all(
            frame.native is None or frame.native.type != "span.model_request_end"
            for frame in frames
        )
        assert [u.id for u in await io.replay_usage()] == [usage.id]
        assert harness.transport.stream_closed
    assert harness.transport.requests[1]["previous_interaction_id"] == "first"
    assert harness.transport.requests[1]["environment"] == "workspace"
    assert harness.transport.opened == ["first", "second"]


@pytest.mark.asyncio
async def test_restart_replay_retains_usage_and_only_current_root_is_billable(
    harness: Harness,
) -> None:
    original = GeminiTurnIO(harness.backend, SCOPE, harness.session)
    harness.transport.responses.extend([interaction("old"), interaction("current")])
    batch: list[BetaManagedAgentsEventParams] = [
        {"type": "user.message", "content": [{"type": "text", "text": "hi"}]}
    ]
    await original.send(batch)
    await original.send(batch)
    restarted = GeminiManagedAgents(
        harness.transport,
        storage=harness.storage,
        state_store=harness.state,
        account_scope_id="project",
    )
    io = GeminiTurnIO(restarted, SCOPE, harness.session)
    frames = await io.replay_turn_events()
    assert {frame.usage.id for frame in frames if frame.usage} == {
        "gemini:old:usage",
        "gemini:current:usage",
    }
    assert [u.id for u in await io.replay_usage()] == ["gemini:current:usage"]
    changed = interaction("current")
    changed["usage"] = {
        "total_input_tokens": 64,
        "total_cached_tokens": 16,
        "total_output_tokens": 12,
        "total_thought_tokens": 3,
    }
    harness.transport.saved["current"] = changed
    newest = await io.replay_usage()
    assert len(newest) == 1 and newest[0].revision == 2 and newest[0].output_tokens == 15
    assert len(harness.transport.requests) == 2


@pytest.mark.asyncio
async def test_hot_close_cancels_reader_and_closes_owned_source_once(harness: Harness) -> None:
    harness.transport.responses.append(interaction("running", status="in_progress"))
    harness.transport.block = True
    io = GeminiTurnIO(harness.backend, SCOPE, harness.session)
    stream = await io.open_stream(read_timeout_s=5)
    await io.send([{"type": "user.message", "content": [{"type": "text", "text": "hi"}]}])
    for _ in await io.replay_turn_events(reconcile=False):
        await stream.__anext__()  # Drain saved input/usage/running records.
    reader = asyncio.create_task(stream.__anext__())
    await asyncio.wait_for(harness.transport.read_started.wait(), timeout=1)
    await stream.close()
    await stream.close()
    assert reader.cancelled() and harness.transport.close_count == 1


@pytest.mark.asyncio
async def test_eof_without_root_outcome_is_a_replayable_connection_loss(harness: Harness) -> None:
    harness.transport.responses.append(interaction("running", status="in_progress"))
    io = GeminiTurnIO(harness.backend, SCOPE, harness.session)
    stream = await io.open_stream(read_timeout_s=1)
    await io.send([{"type": "user.message", "content": [{"type": "text", "text": "hi"}]}])
    with pytest.raises(TurnConnectionLost):
        _ = [frame async for frame in stream]
    assert harness.transport.stream_closed
    assert not any(
        e.native is not None and e.native.type == "session.status_idle"
        for e in await io.replay_turn_events()
    )


async def one_cent(harness: Harness) -> tuple[GeminiTurnIO, list[str]]:
    """A turn with a 1 cent limit that was just sent, and who was told of a stop.

    64 input and 11 output tokens at $1000 a million are 7.5 cents."""
    told: list[str] = []

    async def notify() -> None:
        told.append("notified")

    price = ProviderPrice(
        "gemini", "gemini-3.8-flash", date(2020, 1, 1), Decimal(1000), Decimal(1000), Decimal(1)
    )
    ticks = count(step=10)
    guard = SpendGuard(
        limit_cents=1, price=price, notify=notify, provider="gemini", clock=lambda: next(ticks)
    )
    io = GeminiTurnIO(harness.backend, SCOPE, harness.session, spend_guard=guard)
    await io.send([{"type": "user.message", "content": [{"type": "text", "text": "hi"}]}])
    return io, told


def piece(text: str, **told: JsonValue) -> Object:
    delta: JsonValue = {"type": "text", "text": text}
    return {"event_type": "step.delta", "index": 0, "delta": delta, **told}


@pytest.mark.asyncio
async def test_a_running_turn_over_the_spend_limit_is_stopped_and_told(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Gemini tells what a run used so far on its stream alone, refuses a stop while that
    stream is attached and for some seconds after it closed (observed 2026-12-28)."""
    monkeypatch.setattr(gemini_turn, "STOP_RETRY_S", (0.01, 0.01, 0.01))
    running = interaction("costly", status="in_progress")
    used = running.pop("usage")
    harness.transport.responses.append(running)
    harness.transport.held_streams.add("costly")
    harness.transport.streams["costly"] = [piece("So far", metadata={"usage": used})]
    harness.transport.still_refused["costly"] = 2
    # Read before each of the three stops, for the second and third also after the wait.
    harness.transport.reads["costly"] = [running] * 6 + [interaction("costly", status="cancelled")]
    written = UnsavedText()
    observation = TurnObservation(None, None, "slack", on_text=written.hear)  # pyright: ignore[reportArgumentType]
    with observation.activate():
        io, told = await one_cent(harness)
        stream = await io.open_stream(read_timeout_s=5)
        with pytest.raises(InterruptedDuringRecovery):
            async for _ in stream:
                pass
    assert told == ["notified"]
    assert harness.transport.cancelled == ["costly"], "asked again until Gemini took it"
    assert written.texts("") == ["So far"], "what came with the last count is kept"


@pytest.mark.asyncio
@pytest.mark.parametrize("told_first", [False, True])
async def test_an_answer_that_is_finished_is_kept_over_the_spend_limit(
    harness: Harness, told_first: bool
) -> None:
    """It is paid for. Gemini may tell the cost while the run goes on, or with the answer."""
    running = interaction("costly", status="in_progress")
    used = running.pop("usage")
    finished = interaction("costly", text="The whole answer.")
    harness.transport.responses.append(running if told_first else finished)
    if told_first:
        harness.transport.held_streams.add("costly")
        harness.transport.streams["costly"] = [piece("The whole", metadata={"usage": used})]
        harness.transport.reads["costly"] = [finished]
    io, told = await one_cent(harness)
    stream = await io.open_stream(read_timeout_s=5)
    natives = [frame.native async for frame in stream if frame.native is not None]
    said = [n.content[0].text for n in natives if n.type == "agent.message" and n.content]
    assert said[-1] == "The whole answer." and natives[-1].type == "session.status_idle"
    assert told == [] and harness.transport.cancelled == [], "nothing was stopped"
    assert harness.transport.opened == ["costly"], "the finished run is not opened again"


@pytest.mark.asyncio
async def test_restart_cancel_uses_provider_root_and_requires_observed_stop(
    harness: Harness,
) -> None:
    harness.transport.responses.append(interaction("running", status="in_progress"))
    io = GeminiTurnIO(harness.backend, SCOPE, harness.session)
    await io.send([{"type": "user.message", "content": [{"type": "text", "text": "hi"}]}])
    restarted = GeminiTurnIO(harness.backend, SCOPE, harness.session)
    harness.transport.reads["running"] = [
        interaction("running", status="in_progress"),
        interaction("running", status="in_progress"),
        interaction("running", status="cancelled"),
    ]
    stopped = await restarted.interrupt(timeout_s=1)
    assert stopped.stopped and stopped.outcome == "interrupted"
    assert harness.transport.cancelled == ["running"] and len(harness.transport.requests) == 1


@pytest.mark.asyncio
async def test_a_refused_stop_is_not_asked_again_once_the_run_is_over(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(gemini_turn, "STOP_RETRY_S", (0.01, 0.01, 0.01))
    running = interaction("running", status="in_progress")
    harness.transport.responses.append(running)
    io = GeminiTurnIO(harness.backend, SCOPE, harness.session)
    await io.send([{"type": "user.message", "content": [{"type": "text", "text": "hi"}]}])
    harness.transport.still_refused["running"] = 9
    harness.transport.reads["running"] = [running, interaction("running")]
    stopped = await io.interrupt(timeout_s=5)
    assert stopped.stopped and stopped.outcome == "completed", "it finished by itself"
    assert harness.transport.still_refused["running"] == 8, "Gemini was asked once"


def test_foreign_tenant_refuses_before_any_io(harness: Harness) -> None:
    foreign = harness.session.model_copy(update={"tenant_id": "foreign"})
    with pytest.raises(ScopeViolation):
        GeminiTurnIO(harness.backend, SCOPE, foreign)
    assert not harness.transport.requests and not harness.transport.opened


@pytest.mark.asyncio
async def test_n4_dispatch_runs_two_offline_host_turns_without_anthropic_calls(
    harness: Harness,
) -> None:
    revision = ConfigRevision.create(
        CHANNEL,
        1,
        resolve_default(
            BackendConfig(
                backend="gemini",
                profile=PROFILE,
                model="gemini-3.8-flash",
            )
        ),
    )
    default = ConfigRevision.create(CHANNEL, 1, resolve_default(BackendConfig()))
    digest = default.digest
    ancillary = ScriptedTransport()
    harness.transport.responses.extend(
        [
            interaction("host-one", text="first answer"),
            interaction("host-two", text="second answer"),
        ]
    )
    async with ancillary.client() as client:
        for text in ("first answer", "second answer"):
            lifecycle = RecordingLifecycle()
            state = await run_turn(
                anthropic=client,
                session_id=harness.session.id,
                user_message="question",
                lifecycle=lifecycle,
                cancel=asyncio.Event(),
                billing=BillingExempt(reason="headless-unrecorded"),
                scope=SCOPE,
                backend=harness.backend,
                session_ref=harness.session,
                profile=PROFILE,
                backend_request=TurnBackendRequest(
                    profile=PROFILE,
                    client=client,
                    scope=SCOPE,
                    session_id=harness.session.id,
                    session=harness.session,
                    config=revision,
                ),
            )
            assert state.content[0].kind == "text" and state.content[0].text == text
            assert len(lifecycle.terminal_success) == 1
    assert not ancillary.requests
    assert ConfigRevision.create(CHANNEL, 1, resolve_default(BackendConfig())).digest == digest
    assert default.backend == "anthropic"
    assert harness.transport.requests[1]["previous_interaction_id"] == "host-one"


@pytest.mark.asyncio
async def test_function_result_uses_native_action_id_and_keeps_root(harness: Harness) -> None:
    reply = interaction("action", status="requires_action")
    reply["steps"] = [
        {
            "type": "function_call",
            "id": "native-call",
            "name": "weather",
            "arguments": {"city": "Oslo"},
        }
    ]
    harness.transport.responses.extend([reply, interaction("resumed")])
    io = GeminiTurnIO(harness.backend, SCOPE, harness.session)
    await io.send([{"type": "user.message", "content": [{"type": "text", "text": "question"}]}])
    frames = await io.replay_turn_events()
    tool = next(
        f.native
        for f in frames
        if f.native is not None and f.native.type == "agent.custom_tool_use"
    )
    root = io.root
    with pytest.raises(UnsupportedCapability, match="unknown_function_action"):
        await io.send(
            [
                {
                    "type": "user.custom_tool_result",
                    "custom_tool_use_id": "unknown",
                    "content": [{"type": "text", "text": "cold"}],
                }
            ]
        )
    assert len(harness.transport.requests) == 1
    await io.send(
        [
            {
                "type": "user.custom_tool_result",
                "custom_tool_use_id": tool.id,
                "content": [{"type": "text", "text": "cold"}],
            }
        ]
    )
    assert io.root == root
    assert harness.transport.requests[1]["input"] == [
        {"type": "function_result", "name": "weather", "call_id": "native-call", "result": "cold"}
    ]
    assert {u.id for u in await io.replay_usage()} == {
        "gemini:action:usage",
        "gemini:resumed:usage",
    }


@pytest.mark.asyncio
async def test_expired_workspace_never_opens_a_fresh_host_thread(harness: Harness) -> None:
    from mux.errors import ContinuityLost

    harness.transport.responses.append(interaction("accepted"))
    io = GeminiTurnIO(harness.backend, SCOPE, harness.session)
    batch: list[BetaManagedAgentsEventParams] = [
        {"type": "user.message", "content": [{"type": "text", "text": "hi"}]}
    ]
    await io.send(batch)
    harness.transport.saved.clear()
    with pytest.raises(ContinuityLost):
        await io.send(batch)
    assert len(harness.transport.requests) == 1


@pytest.mark.asyncio
async def test_restart_restores_ack_with_persisted_fallback_model(harness: Harness) -> None:
    from mux.contracts.actions import UserMessage
    from mux.contracts.events import TextPart

    fallback = ModelRef(provider="gemini", id="gemini-flash-latest")
    first = GeminiManagedAgents(
        harness.transport,
        storage=harness.storage,
        state_store=harness.state,
        account_scope_id="project",
        model_for_interaction=lambda _: fallback,
    )
    harness.transport.responses.append(interaction("fallback"))
    message = (UserMessage(content=(TextPart(text="hello"),)),)
    receipt = await first.events.send(SCOPE, harness.session, message, key="recover-key")
    async with harness.storage.transaction() as records:
        sends = records.sessions[harness.session.id].sends
        principal, digest, prior = sends["recover-key"]
        sends["recover-key"] = (
            principal,
            digest,
            prior.model_copy(update={"status": "outcome_unknown"}),
        )
    restarted = GeminiManagedAgents(
        harness.transport,
        storage=harness.storage,
        state_store=harness.state,
        account_scope_id="project",
        model_for_interaction=lambda _: None,
    )
    assert (
        await restarted.events.send(SCOPE, harness.session, message, key="recover-key") == receipt
    )
    observations = await restarted.usage.reconcile(SCOPE, harness.session)
    assert observations and all(u.model == fallback for u in observations)
    assert len(harness.transport.requests) == 1


@pytest.mark.asyncio
async def test_close_disposes_stream_returned_by_cancel_resistant_opener(
    harness: Harness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mux.contracts.events import Event

    entered = asyncio.Event()
    closed: list[str] = []

    class Source:
        def __aiter__(self) -> AsyncIterator[Event]:
            return self

        async def __anext__(self) -> Event:
            raise StopAsyncIteration

        async def aclose(self) -> None:
            closed.append("closed")

    async def opening(
        scope: Scope, session: ResourceRef, *, previews: bool = False
    ) -> AsyncIterator[Event]:
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            return Source()
        raise AssertionError("unreachable")

    monkeypatch.setattr(harness.backend.events, "open_stream", opening)
    harness.transport.responses.append(interaction("accepted"))
    io = GeminiTurnIO(harness.backend, SCOPE, harness.session)
    stream = await io.open_stream(read_timeout_s=1)
    await io.send([{"type": "user.message", "content": [{"type": "text", "text": "hello"}]}])
    reader = asyncio.create_task(stream.__anext__())
    await asyncio.wait_for(entered.wait(), timeout=1)
    await stream.close()
    with pytest.raises(StopAsyncIteration):
        await reader
    await stream.close()
    assert closed == ["closed"]


async def stalled_turn(
    harness: Harness,
    *,
    flip_after_opens: int | None,
    deadline_s: float | None = None,
) -> tuple[TurnState, RecordingLifecycle]:
    """Run a real host turn whose Gemini stream never sends another event.

    The interaction completes natively once `flip_after_opens` streams have
    opened (None: it never does).
    """
    from datetime import timedelta

    revision = ConfigRevision.create(
        CHANNEL,
        1,
        resolve_default(BackendConfig(backend="gemini", profile=PROFILE, model="gemini-3.8-flash")),
    )
    harness.transport.responses.append(interaction("host", status="in_progress"))
    harness.transport.block = True
    lifecycle = RecordingLifecycle()

    async def complete_natively() -> None:
        assert flip_after_opens is not None
        while len(harness.transport.opened) < flip_after_opens:
            await asyncio.sleep(0.01)
        await harness.transport.read_started.wait()
        harness.transport.saved["host"] = interaction("host", text="late answer")

    flipper = asyncio.create_task(complete_natively()) if flip_after_opens else None
    async with ScriptedTransport().client() as client:
        state = await run_turn(
            anthropic=client,
            session_id=harness.session.id,
            user_message="question",
            lifecycle=lifecycle,
            cancel=asyncio.Event(),
            billing=BillingExempt(reason="headless-unrecorded"),
            scope=SCOPE,
            backend=harness.backend,
            session_ref=harness.session,
            profile=PROFILE,
            backend_request=TurnBackendRequest(
                profile=PROFILE,
                client=client,
                scope=SCOPE,
                session_id=harness.session.id,
                session=harness.session,
                config=revision,
                read_timeout_s=0.2,
            ),
            stream_read_timeout_s=0.2,
            deadline=None
            if deadline_s is None
            else datetime.now(UTC) + timedelta(seconds=deadline_s),
        )
    if flipper is not None:
        flipper.cancel()
    return state, lifecycle


@pytest.mark.asyncio
async def test_idle_stream_then_completed_interaction_delivers_the_answer(
    harness: Harness,
) -> None:
    state, lifecycle = await stalled_turn(harness, flip_after_opens=1, deadline_s=30)
    assert state.termination != TerminationReason.CEILING and state.error is None
    assert [c.text for c in state.content if c.kind == "text"] == ["late answer"]
    assert len(lifecycle.terminal_success) == 1 and not lifecycle.terminal_failures
    assert len(harness.transport.requests) == 1  # never re-sent


@pytest.mark.asyncio
async def test_idle_stream_while_running_keeps_polling_then_delivers_once(
    harness: Harness,
) -> None:
    # Two silent streams while the interaction still runs, then completion.
    state, lifecycle = await stalled_turn(harness, flip_after_opens=3, deadline_s=30)
    assert len(harness.transport.opened) >= 3
    assert state.error is None
    # Replayed and reattached streams never fold the answer twice.
    assert [c.text for c in state.content if c.kind == "text"] == ["late answer"]
    assert len(lifecycle.terminal_success) == 1 and not lifecycle.terminal_failures
    assert len(harness.transport.requests) == 1


@pytest.mark.asyncio
async def test_idle_stream_past_the_real_deadline_is_the_ceiling(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    with monkeypatch.context() as patched:
        patched.setattr(gemini_turn, "ABANDON_TIMEOUT_S", 0.05)  # this wire never says it stopped
        state, lifecycle = await stalled_turn(harness, flip_after_opens=None, deadline_s=1.0)
    assert state.termination == TerminationReason.CEILING
    assert len(lifecycle.terminal_failures) == 1 and not lifecycle.terminal_success
    assert len(harness.transport.opened) >= 2  # idle reads were cycles, not the ceiling


@pytest.mark.asyncio
async def test_idle_read_surfaces_as_a_read_timeout_not_a_bare_timeout(
    harness: Harness,
) -> None:
    import httpx

    harness.transport.responses.append(interaction("running", status="in_progress"))
    harness.transport.block = True
    io = GeminiTurnIO(harness.backend, SCOPE, harness.session)
    stream = await io.open_stream(read_timeout_s=0.1)
    await io.send([{"type": "user.message", "content": [{"type": "text", "text": "hi"}]}])
    for _ in await io.replay_turn_events(reconcile=False):
        await stream.__anext__()
    with pytest.raises(httpx.ReadTimeout):
        await stream.__anext__()
    assert harness.transport.close_count == 1
    with pytest.raises(StopAsyncIteration):
        await stream.__anext__()


def test_argon_runs_as_its_own_channel_model() -> None:
    from daimon.core.mux_backend import TurnRuntime
    from daimon.core.turn.gemini import GeminiDeployment, GeminiJournal, _runtime_model

    deployment = GeminiDeployment(
        "digest",
        1,
        "project",
        AgentSpec(name="w", model=ModelRef(provider="gemini", id="gemini-4-argon")),
        EnvironmentSpec(name="e"),
    )
    runtime = TurnRuntime(
        transport_factory=lambda config, scope: None,
        journal=GeminiJournal(MemoryStorage(), MemoryStateStore(), deployment),
        usage_store=None,
    )
    assert _runtime_model(runtime) == "gemini-4-argon"  # pyright: ignore[reportPrivateUsage]


@pytest.mark.asyncio
async def test_a_persons_image_and_video_reach_gemini_natively_and_still_display(
    harness: Harness,
) -> None:
    """The host's video block becomes an Interactions `video` input, and the turn's own
    user message frames (by name) instead of failing the display of the turn."""
    harness.transport.responses.append(interaction("first", text="blue then red"))
    io = GeminiTurnIO(harness.backend, SCOPE, harness.session)
    stream = await io.open_stream(read_timeout_s=1)
    image = {"type": "base64", "media_type": "image/png", "data": "aGk="}
    video = {"type": "base64", "media_type": "video/mp4", "data": "AAAAGGZ0eXBpc29t"}
    await io.send(
        [
            {
                "type": "user.message",
                "content": cast(
                    Any,
                    [
                        {"type": "image", "source": image},
                        {"type": "video", "source": video},
                        {"type": "text", "text": "what changes?"},
                    ],
                ),
            }
        ]
    )
    frames = [frame async for frame in stream]
    assert harness.transport.requests[0]["input"] == [
        {"type": "text", "text": "what changes?"},
        {"type": "image", "data": "aGk=", "mime_type": "image/png"},
        {"type": "video", "data": "AAAAGGZ0eXBpc29t", "mime_type": "video/mp4"},
    ]
    [user] = [f.native for f in frames if f.native is not None and f.native.type == "user.message"]
    assert [block.text for block in user.content if block.type == "text"] == [
        "[image image/png]",
        "[video video/mp4, 12 bytes]",
        "what changes?",
    ]
    assert any(f.native is not None and f.native.type == "agent.message" for f in frames), (
        "the turn still answers"
    )
