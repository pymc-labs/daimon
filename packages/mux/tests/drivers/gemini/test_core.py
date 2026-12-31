"""Offline Gemini port probes using documented wire records and no provider access."""

import asyncio
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta, timezone

import pytest
from mux.contracts.actions import NativeInput, UserMessage, UserToolResult
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.contracts.events import ImagePart, NativePart, TextPart, ToolResultPayload, VideoPart
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ChannelRef, ModelRef, PageRequest, ResourceRef, Scope, ThreadRef
from mux.contracts.ports import ManagedAgents, Steering
from mux.contracts.resources import (
    AgentSpec,
    EnvironmentSpec,
    MCPConnection,
    Session,
    SessionSpec,
    ToolSpec,
)
from mux.contracts.usage import UsageObservation
from mux.drivers.gemini import GeminiManagedAgents
from mux.drivers.gemini.core import MAX_INLINE_VIDEO_BYTES, compile_agent
from mux.drivers.gemini.storage import ALL, Keys
from mux.drivers.gemini.transport import NO_TOOLS_TOOL, Object, close_iterator
from mux.drivers.gemini.usage import observation_from_interaction
from mux.errors import (
    ContinuityLost,
    ExtensionVersionError,
    OperationConflict,
    ProviderError,
    ScopeViolation,
    UnsupportedCapability,
)
from mux.profiles.gemini import OPT_IN_MODELS
from mux.state.memory import MemoryStateStore
from mux.testing.drivers.gemini.fake import FakeTransport, MemoryStorage
from pydantic import JsonValue

SCOPE = Scope(tenant_id="t", account_id="a", principal_id="p", authorization_id="allowed")
THREAD = ThreadRef(
    channel=ChannelRef(tenant_id="t", platform="discord", channel_id="c"), thread_id="th"
)
MESSAGE = UserMessage(content=(TextPart(text="hello"),))


def native(id_: str = "i1", status: str = "completed", **extra: JsonValue) -> Object:
    stamp = datetime.now(UTC).isoformat()
    return {
        "id": id_,
        "status": status,
        "created": stamp,
        "updated": stamp,
        "environment_id": "e1",
        "steps": [{"type": "model_output", "content": [{"type": "text", "text": "done"}]}],
        "usage": {
            "total_input_tokens": 10,
            "total_cached_tokens": 2,
            "total_output_tokens": 20,
            "total_thought_tokens": 3,
        },
        **extra,
    }


type Setup = tuple[
    GeminiManagedAgents, FakeTransport, MemoryStorage, MemoryStateStore, Session, SessionSpec
]


@pytest.fixture
async def setup() -> Setup:
    t, storage, state = FakeTransport(), MemoryStorage(), MemoryStateStore()
    ma = GeminiManagedAgents(t, storage=storage, state_store=state, account_scope_id="project")
    typed: ManagedAgents = ma
    assert typed is ma
    agent = await ma.agents.create(
        SCOPE,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash")),
        key="agent",
    )
    env = await ma.environments.create(SCOPE, EnvironmentSpec(name="e"), key="env")
    spec = SessionSpec(
        agent=agent.ref,
        agent_revision=agent.revision,
        environment=env.ref,
        config_revision=1,
        extensions={
            "gemini.session": ExtensionConfig(
                namespace="gemini.session",
                version=1,
                value={"thread": THREAD.model_dump(mode="json"), "binding_id": "b"},
            )
        },
    )
    s = await ma.sessions.create(SCOPE, spec, key="session")
    return ma, t, storage, state, s, spec


@pytest.mark.asyncio
async def test_two_turns_reuse_history_environment_and_immutable_default(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    assert not t.requests
    t.responses.extend([native(), native("i2")])
    first = await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="one")
    second = await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="two")
    assert first.turn_id != second.turn_id
    assert [request["tools"] for request in t.requests] == [[NO_TOOLS_TOOL], [NO_TOOLS_TOOL]]
    assert t.requests[1]["previous_interaction_id"] == "i1"
    assert t.requests[1]["environment"] == "e1"
    assert t.requests[1]["agent_config"] == {"type": "antigravity", "model": "gemini-3.8-flash"}
    page = await ma.events.list(SCOPE, s.ref, page=PageRequest())
    assert len([e for e in page.data if e.type == "user.message"]) == 2
    assert len([e for e in page.data if e.type == "session.turn_ended"]) == 2
    assert resolve_default(BackendConfig()).backend == "anthropic"
    config = ConfigRevision.create(
        THREAD.channel,
        1,
        resolve_default(
            BackendConfig(backend="gemini", profile="gemini.inline_reuse", model="gemini-3.8-flash")
        ),
    )
    assert "usage_observations" in ma.admit(config).satisfied
    assert not ma.capabilities().core


@pytest.mark.asyncio
async def test_a_message_with_an_image_sends_the_image_inline_after_its_text(setup: Setup) -> None:
    """An inline image rides along as an image block; a type Gemini cannot take is refused."""
    ma, t, _, _, s, _ = setup
    t.responses.append(native())
    picture = ImagePart(media_type="image/png", data_base64="aGk=")
    message = UserMessage(content=(TextPart(text="what is this?"), picture))
    await ma.events.send(SCOPE, s.ref, (message,), key="image")
    assert t.requests[0]["input"] == [
        {"type": "text", "text": "what is this?"},
        {"type": "image", "data": "aGk=", "mime_type": "image/png"},
    ], "the text block should come first, then the image with its media type"
    odd = UserMessage(content=(ImagePart(media_type="image/svg+xml", data_base64="aGk="),))
    with pytest.raises(UnsupportedCapability, match="input_modality"):
        await ma.events.send(SCOPE, s.ref, (odd,), key="svg")


@pytest.mark.asyncio
async def test_a_message_with_a_video_sends_it_inline_and_records_only_its_name(
    setup: Setup,
) -> None:
    """The live-checked Interactions shape: `{"type": "video", "data", "mime_type"}`. A
    QuickTime clip keeps `video/quicktime` (accepted live). The session record keeps a
    placeholder, never the bytes, and a resend with the same key is the same delivery."""
    ma, t, storage, state, s, _ = setup
    t.responses.append(native())
    clip = VideoPart(media_type="video/mp4", data_base64="AAAAGGZ0eXBpc29t")
    mov = VideoPart(media_type="video/quicktime", data_base64="AAAAFGZ0eXBxdCAg")
    message = UserMessage(content=(TextPart(text="watch this"), clip, mov))
    receipt = await ma.events.send(SCOPE, s.ref, (message,), key="video")
    assert t.requests[0]["input"] == [
        {"type": "text", "text": "watch this"},
        {"type": "video", "data": "AAAAGGZ0eXBpc29t", "mime_type": "video/mp4"},
        {"type": "video", "data": "AAAAFGZ0eXBxdCAg", "mime_type": "video/quicktime"},
    ]
    page = await ma.events.list(SCOPE, s.ref, page=PageRequest())
    sent = next(e for e in page.data if e.type == "user.message")
    assert sent.payload["content"] == [
        {"type": "text", "text": "watch this"},
        {"type": "text", "text": "[video video/mp4, 12 bytes]"},
        {"type": "text", "text": "[video video/quicktime, 12 bytes]"},
    ]
    assert "AAAAGGZ0eXBpc29t" not in repr(page.data)
    restarted = GeminiManagedAgents(
        t, storage=storage, state_store=state, account_scope_id="project"
    )
    assert await restarted.events.send(SCOPE, s.ref, (message,), key="video") == receipt
    assert len(t.requests) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "parts",
    [
        (VideoPart(media_type="video/x-flv", data_base64="aGk="),),
        (
            VideoPart(
                media_type="video/mp4", data_base64="A" * (MAX_INLINE_VIDEO_BYTES // 3 * 4 + 4)
            ),
        ),
        (
            VideoPart(
                media_type="video/mp4", data_base64="A" * (MAX_INLINE_VIDEO_BYTES // 3 * 2 + 4)
            ),
            VideoPart(
                media_type="video/webm", data_base64="A" * (MAX_INLINE_VIDEO_BYTES // 3 * 2 + 4)
            ),
        ),
    ],
    ids=["unknown-type", "one-over-cap", "together-over-cap"],
)
async def test_a_video_gemini_cannot_take_is_refused_before_any_request(
    setup: Setup, parts: tuple[VideoPart, ...]
) -> None:
    ma, t, _, _, s, _ = setup
    with pytest.raises(UnsupportedCapability, match="input_modality"):
        await ma.events.send(SCOPE, s.ref, (UserMessage(content=parts),), key="refused")
    assert not t.requests


@pytest.mark.asyncio
async def test_send_is_idempotent_after_restart_and_rejects_conflicting_content(
    setup: Setup,
) -> None:
    ma, t, storage, state, s, _ = setup
    t.responses.append(native())
    receipt = await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="send")
    restarted = GeminiManagedAgents(
        t, storage=storage, state_store=state, account_scope_id="project"
    )
    assert await restarted.events.send(SCOPE, s.ref, (MESSAGE,), key="send") == receipt
    with pytest.raises(OperationConflict):
        await restarted.events.send(
            SCOPE, s.ref, (UserMessage(content=(TextPart(text="different"),)),), key="send"
        )
    assert len(t.requests) == 1


@pytest.mark.asyncio
async def test_uncertain_delivery_never_resends_or_starts_another_root(setup: Setup) -> None:
    ma, t, storage, state, s, _ = setup
    t.responses.append(ProviderError("transient_network", retryable=True))
    receipt = await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="send")
    assert receipt.status == "outcome_unknown"
    restarted = GeminiManagedAgents(
        t, storage=storage, state_store=state, account_scope_id="project"
    )
    assert await restarted.events.send(SCOPE, s.ref, (MESSAGE,), key="send") == receipt
    with pytest.raises(UnsupportedCapability, match="unreconciled_delivery"):
        await restarted.events.send(SCOPE, s.ref, (MESSAGE,), key="new-key")
    assert len(t.requests) == 1


@pytest.mark.asyncio
async def test_cross_tenant_account_provider_and_principal_rejections_precede_io(
    setup: Setup,
) -> None:
    ma, t, _, _, s, _ = setup
    for change in ({"tenant_id": "foreign"}, {"account_id": "foreign"}):
        with pytest.raises(ScopeViolation):
            await ma.sessions.retrieve(SCOPE.model_copy(update=change), s.ref)
    with pytest.raises(ScopeViolation):
        await ma.events.send(
            SCOPE, s.ref.model_copy(update={"account_scope_id": "foreign"}), (MESSAGE,), key="no"
        )
    t.responses.append(native())
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="send")
    with pytest.raises(ScopeViolation):
        await ma.events.send(
            SCOPE.model_copy(update={"principal_id": "foreign"}), s.ref, (MESSAGE,), key="send"
        )
    assert len(t.requests) == 1


@pytest.mark.asyncio
async def test_expiry_is_visible_and_never_creates_a_fresh_environment(setup: Setup) -> None:
    ma, t, storage, _, s, _ = setup
    t.responses.append(native())
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    async with storage.transaction() as records:
        records.sessions[s.ref.id].workspace_expires_at = datetime.now(UTC) - timedelta(seconds=1)
    with pytest.raises(ContinuityLost, match="expired") as exc:
        await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="second")
    assert exc.value.binding_id == "b"
    assert len(t.requests) == 1


@pytest.mark.asyncio
async def test_deleted_history_and_replaced_environment_refuse_continuation(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    t.responses.append(native())
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    t.saved["i1"]["environment_id"] = "replacement"
    with pytest.raises(ContinuityLost, match="replaced"):
        await ma.sessions.retrieve(SCOPE, s.ref)
    t.saved.clear()
    with pytest.raises(ContinuityLost):
        await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="second")
    assert len(t.requests) == 1


@pytest.mark.asyncio
async def test_required_action_continuation_keeps_root_until_real_completion(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    t.responses.extend(
        [
            native(
                status="requires_action",
                steps=[
                    {
                        "type": "function_call",
                        "id": "call",
                        "name": "weather",
                        "arguments": {"city": "Oslo"},
                    }
                ],
            ),
            native("i2"),
        ]
    )
    first = await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    waiting = await ma.sessions.retrieve(SCOPE, s.ref)
    assert waiting.state == "requires_action"
    assert waiting.required_actions[0].call_id == "call"
    second = await ma.events.send(
        SCOPE,
        s.ref,
        (UserToolResult(action_id="call", content=(TextPart(text="cold"),)),),
        key="result",
    )
    assert second.turn_id == first.turn_id
    assert [request["tools"] for request in t.requests] == [[NO_TOOLS_TOOL], [NO_TOOLS_TOOL]]
    assert t.requests[1]["input"] == [
        {"type": "function_result", "name": "weather", "call_id": "call", "result": "cold"}
    ]
    await ma.events.reconcile(SCOPE, s.ref)
    page = await ma.events.list(SCOPE, s.ref, page=PageRequest())
    assert len([e for e in page.data if e.type == "session.turn_ended"]) == 1


@pytest.mark.asyncio
async def test_auto_executed_filesystem_call_is_not_a_pending_host_action(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    t.responses.extend(
        [
            native(
                status="requires_action",
                steps=[
                    {
                        "type": "function_call",
                        "id": "fs",
                        "name": "write_file",
                        "arguments": {"path": "/workspace/weather.txt", "content": "forecast"},
                    },
                    {
                        "type": "function_result",
                        "call_id": "fs",
                        "name": "write_file",
                        "result": "written",
                    },
                    {
                        "type": "function_call",
                        "id": "custom",
                        "name": "weather",
                        "arguments": {"city": "Oslo"},
                    },
                ],
            ),
            native("i2"),
        ]
    )
    first = await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    waiting = await ma.sessions.retrieve(SCOPE, s.ref)
    assert [a.call_id for a in waiting.required_actions] == ["custom"]
    journal = await ma.events.list(SCOPE, s.ref, page=PageRequest())
    pending = [e for e in journal.data if e.type == "session.requires_action"]
    assert len(pending) == 1
    assert pending[0].payload["actions"] == [waiting.required_actions[0].model_dump(mode="json")]
    with pytest.raises(UnsupportedCapability):
        await ma.events.send(
            SCOPE,
            s.ref,
            (UserToolResult(action_id="fs", content=(TextPart(text="again"),)),),
            key="completed-result",
        )
    assert len(t.requests) == 1
    assert await ma.events.list(SCOPE, s.ref, page=PageRequest()) == journal
    result = await ma.events.send(
        SCOPE,
        s.ref,
        (UserToolResult(action_id="custom", content=(TextPart(text="cold"),)),),
        key="pending-result",
    )
    assert result.turn_id == first.turn_id
    assert t.requests[1]["input"] == [
        {"type": "function_result", "name": "weather", "call_id": "custom", "result": "cold"}
    ]


@pytest.mark.asyncio
async def test_unresolved_native_action_stays_visible_after_completed_calls(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    t.responses.append(
        native(
            status="requires_action",
            steps=[
                {"type": "function_call", "id": "fs", "name": "write_file", "arguments": {}},
                {"type": "function_result", "call_id": "fs", "result": "written"},
                {"type": "pending_native_action", "id": "unknown"},
            ],
        )
    )
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    waiting = await ma.sessions.retrieve(SCOPE, s.ref)
    assert waiting.state == "requires_action"
    assert len(waiting.required_actions) == 1
    action = waiting.required_actions[0]
    assert action.kind == "native" and action.call_id is None
    with pytest.raises(UnsupportedCapability):
        await ma.events.send(
            SCOPE,
            s.ref,
            (UserToolResult(action_id=action.id, content=(TextPart(text="x"),)),),
            key="unsupported-result",
        )
    journal = await ma.events.list(SCOPE, s.ref, page=PageRequest())
    assert any(e.type == "session.requires_action" for e in journal.data)
    assert not any(e.type == "session.turn_ended" for e in journal.data)
    assert len(t.requests) == 1


@pytest.mark.asyncio
async def test_previews_and_eof_do_not_complete_or_bill_a_turn(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    t.responses.append(native(status="in_progress", steps=[], usage=None))
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    t.streams["i1"] = [
        {"event_type": "step.delta", "index": 0, "delta": {"type": "text", "text": ""}},
        {"event_type": "step.delta", "index": 0, "delta": {"type": "text", "text": "preview"}},
        {"event_type": "step.delta", "index": 1, "delta": {"type": "thought_summary"}},
        {"event_type": "native.child.completed"},
    ]
    streamed = [e async for e in ma.events.stream(SCOPE, s.ref, previews=True)]
    assert len(streamed) == 1 and streamed[0].authority == "preview", "only text is a piece"
    assert t.stream_closed
    current = await ma.sessions.retrieve(SCOPE, s.ref)
    assert current.state == "running" and current.active_root_turn is not None
    assert (await ma.usage.reconcile(SCOPE, s.ref))[0].output_tokens is None


@pytest.mark.asyncio
@pytest.mark.parametrize("place", ["event", "interaction", "metadata"])
async def test_a_run_tells_what_it_used_so_far_on_its_stream_alone(
    setup: Setup, place: str
) -> None:
    ma, t, _, _, s, _ = setup
    t.responses.append(native(status="in_progress", steps=[], usage=None))
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    # observed 2026-12-28 that the stream tells tokens; which place is documented only.
    used: JsonValue = {"total_input_tokens": 40, "total_output_tokens": 7}
    told: Object = {"usage": used} if place == "event" else {place: {"usage": used}}
    t.streams["i1"] = [{"event_type": "step.stop", "index": 0, **told}]
    assert [e async for e in ma.events.stream(SCOPE, s.ref)] == [], "only whoever asks hears it"
    [event] = [e async for e in ma.events.stream(SCOPE, s.ref, previews=True)]
    assert (event.type, event.authority) == ("usage.observed", "preview")
    assert event.native.record == {"id": "i1", "status": "in_progress", "usage": used}
    assert (await ma.usage.reconcile(SCOPE, s.ref))[0].output_tokens is None, "it is not saved"


@pytest.mark.asyncio
async def test_an_update_that_names_no_status_also_tells_what_the_run_used(setup: Setup) -> None:
    """Its run is read, as its status may have changed, and what it tells is heard too."""
    ma, t, _, _, s, _ = setup
    t.responses.append(native(status="in_progress", steps=[], usage=None))
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    t.streams["i1"] = [{"event_type": "interaction.status_update", "metadata": {"usage": _used(7)}}]
    reads = len(t.read_requests)
    heard = [e async for e in ma.events.stream(SCOPE, s.ref, previews=True)]
    assert [e.type for e in heard if e.authority == "preview"] == ["usage.observed"]
    assert len(t.read_requests) == reads + 1


def _used(output_tokens: int) -> Object:
    return {
        "total_input_tokens": 40,
        "total_output_tokens": output_tokens,
        "total_thought_tokens": 0,
    }


def _running(untold: UsageObservation, output_tokens: int) -> UsageObservation:
    """What the stream of a run said it had used so far."""
    assert untold.turn_id is not None and untold.model is not None
    return observation_from_interaction(
        {"id": "i1", "status": "in_progress", "usage": _used(output_tokens)},
        untold.session,
        revision=1,
        observed_at=datetime.now(UTC),
        root_turn=untold.turn_id,
        model=untold.model,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("told", [30, 40, 55], ids=["less", "the-same", "more"])
async def test_what_a_cut_off_run_used_is_an_estimate_until_gemini_tells_it(
    setup: Setup, told: int
) -> None:
    ma, t, _, _, s, _ = setup
    # Gemini's `updated` stays equal to `created`, so every read has the same stamp.
    stamp = datetime.now(UTC).replace(microsecond=0).isoformat()

    def read(status: str, usage: Object | None) -> Object:
        return native(status=status, steps=[], usage=usage, created=stamp, updated=stamp)

    async def last() -> UsageObservation:
        return (await ma.usage.list(SCOPE, s.ref, page=PageRequest())).data[-1]

    t.responses.append(read("in_progress", None))
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    untold = await last()
    await ma.usage.keep_running(SCOPE, s.ref, _running(untold, 40))
    kept = await last()
    assert (kept.id, kept.revision) == (untold.id, 2)
    assert (kept.completeness, kept.estimated, kept.final) == ("measured", True, False)
    assert (kept.input_tokens, kept.output_tokens, kept.native_meter) == (40, 40, _used(40))

    t.saved["i1"] = read("cancelled", None)
    await ma.usage.reconcile(SCOPE, s.ref)
    ended = await last()
    assert (ended.revision, ended.estimated, ended.final) == (3, True, True)
    assert ended.output_tokens == 40, "a read that tells no usage takes nothing back"
    assert (await ma.sessions.retrieve(SCOPE, s.ref)).state == "idle"

    t.saved["i1"] = read("cancelled", _used(told))
    await ma.usage.reconcile(SCOPE, s.ref)
    reported = await last()
    assert (reported.revision, reported.estimated, reported.final) == (4, False, True)
    assert reported.output_tokens == told
    await ma.usage.reconcile(SCOPE, s.ref)
    assert await last() == reported


@pytest.mark.asyncio
async def test_an_estimate_never_replaces_what_gemini_told(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    t.responses.append(native(usage=_used(20)))
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    [told] = await ma.usage.reconcile(SCOPE, s.ref)
    await ma.usage.keep_running(SCOPE, s.ref, _running(told, 40))
    assert await ma.usage.reconcile(SCOPE, s.ref) == (told,)


@pytest.mark.asyncio
async def test_cancel_receipt_retains_occupancy_until_observed_stop(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    t.responses.append(native(status="in_progress", steps=[]))
    sent = await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    assert sent.turn_id is not None
    receipt = await ma.events.cancel(SCOPE, s.ref, turn_id=sent.turn_id, key="cancel")
    assert receipt.status == "requested"
    deadline = datetime.now(UTC) + timedelta(seconds=1)
    assert not (await ma.events.wait_stopped(SCOPE, receipt, deadline=deadline)).stopped
    assert (await ma.sessions.retrieve(SCOPE, s.ref)).state == "running"
    t.saved["i1"]["status"] = "cancelled"
    stop = await ma.events.wait_stopped(SCOPE, receipt, deadline=deadline)
    assert stop.stopped and stop.outcome == "interrupted"
    assert (await ma.sessions.retrieve(SCOPE, s.ref)).state == "idle"


@pytest.mark.asyncio
async def test_usage_null_corrections_and_stale_replay_preserve_identity(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    t.responses.append(native(usage=None))
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    for count in (100, 120, 110):
        t.saved["i1"]["usage"] = {
            "total_input_tokens": 10,
            "total_output_tokens": count,
            "total_thought_tokens": 0,
        }
        t.saved["i1"]["updated"] = datetime.now(UTC).isoformat()
        await ma.usage.reconcile(SCOPE, s.ref)
    observations = await ma.usage.list(SCOPE, s.ref, page=PageRequest())
    assert [(o.revision, o.output_tokens) for o in observations.data] == [
        (1, None),
        (2, 100),
        (3, 120),
        (4, 110),
    ]
    assert len({o.id for o in observations.data}) == 1
    assert observations.data[-1].input_cached_tokens is None
    await ma.usage.reconcile(SCOPE, s.ref)
    assert await ma.usage.list(SCOPE, s.ref, page=PageRequest()) == observations
    t.saved["i1"]["updated"] = "2026-01-01T00:00:00Z"
    t.saved["i1"]["usage"] = {"total_output_tokens": 999, "total_thought_tokens": 0}
    await ma.usage.reconcile(SCOPE, s.ref)
    assert await ma.usage.list(SCOPE, s.ref, page=PageRequest()) == observations


@pytest.mark.asyncio
@pytest.mark.parametrize("restart", [False, True])
@pytest.mark.parametrize("offsets", [False, True])
async def test_equal_meter_advances_native_watermark_without_charge(
    setup: Setup, restart: bool, offsets: bool
) -> None:
    ma, t, storage, state, s, _ = setup
    t0 = datetime.now(UTC) - timedelta(seconds=3)

    def snapshot(seconds: int, count: int, offset: int = 0) -> Object:
        stamp = (t0 + timedelta(seconds=seconds)).astimezone(timezone(timedelta(hours=offset)))
        return native(
            updated=stamp.isoformat(),
            usage={"total_output_tokens": count, "total_thought_tokens": 0},
        )

    t.responses.append(snapshot(0, 10))
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    before = await ma.usage.list(SCOPE, s.ref, page=PageRequest())
    t.saved["i1"] = snapshot(2, 10, -6 if offsets else 0)
    assert await ma.usage.reconcile(SCOPE, s.ref) == before.data
    if restart:
        ma = GeminiManagedAgents(
            t, storage=storage, state_store=state.restart(), account_scope_id="project"
        )
    t.saved["i1"] = snapshot(1, 1, 9 if offsets else 0)
    t.saved["i1"]["status"] = "in_progress"
    assert await ma.usage.reconcile(SCOPE, s.ref) == before.data
    assert (await ma.sessions.retrieve(SCOPE, s.ref)).state == "idle"
    journal = await ma.events.list(SCOPE, s.ref, page=PageRequest())
    assert sum(e.type == "usage.observed" for e in journal.data) == 1
    t.saved["i1"] = snapshot(3, 11)
    updated = await ma.usage.reconcile(SCOPE, s.ref)
    assert [(o.revision, o.output_tokens) for o in updated] == [(1, 10), (2, 11)]


@pytest.mark.asyncio
async def test_same_second_fractional_provider_time_is_a_newer_correction(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    stamp = datetime.now(UTC).replace(microsecond=0)
    t.responses.append(
        native(
            updated=stamp.isoformat().replace("+00:00", "Z"),
            usage={"total_output_tokens": 10, "total_thought_tokens": 0},
        )
    )
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    t.saved["i1"]["updated"] = (
        (stamp + timedelta(microseconds=500000)).isoformat().replace("+00:00", "Z")
    )
    t.saved["i1"]["usage"] = {"total_output_tokens": 11, "total_thought_tokens": 0}
    observations = await ma.usage.reconcile(SCOPE, s.ref)
    assert [(o.revision, o.output_tokens) for o in observations] == [(1, 10), (2, 11)]


@pytest.mark.asyncio
async def test_open_saved_model_output_cannot_truncate_authoritative_history(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    response = native(
        status="in_progress",
        steps=[{"type": "model_output", "content": [{"type": "text", "text": "hel"}]}],
    )
    t.responses.append(response)
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    await ma.events.reconcile(SCOPE, s.ref)
    partial = await ma.events.list(SCOPE, s.ref, page=PageRequest())
    assert not any(e.type == "agent.message" for e in partial.data)
    assert (await ma.sessions.retrieve(SCOPE, s.ref)).state == "running"
    t.saved["i1"] = native(
        steps=[{"type": "model_output", "content": [{"type": "text", "text": "hello"}]}],
    )
    await ma.events.reconcile(SCOPE, s.ref)
    await ma.events.reconcile(SCOPE, s.ref)
    final = await ma.events.list(SCOPE, s.ref, page=PageRequest())
    messages = [e for e in final.data if e.type == "agent.message"]
    assert len(messages) == 1 and messages[0].authority == "record"
    assert messages[0].payload["content"] == [{"type": "text", "text": "hello"}]
    assert sum(e.type == "session.turn_ended" for e in final.data) == 1


@pytest.mark.asyncio
async def test_usage_includes_thoughts_and_keeps_raw_meter(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    response = native()
    t.responses.append(response)
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    observation = (await ma.usage.reconcile(SCOPE, s.ref))[0]
    assert observation.output_tokens == 23 and observation.output_reasoning_tokens == 3
    assert observation.input_tokens == 10 and observation.input_cached_tokens == 2
    assert observation.input_cache_write_tokens is None
    assert observation.native_meter == response["usage"]


@pytest.mark.asyncio
async def test_extension_bypass_and_missing_model_are_refused(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    with pytest.raises(UnsupportedCapability):
        await ma.events.send(
            SCOPE,
            s.ref,
            (
                NativeInput(
                    extension=ExtensionConfig(namespace="gemini.bypass", version=1, value={})
                ),
            ),
            key="bypass",
        )
    with pytest.raises(ExtensionVersionError):
        ma.extension(Steering, namespace="gemini.session", version=99)
    assert not t.requests


@pytest.mark.asyncio
async def test_open_stream_closes_connection_without_first_iteration(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    t.responses.append(native(status="in_progress"))
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    opened = await ma.events.open_stream(SCOPE, s.ref)
    await close_iterator(opened)
    assert t.stream_closed


@pytest.mark.asyncio
async def test_cancel_key_replays_without_another_provider_request(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    t.responses.append(native(status="in_progress"))
    sent = await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    assert sent.turn_id is not None
    a = await ma.events.cancel(SCOPE, s.ref, turn_id=sent.turn_id, key="cancel")
    b = await ma.events.cancel(SCOPE, s.ref, turn_id=sent.turn_id, key="cancel")
    assert a == b and t.cancelled == ["i1"]


def test_gemini_requires_an_explicit_profile_and_model() -> None:
    from mux.errors import InvalidConfig

    for configuration in (
        BackendConfig(backend="gemini", model="gemini-3.8-flash"),
        BackendConfig(backend="gemini", profile="gemini.inline_reuse"),
    ):
        with pytest.raises(InvalidConfig):
            resolve_default(configuration)


@pytest.mark.asyncio
async def test_crash_after_provider_acceptance_retains_uncertainty_across_restart(
    setup: Setup,
) -> None:
    _, _, storage, state, s, _ = setup

    class CrashTransport(FakeTransport):
        async def create(self, request: Mapping[str, JsonValue]) -> Object:
            await super().create(request)
            raise RuntimeError("synthetic process death after provider acceptance")

    crash = CrashTransport()
    crash.responses.append(native())
    first = GeminiManagedAgents(
        crash, storage=storage, state_store=state, account_scope_id="project"
    )
    with pytest.raises(RuntimeError, match="synthetic process death"):
        await first.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    assert "i1" in crash.saved  # upstream accepted independently of local rollback
    restarted = GeminiManagedAgents(
        crash, storage=storage, state_store=state, account_scope_id="project"
    )
    receipt = await restarted.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    assert receipt.status == "outcome_unknown"
    with pytest.raises(UnsupportedCapability, match="unreconciled_delivery"):
        await restarted.events.send(SCOPE, s.ref, (MESSAGE,), key="new-key")
    assert len(crash.requests) == 1


@pytest.mark.asyncio
async def test_malformed_post_acknowledgement_cannot_release_send_guard(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    t.responses.append({"id": "i1"})
    with pytest.raises(ProviderError, match="malformed_interaction"):
        await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    with pytest.raises(UnsupportedCapability, match="unreconciled_delivery"):
        await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="new-key")
    assert len(t.requests) == 1


@pytest.mark.asyncio
async def test_saved_host_builtin_and_mcp_tools_keep_provenance_and_exact_results(
    setup: Setup,
) -> None:
    ma, t, _, _, s, _ = setup
    t.responses.append(
        native(
            steps=[
                {
                    "type": "code_execution_call",
                    "id": "code",
                    "arguments": {"language": "python", "code": "print(55)"},
                },
                {"type": "code_execution_result", "call_id": "code", "result": "55\n"},
                {
                    "type": "mcp_server_tool_call",
                    "id": "mcp",
                    "name": "sum",
                    "server_name": "math",
                    "arguments": {"x": 1},
                },
                {"type": "mcp_server_tool_result", "call_id": "mcp", "result": {"total": 1}},
            ]
        )
    )
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    page = await ma.events.list(SCOPE, s.ref, page=PageRequest())
    calls = [e.payload for e in page.data if e.type == "agent.tool_use"]
    results = [e.typed_payload() for e in page.data if e.type == "agent.tool_result"]
    assert [(c["call_id"], c["executor"]) for c in calls] == [("code", "agent"), ("mcp", "mcp")]
    assert calls[1]["mcp_server"] == "math"
    assert isinstance(results[0], ToolResultPayload)
    assert results[0].content == (TextPart(text="55\n"),)
    assert isinstance(results[1], ToolResultPayload)
    rich = results[1].content[0]
    assert isinstance(rich, NativePart)
    assert rich.payload["result"] == {"total": 1}


@pytest.mark.asyncio
async def test_durable_acknowledgement_recovers_projection_after_commit_crash(setup: Setup) -> None:
    _, t, storage, state, s, _ = setup
    from mux.state.memory import SimulatedCrash

    crashing = state.restart(crash={"advance_operation": "after_commit"})
    first = GeminiManagedAgents(
        t, storage=storage, state_store=crashing, account_scope_id="project"
    )
    t.responses.append(native())
    with pytest.raises(SimulatedCrash):
        await first.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    restarted = GeminiManagedAgents(
        t, storage=storage, state_store=state.restart(), account_scope_id="project"
    )
    receipt = await restarted.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    assert receipt.status == "queued" and receipt.input_ids == ("i1",)
    page = await restarted.events.list(SCOPE, s.ref, page=PageRequest())
    assert [e.type for e in page.data].count("user.message") == 1
    assert [e.type for e in page.data].count("session.turn_ended") == 1
    assert len(t.requests) == 1


@pytest.mark.parametrize("tools", [None, ()])
def test_unconfigured_agent_compiles_an_explicit_empty_tools_list(
    tools: tuple[ToolSpec, ...] | None,
) -> None:
    spec = AgentSpec(
        name="bounded", model=ModelRef(provider="gemini", id="gemini-3.8-flash"), tools=tools
    )
    assert compile_agent(spec)["tools"] == [NO_TOOLS_TOOL]


def test_configured_agent_compiles_only_declared_builtin_custom_and_mcp_tools() -> None:
    spec = AgentSpec(
        name="bounded",
        model=ModelRef(provider="gemini", id="gemini-3.8-flash"),
        tools=(
            ToolSpec(name="code_execution", kind="builtin"),
            ToolSpec(name="weather", kind="custom"),
        ),
        mcp_servers=(MCPConnection(name="owned", url="https://owned.example/mcp"),),
    )
    assert compile_agent(spec)["tools"] == [
        {"type": "code_execution"},
        {"type": "function", "name": "weather", "description": "", "parameters": {}},
        {"type": "mcp_server", "name": "owned", "url": "https://owned.example/mcp"},
    ]


def test_removed_model_preserves_default_selections_and_thread_mode() -> None:
    from mux.profiles import BackendSelection, backend_selection, runnable_selection

    assert BackendSelection(BackendConfig(), ("per_caller",)).allowed_models is None
    assert backend_selection("gemini").model == "gemini-3.8-flash"
    assert backend_selection("openai").model == "gpt-6-luna"
    assert resolve_default(None).backend == "anthropic"
    cheap = BackendConfig(
        backend="gemini", profile="gemini.inline_reuse", model="gemini-3.5-flash-lite"
    )
    assert not runnable_selection(resolve_default(cheap))
    assert not runnable_selection(
        resolve_default(cheap.model_copy(update={"thread_mode": "shared"}))
    )
    assert not runnable_selection(
        resolve_default(cheap.model_copy(update={"model": "gemini-3.5-pro"}))
    )


@pytest.mark.parametrize("model", OPT_IN_MODELS)
def test_opt_in_model_is_an_opt_in_gemini_selection_that_never_changes_the_default(
    model: str,
) -> None:
    from mux.profiles import backend_selection, runnable_selection, tariff_gated

    assert backend_selection("gemini").model == "gemini-3.8-flash"
    opted = BackendConfig(backend="gemini", profile="gemini.inline_reuse", model=model)
    assert runnable_selection(resolve_default(opted))
    assert runnable_selection(resolve_default(opted.model_copy(update={"thread_mode": "shared"})))
    assert tariff_gated(resolve_default(opted)), "an opt-in model needs a current price"
    for near in (f"{model}-preview", "gemini-4", model.title()):
        assert not runnable_selection(resolve_default(opted.model_copy(update={"model": near})))


@pytest.mark.parametrize("ceiling", (False, 0, -1, 65_537, "4096"))
def test_model_output_cap_is_strict_and_bounded(ceiling) -> None:
    spec = AgentSpec(name="chat", model=ModelRef(provider="gemini", id="gemini-3.8-flash"))
    with pytest.raises(UnsupportedCapability, match="capped_model_request"):
        compile_agent(spec, max_output_tokens=ceiling)


async def test_capped_model_turns_keep_conversation_and_budget_after_restart() -> None:
    transport, storage, state = FakeTransport(), MemoryStorage(), MemoryStateStore()
    driver = GeminiManagedAgents(
        transport,
        storage=storage,
        state_store=state,
        account_scope_id="project",
        max_output_tokens=4096,
    )
    agent = await driver.agents.create(
        SCOPE,
        AgentSpec(
            name="chat", model=ModelRef(provider="gemini", id="gemini-3.8-flash"), system="Kept"
        ),
        key="agent",
    )
    session = await driver.sessions.create(
        SCOPE,
        SessionSpec(
            agent=agent.ref,
            agent_revision=agent.revision,
            config_revision=1,
            extensions={
                "gemini.session": ExtensionConfig(
                    namespace="gemini.session",
                    version=1,
                    value={"thread": THREAD.model_dump(mode="json"), "binding_id": "capped"},
                )
            },
        ),
        key="session",
    )
    assert session.continuity.workspace == session.continuity.processes == "none"
    transport.responses.extend(
        [native("one", environment_id=None), native("two", environment_id=None)]
    )
    receipt = await driver.events.send(SCOPE, session.ref, (MESSAGE,), key="one")
    restarted = GeminiManagedAgents(
        transport,
        storage=storage,
        state_store=state,
        account_scope_id="project",
        max_output_tokens=4096,
    )
    assert await restarted.events.send(SCOPE, session.ref, (MESSAGE,), key="one") == receipt
    await restarted.events.send(SCOPE, session.ref, (MESSAGE,), key="two")
    assert len(transport.requests) == 2
    for body in transport.requests:
        assert body["model"] == "gemini-3.8-flash"
        assert body["generation_config"] == {"max_output_tokens": 4096}
        assert body["tools"] == [] and body["system_instruction"] == "Kept"
        assert not {"agent", "agent_config", "environment"} & body.keys()
    assert transport.requests[1]["previous_interaction_id"] == "one"
    async with storage.transaction() as records:
        records.sessions[session.ref.id].request["generation_config"] = {"max_output_tokens": 8192}
    with pytest.raises(UnsupportedCapability, match="changed_mcp_request_intent"):
        await restarted.events.send(SCOPE, session.ref, (MESSAGE,), key="tampered")
    assert len(transport.requests) == 2
    assert await state.get_operation(SCOPE, "tampered") is None


def high_demand() -> ProviderError:
    return ProviderError("overloaded", retryable=True, native_code="high_demand")


@pytest.fixture
def instant_read_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    from mux.drivers.gemini import core

    monkeypatch.setattr(core, "INTERACTION_READ_RETRY_DELAYS_S", (0.0,) * 5)


@pytest.mark.asyncio
@pytest.mark.usefixtures("instant_read_retries")
async def test_high_demand_read_is_retried_without_another_create(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    t.responses.append(native(status="in_progress", steps=[]))
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="one")
    t.reads["i1"] = [high_demand(), ProviderError("upstream", retryable=True), native()]
    snapshot = await ma.events.reconcile(SCOPE, s.ref)
    assert snapshot.state == "idle"
    assert len(t.requests) == 1
    assert t.read_requests == ["i1"] * 3


@pytest.mark.asyncio
@pytest.mark.usefixtures("instant_read_retries")
async def test_persistent_high_demand_read_is_bounded_then_surfaced(setup: Setup) -> None:
    from mux.drivers.gemini.core import INTERACTION_READ_RETRY_DELAYS_S

    ma, t, _, _, s, _ = setup
    t.responses.append(native(status="in_progress", steps=[]))
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="one")
    t.reads["i1"] = [high_demand() for _ in range(10)]
    with pytest.raises(ProviderError) as exc:
        await ma.events.reconcile(SCOPE, s.ref)
    assert exc.value.category == "overloaded"
    assert exc.value.native_code == "high_demand_read_retries_exhausted"
    assert len(t.read_requests) == len(INTERACTION_READ_RETRY_DELAYS_S) + 1
    assert len(t.requests) == 1


@pytest.mark.asyncio
@pytest.mark.usefixtures("instant_read_retries")
@pytest.mark.parametrize(
    "failure",
    [
        ProviderError("invalid_request", retryable=False),
        ProviderError("rate_limited", retryable=True),
        ProviderError("upstream", retryable=False, native_code="malformed_interaction"),
    ],
)
async def test_final_read_failures_are_not_retried(setup: Setup, failure: ProviderError) -> None:
    ma, t, _, _, s, _ = setup
    t.responses.append(native(status="in_progress", steps=[]))
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="one")
    t.reads["i1"] = [failure, native()]
    with pytest.raises(ProviderError) as exc:
        await ma.events.reconcile(SCOPE, s.ref)
    assert exc.value is failure
    assert t.read_requests == ["i1"]


@pytest.mark.asyncio
async def test_read_retry_stays_inside_the_caller_deadline(setup: Setup) -> None:
    import asyncio

    ma, t, _, _, s, _ = setup
    t.responses.append(native(status="in_progress", steps=[]))
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="one")
    t.reads["i1"] = [high_demand() for _ in range(10)]
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.1):
            await ma.events.reconcile(SCOPE, s.ref)
    assert t.read_requests == ["i1"]


@pytest.mark.asyncio
async def test_read_backoff_releases_the_account_lock_between_attempts(
    setup: Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio

    from mux.drivers.gemini import core

    monkeypatch.setattr(core, "INTERACTION_READ_RETRY_DELAYS_S", (2.0,) * 5)
    ma, t, _, _, s, _ = setup
    t.responses.append(native(status="in_progress", steps=[]))
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="one")
    t.reads["i1"] = [high_demand(), native()]
    backing_off = asyncio.create_task(ma.events.reconcile(SCOPE, s.ref))
    while not t.read_requests:
        await asyncio.sleep(0)
    # A sibling on the same account gets the storage lock during the backoff
    # (sleep >= 1s), instead of waiting it out or failing as busy.
    async with asyncio.timeout(0.5):
        await ma.events.list(SCOPE, s.ref, page=PageRequest())
    assert not backing_off.done()
    assert (await backing_off).state == "idle"
    assert t.read_requests == ["i1", "i1"] and len(t.requests) == 1


@pytest.mark.asyncio
@pytest.mark.usefixtures("instant_read_retries")
async def test_cancel_wait_retries_a_high_demand_read(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    t.responses.append(native(status="in_progress", steps=[]))
    sent = await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    assert sent.turn_id is not None
    receipt = await ma.events.cancel(SCOPE, s.ref, turn_id=sent.turn_id, key="cancel")
    t.read_requests.clear()
    t.reads["i1"] = [high_demand(), native(status="cancelled")]
    deadline = datetime.now(UTC) + timedelta(seconds=5)
    stop = await ma.events.wait_stopped(SCOPE, receipt, deadline=deadline)
    assert stop.stopped and stop.outcome == "interrupted"
    assert t.read_requests == ["i1", "i1"] and t.cancelled == ["i1"]
    assert len(t.requests) == 1


@pytest.mark.asyncio
async def test_cancel_wait_backoff_respects_the_deadline(
    setup: Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    from mux.drivers.gemini import core

    monkeypatch.setattr(core, "INTERACTION_READ_RETRY_DELAYS_S", (10.0,) * 5)
    ma, t, _, _, s, _ = setup
    t.responses.append(native(status="in_progress", steps=[]))
    sent = await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    assert sent.turn_id is not None
    receipt = await ma.events.cancel(SCOPE, s.ref, turn_id=sent.turn_id, key="cancel")
    t.read_requests.clear()
    t.reads["i1"] = [high_demand() for _ in range(10)]
    deadline = datetime.now(UTC) + timedelta(seconds=0.2)
    stop = await ma.events.wait_stopped(SCOPE, receipt, deadline=deadline)
    assert not stop.stopped
    assert t.read_requests == ["i1"]


@pytest.mark.asyncio
@pytest.mark.usefixtures("instant_read_retries")
async def test_usage_reconcile_retries_a_high_demand_read(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    t.responses.append(native())
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="one")
    t.read_requests.clear()
    t.reads["i1"] = [high_demand(), native()]
    assert await ma.usage.reconcile(SCOPE, s.ref)
    assert t.read_requests == ["i1", "i1"] and len(t.requests) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("reading", ["usage", "events"])
@pytest.mark.parametrize("change", ["removed", "replaced"])
async def test_reconcile_never_applies_a_read_to_an_interaction_changed_meanwhile(
    setup: Setup, reading: str, change: str
) -> None:
    """The provider reads run outside the records transaction; the result is applied
    in a short one afterwards. An interaction removed, or given to another turn, while
    its read ran must never receive that read."""
    ma, t, storage, _, s, _ = setup
    t.responses.append(native(usage=None))
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    before = await ma.usage.list(SCOPE, s.ref, page=PageRequest())
    t.saved["i1"]["usage"] = {
        "total_input_tokens": 10,
        "total_output_tokens": 100,
        "total_thought_tokens": 0,
    }
    t.saved["i1"]["updated"] = datetime.now(UTC).isoformat()
    real_get = t.get

    async def get_then_change(interaction: str) -> Object:
        raw = await real_get(interaction)
        async with storage.transaction() as records:  # another writer, mid-read
            record = records.sessions[s.ref.id]
            if change == "removed":
                del record.interactions[interaction]
            else:
                record.interactions[interaction] = "another-turn"
        return raw

    t.get = get_then_change  # type: ignore[method-assign]
    if reading == "usage":
        await asyncio.wait_for(ma.usage.reconcile(SCOPE, s.ref), 5)
    else:
        await asyncio.wait_for(ma.events.reconcile(SCOPE, s.ref), 5)
    assert await ma.usage.list(SCOPE, s.ref, page=PageRequest()) == before


@pytest.mark.asyncio
async def test_a_completed_interactions_events_are_delivered_while_a_writer_holds_records(
    setup: Setup,
) -> None:
    """J6g PAKM6G failed busy right after `interaction.completed`: the stream reconciled,
    then read the turn's events through the account's write transaction again. Another
    copy's writer taking the records row the moment the reconcile commits must not stop
    the events it just committed from being delivered, nor read them again."""
    ma, t, storage, _, s, _ = setup
    t.responses.append(native(status="in_progress", steps=[]))
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    t.saved["i1"] = native()
    t.streams["i1"] = [{"event_type": "interaction.completed"}]
    real_reconcile = ma.events._reconciled  # pyright: ignore[reportPrivateUsage]
    real_transaction, real_read = storage.transaction, storage.read
    held = False

    async def reconcile_then_a_writer_takes_the_row(scope: Scope, session: ResourceRef):
        nonlocal held
        result = await real_reconcile(scope, session)
        held = True
        return result

    def transaction(keys: Keys = ALL, *, after_dispatch: bool = False):
        if held:
            raise RuntimeError("records row held by another copy's writer")
        return real_transaction(keys, after_dispatch=after_dispatch)

    def read(keys: Keys = ALL):
        if held:
            raise RuntimeError("the stream read the records again")
        return real_read(keys)

    ma.events._reconciled = reconcile_then_a_writer_takes_the_row  # type: ignore[method-assign]
    storage.transaction = transaction  # type: ignore[method-assign]
    storage.read = read  # type: ignore[method-assign]
    streamed = [e async for e in ma.events.stream(SCOPE, s.ref)]
    assert held, "the writer took the row after the reconcile"
    assert any(e.type == "session.turn_ended" for e in streamed), [e.type for e in streamed]


async def test_an_unchanged_poll_writes_nothing_and_an_older_final_turn_is_not_read(
    setup: Setup,
) -> None:
    ma, t, storage, _, s, _ = setup
    t.responses.append(native(status="in_progress", steps=[]))
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    t.saved["i1"] = native(status="in_progress", steps=[])
    await ma.events.reconcile(SCOPE, s.ref)
    real_transaction, writes = storage.transaction, 0

    def counted(keys: Keys = ALL, *, after_dispatch: bool = False):
        nonlocal writes
        writes += 1
        return real_transaction(keys, after_dispatch=after_dispatch)

    storage.transaction = counted  # type: ignore[method-assign]
    await ma.events.reconcile(SCOPE, s.ref)
    assert writes == 0, "a poll that changes nothing writes nothing"
    t.saved["i1"] = native()
    await ma.events.reconcile(SCOPE, s.ref)
    assert writes == 1, "the finished read is written"
    t.responses.append(native("i2", status="in_progress", steps=[]))
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="second")
    reads = len(t.read_requests)
    await ma.events.reconcile(SCOPE, s.ref)
    assert t.read_requests[reads:] == ["i2"], "an older finished turn is never read again"


async def test_the_stream_reconciles_only_on_an_ending_status(setup: Setup) -> None:
    ma, t, _, _, s, _ = setup
    t.responses.append(native(status="in_progress", steps=[]))
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    t.saved["i1"] = native()
    t.streams["i1"] = [
        {"event_type": "interaction.status_update", "status": "in_progress"},
        {"event_type": "interaction.status_update", "status": "completed"},
    ]
    reads = len(t.read_requests)
    streamed = [e async for e in ma.events.stream(SCOPE, s.ref)]
    assert len(t.read_requests) == reads + 1, "a progress update reads nothing"
    assert any(e.type == "session.turn_ended" for e in streamed), [e.type for e in streamed]


#: Later than any stamp the turn's own send records, so the fresher read is applied.
_STAMP = (datetime.now(UTC) + timedelta(hours=1)).replace(microsecond=0).isoformat()


def _read_at_stamp(status: str, output_tokens: int) -> Object:
    """A provider read whose `updated` is the same second as the one recorded."""
    return native(
        status=status,
        created=_STAMP,
        updated=_STAMP,
        usage={
            "total_input_tokens": 10,
            "total_output_tokens": output_tokens,
            "total_thought_tokens": 0,
        },
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stale",
    [
        pytest.param(_read_at_stamp("in_progress", 120), id="un-finalises"),
        pytest.param(_read_at_stamp("completed", 100), id="lowers-usage"),
        pytest.param(_read_at_stamp("in_progress", 200), id="re-opens-the-turn"),
    ],
)
async def test_a_stale_read_with_an_equal_stamp_never_undoes_a_fresher_one(
    setup: Setup, stale: Object
) -> None:
    """#1557 review 1: provider reads run outside the records lock, so an older read can
    commit after a fresher one with the same seconds-precision stamp. It must never
    un-finalise usage, lower a count, or re-open the finished turn."""
    ma, t, _, _, s, _ = setup
    t.responses.append(native(status="in_progress", steps=[], usage=None))
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    t.saved["i1"] = _read_at_stamp("completed", 120)
    await ma.usage.reconcile(SCOPE, s.ref)
    fresher = await ma.usage.list(SCOPE, s.ref, page=PageRequest())
    assert fresher.data[-1].final and fresher.data[-1].output_tokens == 120
    assert (await ma.sessions.retrieve(SCOPE, s.ref)).state == "idle"

    t.saved["i1"] = stale
    await ma.usage.reconcile(SCOPE, s.ref)
    assert await ma.usage.list(SCOPE, s.ref, page=PageRequest()) == fresher
    current = await ma.sessions.retrieve(SCOPE, s.ref)
    assert current.state == "idle" and current.active_root_turn is None


@pytest.mark.asyncio
@pytest.mark.parametrize("saved_before_fix", [False, True])
async def test_a_whole_second_read_after_a_sub_second_create_finishes_the_turn(
    setup: Setup, saved_before_fix: bool
) -> None:
    """Staging QTAC78/R4WRRK: the create reply said 23:07:10.142775, every read after it
    23:07:10. The reads were discarded as older, so the turn never ended and the next
    message was refused as a steer."""
    ma, t, storage, _, s, _ = setup
    second = datetime.now(UTC).replace(microsecond=0)
    t.responses.append(
        native(
            status="in_progress",
            steps=[],
            usage=None,
            created=(second + timedelta(microseconds=142775)).isoformat(),
            updated=(second + timedelta(microseconds=142775)).isoformat(),
        )
    )
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    if saved_before_fix:
        # A record saved before this fix still holds the sub-second watermark.
        async with storage.transaction() as records:
            records.sessions[s.ref.id].native_updated["i1"] = second + timedelta(
                microseconds=142775
            )
    assert (await ma.sessions.retrieve(SCOPE, s.ref)).state == "running"

    t.saved["i1"] = native(created=second.isoformat(), updated=second.isoformat())
    current = await ma.sessions.retrieve(SCOPE, s.ref)
    assert current.state == "idle" and current.active_root_turn is None
    journal = await ma.events.list(SCOPE, s.ref, page=PageRequest())
    assert any(e.type == "session.turn_ended" for e in journal.data)


@pytest.mark.asyncio
async def test_a_read_from_a_workspace_replaced_meanwhile_is_refused(setup: Setup) -> None:
    """#1557 review 4: the read is checked against the snapshot's workspace before the
    lock, and again against the current record when it is applied."""
    ma, t, storage, _, s, _ = setup
    t.responses.append(native())
    await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    real_get = t.get

    async def get_while_the_workspace_changes(interaction: str) -> Object:
        # A newer read, so it is applied (an unchanged one writes nothing).
        later = (datetime.now(UTC) + timedelta(seconds=5)).isoformat()
        raw = {**await real_get(interaction), "updated": later}
        async with storage.transaction() as records:
            records.sessions[s.ref.id].environment_id = "e2"
        return raw

    t.get = get_while_the_workspace_changes  # type: ignore[method-assign]
    with pytest.raises(ContinuityLost):
        await asyncio.wait_for(ma.usage.reconcile(SCOPE, s.ref), 5)


@pytest.mark.asyncio
async def test_a_stop_observation_holds_no_lock_while_it_reads_the_provider(
    setup: Setup,
) -> None:
    """#1557 review 2: wait_stopped polls the provider; each read used to hold the
    account's records row for its whole duration."""
    ma, t, storage, _, s, _ = setup
    t.responses.append(native(status="in_progress", steps=[]))
    sent = await ma.events.send(SCOPE, s.ref, (MESSAGE,), key="first")
    assert sent.turn_id is not None
    receipt = await ma.events.cancel(SCOPE, s.ref, turn_id=sent.turn_id, key="cancel")
    t.saved["i1"]["status"] = "cancelled"
    real_get = t.get
    wrote: list[bool] = []

    async def get_while_another_writer_commits(interaction: str) -> Object:
        async with storage.transaction():
            wrote.append(True)
        return await real_get(interaction)

    t.get = get_while_another_writer_commits  # type: ignore[method-assign]
    deadline = datetime.now(UTC) + timedelta(seconds=1)
    stop = await asyncio.wait_for(ma.events.wait_stopped(SCOPE, receipt, deadline=deadline), 5)
    assert wrote and stop.stopped and stop.outcome == "interrupted"
    t.get = real_get  # type: ignore[method-assign]  # retrieve still reads under the lock
    assert (await ma.sessions.retrieve(SCOPE, s.ref)).state == "idle"


def test_thinking_level_when_compiled_then_only_a_model_interaction_carries_it() -> None:
    """The API rejects agent_config.thinking_level, so an agent interaction refuses it."""
    spec = AgentSpec(name="a", model=ModelRef(provider="gemini", id="gemini-3.8-flash"))
    assert "thinking_level" not in str(compile_agent(spec)), "no effort, no thinking level"
    with pytest.raises(UnsupportedCapability, match="agent_thinking_level"):
        compile_agent(spec, thinking_level="low")
    model = compile_agent(spec, max_output_tokens=64, thinking_level="high")
    assert model["generation_config"] == {"max_output_tokens": 64, "thinking_level": "high"}, (
        "a model interaction sends effort in generation_config"
    )
