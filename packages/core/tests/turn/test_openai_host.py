"""Offline explicit-channel OpenAI preparation and actual fenced host turns."""

from __future__ import annotations

import asyncio
import contextlib
import json
import sys
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import cast
from uuid import NAMESPACE_URL, UUID, uuid5

import httpx
import pytest
from daimon.core import channel_backend, usage_recording
from daimon.core.turn import openai_host
from daimon.core.turn.continuity_decision import ContinuityDecision
from daimon.core.turn.errors import SessionBusyError
from daimon.core.turn.openai_host import OpenAIHostRuntime, prepare_openai, runtime_for
from daimon.core.turn.openai_late_usage import LateUsage
from daimon.core.turn.openai_state import OpenAIRecoveryJournal, OpenAIUsageRevisions
from daimon.core.turn.persistence import TurnPersistence, UncertainSend
from daimon.core.turn.prepare import ProviderPreparationRequest
from daimon.core.turn.replace_binding import hold_slot
from daimon.core.turn.termination import TerminationReason, termination_reason
from daimon.core.turn_hold import TurnHold
from daimon.core.usage_billing import ObservationRecorder
from daimon.testing.turn_fakes import RecordingLifecycle
from mux.contracts.ids import PageRequest, ResourceRef, Revision, ThreadRef
from mux.contracts.resources import ProviderBinding, SessionSpec
from mux.contracts.usage import UsageObservation
from mux.drivers.openai import OpenAIDriver
from mux.drivers.openai.artifacts import artifact_identity
from mux.drivers.openai.session_controls import SessionControls
from mux.drivers.openai.transport import SDKTransport
from mux.errors import (
    ContinuityLost,
    MuxError,
    OperationConflict,
    ScopeViolation,
    UnsupportedCapability,
)
from mux.state.lease import Lease, Slot, StaleFence
from mux.state.memory import MemoryStateStore
from mux.state.operations import request_digest
from openai import AsyncOpenAI
from structlog.testing import capture_logs

from ._observed_store import ObservedStore
from ._room_grant import with_room_grant
from .test_provider_dispatch import (
    ACCOUNT,
    PROFILE,
    REVISION,
    SCOPE,
    TENANT,
    admission,
    deps_for_pinned_mux,
)

SESSION_ID = "native-openai-session"


class Stream(httpx.AsyncByteStream):
    def __init__(self, wire: Wire) -> None:
        self.wire = wire
        self.closed = False

    async def __aiter__(self) -> AsyncIterator[bytes]:
        await self.wire.sent.wait()
        root = self.wire.turns[-1]
        for event in (
            {
                "type": "agent.session.turn.in_progress",
                "event_id": root["id"] + ":running",
                "turn": {**root, "status": "in_progress"},
            },
            {
                "type": "agent.session.turn.item.done",
                "event_id": root["id"] + ":answer",
                "turn_id": root["id"],
                "item": self.wire.items[-1],
            },
            {
                "type": "agent.session.turn.completed",
                "event_id": root["id"] + ":done",
                "turn": {**root, "status": "completed"},
            },
        ):
            event["session_id"] = self.wire.session_id
            yield ("data: " + json.dumps(event) + "\n\n").encode()
        await asyncio.Event().wait()

    async def aclose(self) -> None:
        self.closed = True


def openai_native_spend_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests of the native-cap path: an OpenAI project that honours `spend_control`.

    Ours answers it with HTTP 400 (Ref Y7D94P), so the profiles declare it
    unsupported and production never compiles it; these tests keep the
    compile/echo machinery honest for a project that does.
    """
    from mux import profiles
    from mux.profiles.openai import CONVERSATION_ONLY, PERSISTENT_WORKSPACE

    for profile in (PERSISTENT_WORKSPACE, CONVERSATION_ONLY):
        native = {**profile.support, "session_spend_control": "native"}
        monkeypatch.setitem(
            profiles.PROFILES, profile.profile_id, profile.model_copy(update={"support": native})
        )


class Wire:
    def __init__(self, *, session_id: str | None = None) -> None:
        self.session_id = SESSION_ID if session_id is None else session_id
        self.requests: list[httpx.Request] = []
        self.turns: list[dict] = []
        self.items: list[dict] = []
        self.sent = asyncio.Event()
        self.sources: list[Stream] = []
        self.fail_create = False
        # An HTTP status the next session create is answered with, if any.
        self.reject_create: int | None = None
        self.bad_model = False
        self.cancelled = False
        self.deleted = False
        self.saved_delegation = False
        self.session_delegation = False
        self.expected_spend_limit = 4
        # Uploaded files (`/files`) by id, holding the size each upload reports.
        self.files: dict[str, int] = {}
        self.uploaded = 0
        self.upload_size = 0
        # What the agent saved in the session's workspace, by artifact id.
        self.artifacts: dict[str, bytes] = {}

    def session(self):
        return {
            **(
                {"spend_control": {"limit": self.expected_spend_limit}}
                if self.expected_spend_limit is not None
                else {}
            ),
            "id": self.session_id,
            "agent": {
                "id": "native-agent",
                "model": "different" if self.bad_model else "gpt-6-luna",
                "multi_agent": {"enabled": self.session_delegation},
            },
            "environment": {"type": "openai_hosted", "id": "native-environment"},
            "metadata": {"mux_tenant": str(TENANT)},
            "status": "idle",
            "created_at": 0,
        }

    def file(self, req: httpx.Request, path: str) -> httpx.Response:
        if req.method == "POST":
            # Observed: each upload makes a file of its own, also under a key used before
            # (probes/manual/openai_upload_key.py).
            self.uploaded += 1
            file_id = f"file-{self.uploaded}"
            self.files[file_id] = self.upload_size
        else:
            file_id = path.removeprefix("/files/")
            if file_id not in self.files:
                return httpx.Response(404, json={"error": {"message": "no file"}})
            if req.method == "DELETE":
                del self.files[file_id]
                return httpx.Response(200, json={"id": file_id, "deleted": True})
        raw = {"id": file_id, "filename": ".env", "bytes": self.files[file_id], "created_at": 0}
        return httpx.Response(200, json=raw)

    def artifact(self, path: str) -> httpx.Response:
        if path.endswith("/content"):
            body = self.artifacts[path.removeprefix("/").removesuffix("/content")]
            return httpx.Response(200, content=body)
        rows = [
            {
                "id": id_,
                "session_id": self.session_id,
                "turn_id": "turn-1",
                "path": f"/workspace/{id_}.png",
                "size_bytes": len(body),
                "created_at": 0,
            }
            for id_, body in self.artifacts.items()
        ]
        if path:
            return httpx.Response(200, json=next(r for r in rows if "/" + r["id"] == path))
        return httpx.Response(200, json={"data": rows, "has_more": False, "last_id": None})

    def handle(self, req: httpx.Request) -> httpx.Response:
        self.requests.append(req)
        assert req.headers["OpenAI-Beta"] == "agents=v1"
        path = req.url.path.removeprefix("/v1")
        if path.startswith("/files"):
            return self.file(req, path)
        if path == "/agents/sessions/" + self.session_id:
            if req.method == "DELETE":
                self.deleted = True
                return httpx.Response(200, json={"id": self.session_id, "deleted": True})
            if self.deleted:
                return httpx.Response(
                    404, json={"error": {"message": "session deleted", "type": "not_found"}}
                )
        if path == "/agents/native-agent":
            return httpx.Response(
                200,
                json={
                    "id": "native-agent",
                    "metadata": {"mux_tenant": str(TENANT)},
                    "multi_agent": {"enabled": self.saved_delegation},
                },
            )
        if path == "/agents/sessions" and req.method == "POST":
            assert req.headers["Idempotency-Key"].startswith("openai:prepare:")
            body = json.loads(req.content)
            assert body["agent"] == {"model": "gpt-6-luna", "multi_agent": {"enabled": False}}
            assert body["environment"]["container_size"] == "small"
            if self.expected_spend_limit is None:
                assert "spend_control" not in body
            else:
                assert body["spend_control"] == {"limit": self.expected_spend_limit}
            if self.fail_create:
                raise httpx.ReadError("offline lost acknowledgment")
            if self.reject_create is not None:
                # The staging answer to a session create carrying `spend_control`.
                return httpx.Response(
                    self.reject_create,
                    json={
                        "error": {
                            "message": "Unknown parameter: 'spend_control'.",
                            "type": "invalid_request_error",
                            "param": "spend_control",
                            "code": "unknown_parameter",
                        }
                    },
                )
            self.deleted = False
            return httpx.Response(200, json=self.session())
        assert path.startswith("/agents/sessions/" + self.session_id)
        if "/artifacts" in path:
            return self.artifact(path.partition("/artifacts")[2])
        if path.endswith("/events"):
            if req.method == "GET":
                assert req.url.params["stream"] == "true"
                assert req.headers["Accept"] == "text/event-stream"
                self.sent = asyncio.Event()
                stream = Stream(self)
                self.sources.append(stream)
                return httpx.Response(
                    200, stream=stream, headers={"Content-Type": "text/event-stream"}
                )
            assert (
                "send" in req.headers["Idempotency-Key"]
                or "cancel" in req.headers["Idempotency-Key"]
            )
            body = json.loads(req.content)
            if body["events"][0]["type"] == "agent.session.input.cancel":
                self.cancelled = True
            else:
                root = f"turn-{len(self.turns) + 1}"
                text = body["events"][0]["input"][0]["content"][0]["text"]
                self.turns.append(
                    {
                        "id": root,
                        "session_id": self.session_id,
                        "agent_id": "native-agent",
                        "subagent_id": None,
                        "status": "completed",
                        "created_at": 0,
                        "usage": {
                            "input_tokens": 100,
                            "output_tokens": 20,
                            "input_tokens_details": {"cached_tokens": 10},
                            "output_tokens_details": {"reasoning_tokens": 5},
                        },
                    }
                )
                self.items.extend(
                    [
                        {
                            "id": root + ":input",
                            "turn_id": root,
                            "type": "message",
                            "role": "user",
                            "status": "completed",
                            "content": [{"type": "input_text", "text": text}],
                        },
                        {
                            "id": root + ":answer",
                            "turn_id": root,
                            "type": "message",
                            "role": "assistant",
                            "status": "completed",
                            "content": [{"type": "output_text", "text": "answer " + root}],
                        },
                    ]
                )
            self.sent.set()
            return httpx.Response(202, json={})
        if path.endswith("/turns") or path.endswith("/items"):
            values = self.turns if path.endswith("/turns") else self.items
            return httpx.Response(
                200,
                json={
                    "data": values,
                    "has_more": False,
                    "last_id": values[-1]["id"] if values else None,
                },
            )
        if "/turns/" in path:
            return httpx.Response(
                200,
                json={**self.turns[-1], "status": "cancelled" if self.cancelled else "completed"},
            )
        return httpx.Response(200, json=self.session())


_RECORD_PROVIDER_USAGE = usage_recording.record_provider_usage


@pytest.fixture(params=["memory", "postgres"])
async def composed(request, db_session_factory, db_clean, monkeypatch):
    wire = Wire()
    from daimon.core.stores.mux_state import PostgresStateStore
    from daimon.testing.factories import make_tenant

    async with db_session_factory() as db, db.begin():
        await make_tenant(db, id=TENANT)
    store = (
        MemoryStateStore() if request.param == "memory" else PostgresStateStore(db_session_factory)
    )
    observations = []

    async def record(**kwargs):
        observations.append(kwargs)
        return False  # durable pending, never a known free turn

    monkeypatch.setattr(openai_host, "record_provider_usage", record)
    # The late re-read (`reread_turn`) records through the same recorder.
    monkeypatch.setattr(usage_recording, "record_provider_usage", record)

    async def plan(request):
        return SessionSpec(
            agent=ResourceRef(
                id="native-agent",
                kind="agent",
                provider="openai",
                account_scope_id="project",
                tenant_id=SCOPE.tenant_id,
                account_id=SCOPE.account_id,
            ),
            agent_revision=Revision(local=0),
            config_revision=REVISION.local,
        )

    async with AsyncOpenAI(
        api_key="offline",
        max_retries=0,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(wire.handle)),
    ) as sdk:
        runtime = OpenAIHostRuntime(
            lambda revision, scope: SDKTransport(sdk),
            OpenAIRecoveryJournal(),
            OpenAIUsageRevisions(),
            account_scope_id="project",
            session_plan=plan,
            authorization=lambda scope, kind, id_: scope == SCOPE,
            controls=SessionControls(
                model="gpt-6-luna",
                multi_agent_enabled=False,
                container_size="small",
                spend_limit_usd_cents=4,
            ),
        )
        deps = replace(
            deps_for_pinned_mux(None, db_session_factory),
            channel_backends=True,
            state_store=store,
            turn_runtimes={PROFILE: runtime},
        )
        request = ProviderPreparationRequest(
            deps,
            admission(),
            SCOPE,
            TENANT,
            "slack",
            "caller",
            "thread",
            ACCOUNT,
            True,
            cast(object, None),
            None,
            datetime.now(UTC) + timedelta(seconds=20),
            lambda: datetime.now(UTC),
        )
        yield request, wire, store, observations, runtime


async def run_host_turn(request, prepared, message):
    from daimon.core.turn.outcomes import drain_outcomes
    from daimon.core.turn.run import run_prepared_turn

    async def reseed():
        return message

    outcome = await run_prepared_turn(
        request.deps,
        prepared,
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        external_user_id="caller",
        user_message=message,
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=reseed,
        recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        render_interval_s=0.01,
        operation_key="host-dm",
    )
    await drain_outcomes()
    assert outcome.state.error is None


def test_explicit_luna_registration_and_unchanged_default():
    assert channel_backend.check_backend(REVISION).profile_id == PROFILE
    from mux.contracts.config import BackendConfig, resolve_default

    assert resolve_default(BackendConfig()).profile == "anthropic.managed_agents"
    with pytest.raises(channel_backend.BackendUnsupported):
        channel_backend.check_backend(REVISION.model_copy(update={"model": "gpt-6-uncatalogued"}))


async def test_host_authorizes_only_the_bound_sessions_output_files() -> None:
    content = b"report contents"
    session_path = f"/v1/agents/sessions/{SESSION_ID}"
    artifact_path = f"{session_path}/artifacts/report"
    requests: list[tuple[str, str]] = []

    def handle(request: httpx.Request) -> httpx.Response:
        route = request.method, request.url.path
        requests.append(route)
        if route == ("GET", session_path):
            return httpx.Response(
                200, json={"id": SESSION_ID, "metadata": {"mux_tenant": str(TENANT)}}
            )
        if route == ("GET", artifact_path):
            return httpx.Response(
                200,
                json={
                    "id": "report",
                    "session_id": SESSION_ID,
                    "turn_id": "turn",
                    "path": "/mnt/data/report.txt",
                    "size_bytes": len(content),
                    "created_at": 0,
                },
            )
        if route == ("GET", f"{artifact_path}/content"):
            return httpx.Response(200, content=content)
        if route == ("DELETE", artifact_path):
            return httpx.Response(200, json={"id": "report", "deleted": True})
        return httpx.Response(404)

    async def unused_plan(_: ProviderPreparationRequest) -> SessionSpec:
        pytest.fail("artifact access does not prepare a session")

    binding = ProviderBinding(
        id="binding",
        thread=ThreadRef(channel=REVISION.channel, thread_id="thread"),
        provider="openai",
        profile=PROFILE,
        native_refs={"session": SESSION_ID},
        generation=1,
        config_revision=REVISION.local,
        legacy_account_id=SCOPE.account_id,
    )
    own = ResourceRef(
        provider="openai",
        kind="artifact",
        id=artifact_identity(SESSION_ID, "report"),
        account_scope_id="project",
        tenant_id=SCOPE.tenant_id,
        account_id=SCOPE.account_id,
    )
    async with AsyncOpenAI(
        api_key="offline",
        max_retries=0,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(handle)),
    ) as sdk:
        runtime = OpenAIHostRuntime(
            lambda revision, scope: SDKTransport(sdk),
            OpenAIRecoveryJournal(),
            OpenAIUsageRevisions(),
            account_scope_id="project",
            session_plan=unused_plan,
            authorization=lambda scope, kind, id_: scope == SCOPE and kind == "session",
            controls=SessionControls(model="gpt-6-luna"),
        )
        bound = openai_host.driver(runtime, REVISION, SCOPE, binding).artifacts
        unbound = openai_host.driver(runtime, REVISION, SCOPE).artifacts

        assert (await bound.retrieve(SCOPE, own)).ref == own
        assert b"".join([chunk async for chunk in bound.download(SCOPE, own)]) == content
        assert (await bound.delete(SCOPE, own, key="delete-report")).deleted == (own,)
        assert requests[-1] == ("DELETE", artifact_path)
        requests.clear()

        foreign = own.model_copy(update={"id": artifact_identity("other-session", "report")})
        uploaded = own.model_copy(update={"id": "file:input-1"})
        foreign_scope = SCOPE.model_copy(update={"principal_id": "other-principal"})
        malformed = own.model_copy(update={"id": "session:malformed"})
        for port, scope, ref in (
            (bound, SCOPE, foreign),
            (bound, SCOPE, uploaded),
            (bound, foreign_scope, own),
            (unbound, SCOPE, own),
            (bound, SCOPE, malformed),
        ):
            with pytest.raises(ScopeViolation):
                await port.retrieve(scope, ref)
            with pytest.raises(ScopeViolation):
                _ = [chunk async for chunk in port.download(scope, ref)]
            with pytest.raises(ScopeViolation):
                await port.delete(scope, ref, key="refused")
            assert requests == []


async def test_native_preparation_binding_and_reuse(composed):
    request, wire, store, _, _ = composed
    first = await prepare_openai(request)
    second = await prepare_openai(request)
    assert first.session_ref == second.session_ref
    assert first.mapping_id is None and not first.reused and second.reused
    binding = await store.get_binding(
        Slot(
            thread=ThreadRef(channel=REVISION.channel, thread_id="thread"),
            account_id=SCOPE.account_id,
        )
    )
    assert binding.native_refs["session"] == SESSION_ID
    assert binding.native_refs["agent"] == "native-agent"
    assert binding.native_refs["model"] == "gpt-6-luna"
    assert len([r for r in wire.requests if r.method == "POST"]) == 1


@pytest.mark.parametrize("final_space", ["south", ""])
@pytest.mark.parametrize("reuse_existing", [True, False])
async def test_openai_adopts_room_space_without_losing_its_session(
    composed, final_space, reuse_existing, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_KEY", "offline")
    request, _, store, _, _ = composed
    request = replace(
        request,
        admission=with_room_grant(
            request.admission,
            tenant_id=TENANT,
            channel_id=REVISION.channel.channel_id,
            thread_id="thread",
        ),
        continuity_decision=None,
    )
    assert request.continuity.room_answer
    before = await prepare_openai(request)
    after = await prepare_openai(replace(request, space_binding="north"))
    assert after.reused and after.session_ref == before.session_ref
    slot = Slot(
        thread=ThreadRef(channel=REVISION.channel, thread_id="thread"),
        account_id=SCOPE.account_id,
    )
    binding = await store.get_binding(slot)
    assert binding is not None and binding.native_refs["space_binding"] == "north"
    stale = await prepare_openai(request)
    assert stale.session_ref == before.session_ref
    stale_binding = await store.get_binding(slot)
    assert stale_binding is not None and stale_binding.generation == binding.generation
    moved = await prepare_openai(
        replace(request, space_binding=final_space, reuse_existing=reuse_existing)
    )
    south = await store.get_binding(slot)
    assert not moved.reused and south is not None
    assert south.generation == binding.generation + 1
    assert south.native_refs["space_binding"] == final_space
    assert moved.continuity.user_prefix == ""
    assert moved.continuity.transfer_kind is None
    assert moved.continuity.clean_start
    if reuse_existing:
        assert moved.continuity.applied == ("space_binding",)


async def test_openai_place_continuation_prepares_without_a_write_or_lease(composed):
    from daimon.testing.hang_limit import hang_limit

    request, wire, store, _, _ = composed
    await prepare_openai(request)
    slot = Slot(
        thread=ThreadRef(channel=REVISION.channel, thread_id="thread"),
        account_id=SCOPE.account_id,
    )
    stamped = await store.get_binding(slot)
    assert stamped is not None
    unstamped = stamped.model_copy(
        update={
            "native_refs": {k: v for k, v in stamped.native_refs.items() if k != "answers"},
            "generation": stamped.generation + 1,
        }
    )
    await store.put_binding(unstamped, expected_generation=stamped.generation)
    held = await store.acquire_lease(
        slot, holder="first", turn_id="first-root", now=datetime.now(UTC), ttl=timedelta(minutes=5)
    )
    observed = ObservedStore(store)
    second_request = replace(
        request,
        deps=replace(request.deps, state_store=observed),  # pyright: ignore[reportArgumentType]
        continuity_decision=ContinuityDecision("place", True),
    )
    second = await prepare_openai(second_request)
    assert second.reused and observed.binding_writes == observed.lease_attempts == 0
    assert await store.get_binding(slot) == unstamped
    sends_before = len(
        [r for r in wire.requests if r.method == "POST" and r.url.path.endswith("/events")]
    )
    task = asyncio.create_task(run_host_turn(second_request, second, "queued question"))
    async with hang_limit("the prepared room turn to queue behind its predecessor"):
        await observed.blocked.wait()
        await store.release_lease(held)
        await task
    sends_after = len(
        [r for r in wire.requests if r.method == "POST" and r.url.path.endswith("/events")]
    )
    assert sends_after == sends_before + 1
    assert await store.get_binding(slot) == unstamped


@pytest.mark.parametrize("recorded", ["another-agent", None], ids=["changed", "pre-change"])
async def test_openai_checks_recorded_answer_before_native_session_reuse(composed, recorded):
    request, _, store, _, _ = composed
    request = replace(request, continuity_decision=ContinuityDecision("space", True))
    await prepare_openai(request)
    slot = Slot(
        thread=ThreadRef(channel=REVISION.channel, thread_id="thread"), account_id=SCOPE.account_id
    )
    old = await store.get_binding(slot)
    assert old is not None
    refs = {**old.native_refs}
    if recorded is None:
        refs.pop("answers")
    else:
        refs["answers"] = recorded
    await store.put_binding(
        old.model_copy(update={"native_refs": refs, "generation": old.generation + 1}),
        expected_generation=old.generation,
    )
    next_turn = await prepare_openai(request)
    assert not next_turn.reused
    from daimon.core.stores.agent_notices import take_agent_notices
    from daimon.core.turn.agent_notices import RESPONDER_CHANGED_NOTICE

    async with request.deps.sessionmaker.begin() as session:
        notices = await take_agent_notices(
            session,
            tenant_id=request.tenant_id,
            platform=request.platform,
            thread_id=request.thread_id,
            agent_id=request.admission.agent.id,
            since=datetime.now(UTC) - timedelta(days=1),
        )
    assert notices == ([RESPONDER_CHANGED_NOTICE] if recorded is not None else [])
    assert next_turn.continuity.clean_start
    assert not next_turn.continuity.user_prefix and not next_turn.continuity.files


@pytest.mark.parametrize("moved", [False, True])
async def test_the_next_slack_dm_message_keeps_the_files_unless_the_space_changed(composed, moved):
    """A Slack DM asks for a new session on every message."""
    request, wire, _, _, _ = composed
    dm = replace(request, reuse_existing=False, space_binding="north")
    first = await prepare_openai(dm)
    await run_host_turn(dm, first, "draw a chart")
    wire.artifacts["chart"] = b"plot"
    wire.upload_size = 4
    second = await prepare_openai(replace(dm, space_binding="south") if moved else dm)
    assert not second.reused and second.continuity.clean_start is moved
    creates = [r for r in wire.requests if r.url.path.endswith("/agents/sessions")]
    files = [f for f in json.loads(creates[-1].content)["environment"].get("files", ())]
    if moved:
        assert not wire.files and not files, "the file stays with the old Space"
        assert second.continuity.user_prefix == ""
    else:
        assert len(wire.files) == len(files) == 1, f"the new session has the file: {files}"
        assert "chart.png" in second.continuity.user_prefix
        assert "draw a chart" in second.continuity.user_prefix


async def test_openai_successor_inherits_space_when_room_facts_are_unknown(composed):
    from datetime import UTC, datetime

    from mux.state.store import released_successor

    request, _, store, _, _ = composed
    await prepare_openai(replace(request, space_binding="north"))
    slot = Slot(
        thread=ThreadRef(channel=REVISION.channel, thread_id="thread"),
        account_id=SCOPE.account_id,
    )
    old = await store.get_binding(slot)
    assert old is not None
    await store.put_binding(
        released_successor(old, released_at=datetime.now(UTC)),
        expected_generation=old.generation,
    )
    successor = await prepare_openai(request)
    binding = await store.get_binding(slot)
    assert binding is not None and binding.native_refs["space_binding"] == "north"
    assert successor.space_binding == "north"


@pytest.mark.parametrize("plan", ["same", "changed"])
async def test_creation_unknown_is_never_resent(composed, plan):
    request, wire, _, _, runtime = composed
    wire.fail_create = True
    from mux.errors import ProviderError

    with pytest.raises(ProviderError):
        await prepare_openai(request)
    wire.fail_create = False
    if plan == "changed":
        request = _without_cap(request, runtime)
    with pytest.raises(UncertainSend if plan == "same" else OperationConflict):
        await prepare_openai(request)
    assert len([r for r in wire.requests if r.method == "POST"]) == 1


async def test_a_rejected_creation_lets_the_next_turn_create(composed):
    """A definite 400 created no session, so it never wedges the thread (Ref 4F7RXA)."""
    request, wire, _, _, _ = composed
    wire.reject_create = 400
    from mux.errors import ProviderError

    with pytest.raises(ProviderError) as rejected:
        await prepare_openai(request)
    assert rejected.value.native_code == "400"
    wire.reject_create = None
    prepared = await prepare_openai(request)
    assert prepared.session_ref is not None and prepared.session_ref.id == SESSION_ID
    assert len([r for r in wire.requests if r.method == "POST"]) == 2


async def test_a_rejected_creation_then_a_changed_config_creates(composed):
    """The fix for a rejection changes the plan (here: no native cap); it still creates."""
    request, wire, _, _, runtime = composed
    wire.reject_create = 400
    from mux.errors import ProviderError

    with pytest.raises(ProviderError):
        await prepare_openai(request)
    wire.reject_create, wire.expected_spend_limit = None, None
    changed = replace(
        runtime, controls=runtime.controls.model_copy(update={"spend_limit_usd_cents": None})
    )
    request = replace(request, deps=replace(request.deps, turn_runtimes={PROFILE: changed}))
    prepared = await prepare_openai(request)
    assert prepared.session_ref is not None and prepared.session_ref.id == SESSION_ID
    posts = [r for r in wire.requests if r.method == "POST"]
    assert len(posts) == 2 and "spend_control" not in json.loads(posts[1].content)


def _without_cap(request, runtime):
    """The same message on another plan: no native spend cap."""
    controls = runtime.controls.model_copy(update={"spend_limit_usd_cents": None})
    changed = replace(runtime, controls=controls)
    return replace(request, deps=replace(request.deps, turn_runtimes={PROFILE: changed}))


async def test_a_keys_file_deleted_with_its_stopped_create_is_uploaded_again(composed, monkeypatch):
    """A stopped attempt deletes its file. The create goes on, with a new one mounted."""
    from daimon.core.turn.provider_env import PATH, EnvFile

    request, wire, store, _, _ = composed
    env = EnvFile(body=b"API_KEY=one\n", sha256="h1")
    wire.upload_size = len(env.body)

    async def keys(_request):
        return env

    async def cancelled(*_args, **_kwargs):
        raise asyncio.CancelledError

    monkeypatch.setattr(openai_host, "turn_env_file", keys)
    with monkeypatch.context() as patched:
        patched.setattr(store, "claim_send", cancelled)
        with pytest.raises(asyncio.CancelledError):
            await prepare_openai(request)
    assert (wire.uploaded, wire.files) == (1, {})
    await prepare_openai(request)
    assert list(wire.files) == ["file-2"]
    (create,) = [r for r in wire.requests if r.url.path.endswith("/agents/sessions")]
    mount = {"type": "file_id", "file_id": "file-2", "path": PATH}
    assert mount in json.loads(create.content)["environment"]["files"]
    create_key = create.headers["Idempotency-Key"]
    assert ":rejected-" not in create_key, "the same create goes on under its key"


@pytest.mark.parametrize("stops", ["lease held", "slot bound", "cancelled", "cancelled recording"])
async def test_a_creation_stopped_before_its_claim_then_a_changed_config_creates(
    composed, monkeypatch, stops
):
    """Nothing was sent, so the next message may plan differently: no record refuses it."""
    request, wire, store, _, runtime = composed
    slot = Slot(
        thread=ThreadRef(channel=REVISION.channel, thread_id="thread"),
        account_id=SCOPE.account_id,
    )
    acquire, read, begin = store.acquire_lease, store.get_binding, store.begin_operation
    held = (
        await acquire(
            slot, holder="other", turn_id="other", now=request.now(), ttl=timedelta(minutes=5)
        )
        if stops == "lease held"
        else None
    )
    leased = False

    async def leases(*args, **kwargs):
        nonlocal leased
        lease = await acquire(*args, **kwargs)
        leased = True
        return lease

    async def rereads(*args, **kwargs):
        if leased and stops == "slot bound":
            return SimpleNamespace(id="another", generation=1)
        if leased and stops == "cancelled":
            raise asyncio.CancelledError
        return await read(*args, **kwargs)

    async def records(*args, **kwargs):
        await begin(*args, **kwargs)
        raise asyncio.CancelledError

    with monkeypatch.context() as patched:
        patched.setattr(store, "acquire_lease", leases)
        patched.setattr(store, "get_binding", rereads)
        if stops == "cancelled recording":
            patched.setattr(store, "begin_operation", records)
        with pytest.raises((SessionBusyError, MuxError, asyncio.CancelledError)) as stopped:
            await prepare_openai(request)
    assert not [r for r in wire.requests if r.method == "POST"]
    if held is not None:
        with pytest.raises(SessionBusyError) as replacing:
            async with hold_slot(store, slot, request.now()):
                pass
        assert isinstance(stopped.value, SessionBusyError), "the error a busy change gives"
        assert stopped.value.pending_reasons == replacing.value.pending_reasons
        assert termination_reason(stopped.value) is TerminationReason.SESSION_BUSY
        await store.release_lease(held)
    wire.expected_spend_limit = None
    prepared = await prepare_openai(_without_cap(request, runtime))
    assert prepared.session_ref is not None and prepared.session_ref.id == SESSION_ID
    assert len([r for r in wire.requests if r.method == "POST"]) == 1


@pytest.mark.parametrize("plan", ["same", "changed"])
async def test_a_worker_that_lost_its_lease_cannot_claim_a_record_another_freed(
    composed, monkeypatch, plan
):
    """It recorded its creation and stalls past its lease. The next message takes the lease and
    creates; the first one wakes, and its claim is refused before anything is sent."""
    request, wire, store, _, runtime = composed
    slot = Slot(
        thread=ThreadRef(channel=REVISION.channel, thread_id="thread"),
        account_id=SCOPE.account_id,
    )
    later = request if plan == "same" else _without_cap(request, runtime)
    claim, acquire = store.claim_send, store.acquire_lease
    leases = []
    made = []

    async def acquires(*args, **kwargs):
        leases.append(await acquire(*args, **kwargs))
        return leases[-1]

    async def stalls(*args, **kwargs):
        if len(leases) == 1:
            # What the slot does when the lease runs out: the next holder gets a new fence.
            await store.release_lease(leases[0])
            if plan == "changed":
                wire.expected_spend_limit = None
            made.append(await prepare_openai(later))
        return await claim(*args, **kwargs)

    monkeypatch.setattr(store, "acquire_lease", acquires)
    monkeypatch.setattr(store, "claim_send", stalls)
    with pytest.raises(StaleFence):
        await prepare_openai(request)
    (second,) = made
    assert len([r for r in wire.requests if r.method == "POST"]) == 1, "one session, not two"
    bound = await store.get_binding(slot)
    assert bound is not None and second.session_ref is not None
    assert bound.native_refs["session"] == second.session_ref.id == SESSION_ID


async def test_a_processed_creation_is_returned_while_another_lease_is_held(composed, monkeypatch):
    """A worker that died after creating may have left its lease for five minutes."""
    request, wire, store, _, _ = composed

    async def dies(*_args, **_kwargs):
        raise asyncio.CancelledError

    with monkeypatch.context() as patched:
        patched.setattr(store, "put_binding", dies)
        with pytest.raises(asyncio.CancelledError):
            await prepare_openai(request)
    slot = Slot(
        thread=ThreadRef(channel=REVISION.channel, thread_id="thread"),
        account_id=SCOPE.account_id,
    )
    await store.acquire_lease(
        slot, holder="died", turn_id="died", now=request.now(), ttl=timedelta(minutes=5)
    )
    prepared = await prepare_openai(request)
    assert prepared.session_ref is not None and prepared.session_ref.id == SESSION_ID
    assert len([r for r in wire.requests if r.method == "POST"]) == 1


@pytest.mark.parametrize("status", [409, 429])
async def test_an_uncertain_creation_answer_is_never_resent(composed, status):
    """A 409 or 429 may follow a create OpenAI accepted: it stays outcome_unknown."""
    request, wire, _, _, _ = composed
    wire.reject_create = status
    from mux.errors import ProviderError

    with pytest.raises(ProviderError):
        await prepare_openai(request)
    wire.reject_create = None
    with pytest.raises(UncertainSend):
        await prepare_openai(request)
    assert len([r for r in wire.requests if r.method == "POST"]) == 1


async def test_wrong_native_model_cannot_run(composed):
    request, wire, _, _, _ = composed
    wire.bad_model = True
    with pytest.raises(ContinuityLost):
        await prepare_openai(request)


async def test_model_refusal_before_transport_or_plan(composed):
    request, wire, _, _, runtime = composed
    with pytest.raises(UnsupportedCapability):
        runtime_for(runtime, REVISION.model_copy(update={"model": "gpt-6-uncatalogued"}))
    assert wire.requests == []


async def test_two_host_turns_persist_usage_and_root_isolation(composed):
    request, wire, store, observations, runtime = composed
    from daimon.core.turn.outcomes import drain_outcomes
    from daimon.core.turn.prepare import bind_session_impl
    from daimon.core.turn.run import run_prepared_turn

    # The thread's channel differs from the one whose budget its spend counts against.
    budgeted = replace(request.admission, budget_channel_id="C-budget")
    for index in (1, 2):
        prepared = await bind_session_impl(
            request.deps,
            budgeted,
            tenant_id=TENANT,
            platform="slack",
            external_user_id="caller",
            thread_id="thread",
            session_account_id=ACCOUNT,
            reuse_existing=True,
        )

        async def reseed():
            return "question"

        outcome = await run_prepared_turn(
            request.deps,
            prepared,
            tenant_id=TENANT,
            platform="slack",
            thread_id="thread",
            external_user_id="caller",
            user_message=f"question {index}",
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=reseed,
            recovery_lifecycle=lambda cancel: RecordingLifecycle(),
            render_interval_s=0.01,
            operation_key=f"host-{index}",
        )
        result = outcome.state
        await drain_outcomes()
        assert result.error is None
        assert result.usage_totals is not None
        assert f"answer turn-{index}" in str(result.content)
        if index == 2:
            assert "answer turn-1" not in str(result.content)
    assert {x["observation"].turn_id for x in observations} == {"turn-1", "turn-2"}
    assert all(x["infrastructure_usd"] is None for x in observations)
    assert all(x["model_id"] == "gpt-6-luna" for x in observations)
    assert {x["channel_id"] for x in observations} == {"C-budget"}, "debits the budget channel"
    rows = await store.read_events(SESSION_ID)
    assert sum(e.type == "session.turn_ended" for e in rows) == 2
    assert sum(r.method == "POST" and r.url.path.endswith("/events") for r in wire.requests) == 2
    assert all(s.closed for s in wire.sources)


@pytest.mark.parametrize("composed", ["postgres"], indirect=True)
async def test_actual_postgres_pending_then_measured_settlement(composed, monkeypatch):
    from datetime import date
    from decimal import Decimal

    from daimon.core.pricing import ProviderPrice
    from daimon.core.stores.tenant_ledger import get_balance

    record_provider_usage = _RECORD_PROVIDER_USAGE  # the real recorder, unpatched
    monkeypatch.setattr(openai_host, "record_provider_usage", record_provider_usage)
    monkeypatch.setattr(usage_recording, "record_provider_usage", record_provider_usage)
    request, wire, store, _, runtime = composed
    first = await prepare_openai(request)
    binding = await store.get_binding(
        Slot(
            thread=ThreadRef(channel=REVISION.channel, thread_id="thread"),
            account_id=SCOPE.account_id,
        )
    )
    # Meter returned by the fake provider, not an Anthropic model span.
    wire.turns = [
        {
            "id": "root",
            "session_id": SESSION_ID,
            "agent_id": "native-agent",
            "subagent_id": None,
            "status": "completed",
            "created_at": 0,
            "usage": {
                "input_tokens": 100,
                "output_tokens": 20,
                "input_tokens_details": {"cached_tokens": 10},
            },
        }
    ]
    active = TurnPersistence(store, binding, SCOPE, operation_key="postrun")

    async def read_usage():
        page = await first.backend.usage.list(SCOPE, first.session_ref, page=PageRequest())
        return page.data[0]

    with active.activate():
        usage = await active.run(read_usage)
    recorder = cast(ObservationRecorder, first._record)
    assert await recorder(observation=usage) is False
    assert len(await store.pending_outbox()) == 1

    async def measured(observation):
        return Decimal("0.0053")

    measured_runtime = replace(
        runtime,
        price=ProviderPrice(
            provider="openai",
            model="gpt-6-luna",
            checked_on=date(2026, 10, 10),
            input=Decimal("0.10"),
            output=Decimal("0.50"),
            cache_read=Decimal("0.01"),
        ),
        infrastructure=measured,
    )
    next_request = replace(
        request, deps=replace(request.deps, turn_runtimes={PROFILE: measured_runtime})
    )
    second = await prepare_openai(next_request)
    settled = cast(ObservationRecorder, second._record)
    assert await settled(observation=usage) is True
    async with request.deps.sessionmaker() as db:
        before = await get_balance(db, tenant_id=TENANT)
    assert await settled(observation=usage) is False
    async with request.deps.sessionmaker() as db:
        assert await get_balance(db, tenant_id=TENANT) == before
    assert before == Decimal("-0.005319")
    assert await store.pending_outbox() == []


async def test_changed_plan_replaces_and_foreign_plan_refuses(composed):
    """A changed plan replaces the bound session; a foreign plan sends nothing."""
    request, wire, store, _, runtime = composed
    await prepare_openai(request)

    async def changed(req):
        spec = await runtime.session_plan(req)
        return spec.model_copy(update={"metadata": {"changed": "yes"}})

    next_request = replace(
        request,
        deps=replace(request.deps, turn_runtimes={PROFILE: replace(runtime, session_plan=changed)}),
    )
    replaced = await prepare_openai(next_request)
    assert replaced.continuity.state in ("replaced", "replaced_after_loss"), (
        "a changed plan replaces the session instead of losing the thread"
    )
    assert replaced.continuity.state == "replaced", "the old conversation was readable"
    count = len(wire.requests)

    async def foreign(req):
        spec = await runtime.session_plan(req)
        return spec.model_copy(
            update={"agent": spec.agent.model_copy(update={"account_id": "foreign"})}
        )

    next_request = replace(
        request,
        deps=replace(request.deps, turn_runtimes={PROFILE: replace(runtime, session_plan=foreign)}),
    )
    with pytest.raises(ScopeViolation):
        await prepare_openai(next_request)
    assert len(wire.requests) == count


async def test_keys_file_mounts_and_lives_until_its_session_is_replaced(composed, monkeypatch):
    """The real preparation mounts the keys file, keeps it past the turn, deletes it on replace."""
    from daimon.core.turn.provider_env import PATH, EnvFile

    request, wire, store, _, runtime = composed
    env = [EnvFile(body=b"API_KEY=one\n", sha256="h1")]
    wire.upload_size = len(env[0].body)

    async def keys(_request):
        return env[-1]

    monkeypatch.setattr(openai_host, "turn_env_file", keys)
    prepared = await prepare_openai(request)
    (create,) = [r for r in wire.requests if r.url.path.endswith("/agents/sessions")]
    mount = {"type": "file_id", "file_id": "file-1", "path": PATH}
    assert mount in json.loads(create.content)["environment"]["files"]
    assert prepared.env_sha256 == "h1"
    finalize = prepared._finalize  # pyright: ignore[reportPrivateUsage]
    if finalize is not None:
        await finalize()
    assert "file-1" in wire.files, "the turn's end leaves the session's file in place"

    env.append(EnvFile(body=b"API_KEY=two\n", sha256="h2"))
    replaced = await prepare_openai(request)
    assert replaced.continuity.state == "replaced" and replaced.env_sha256 == "h2"
    assert list(wire.files) == ["file-2"], "the replaced session's file went with it"


@pytest.mark.parametrize("composed", ["memory"], indirect=True)
async def test_person_switch_changes_the_uploaded_openai_file_in_both_directions(composed):
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.stores.domain import FeatureTarget
    from daimon.core.stores.feature_values import set_feature_value
    from daimon.testing.builders import new_agent_file

    request, wire, _, _, _ = composed
    async with request.deps.sessionmaker.begin() as db:
        await new_agent_file(
            db,
            TENANT,
            agent_id=derive_agent_uuid(tenant_id=TENANT, ma_agent_id=request.admission.agent.id),
            key="GH_PAT",
            content="saved-secret",
        )

    async def mode(value: str) -> None:
        async with request.deps.sessionmaker.begin() as db:
            await set_feature_value(
                db,
                tenant_id=TENANT,
                target=FeatureTarget("workspace"),
                key="github_user_access",
                value=value,
                set_by=None,
                surface="cli",
            )

    wire.upload_size = len(b"GH_PAT=saved-secret\n")
    first = await prepare_openai(request)
    assert first.env_sha256 is not None
    uploads = [r for r in wire.requests if r.method == "POST" and r.url.path == "/v1/files"]
    assert len(uploads) == 1 and b"GH_PAT=saved-secret" in uploads[-1].content

    await mode("on")
    hidden = await prepare_openai(request)
    assert hidden.env_sha256 is None
    assert len([r for r in wire.requests if r.method == "POST" and r.url.path == "/v1/files"]) == 1
    assert not wire.files

    await mode("off")
    restored = await prepare_openai(request)
    assert restored.env_sha256 == first.env_sha256
    uploads = [r for r in wire.requests if r.method == "POST" and r.url.path == "/v1/files"]
    assert len(uploads) == 2 and b"GH_PAT=saved-secret" in uploads[-1].content


async def test_restart_replays_same_claim_without_second_post(composed):
    from daimon.core.mux_backend import TurnBackendRequest
    from daimon.core.turn.io import turn_io

    request, wire, store, _, runtime = composed
    prepared = await prepare_openai(request)
    binding = await store.get_binding(
        Slot(
            thread=ThreadRef(channel=REVISION.channel, thread_id="thread"),
            account_id=SCOPE.account_id,
        )
    )

    def context():
        return TurnPersistence(store, binding, SCOPE, operation_key="restart-invocation")

    def codec(active):
        return turn_io(
            request.deps.anthropic,
            SESSION_ID,
            scope=SCOPE,
            profile=PROFILE,
            backend_request=TurnBackendRequest(
                PROFILE,
                request.deps.anthropic,
                SCOPE,
                SESSION_ID,
                config=REVISION,
                session=prepared.session_ref,
                runtime=runtime,
            ),
            persistence=active,
        )

    active = context()

    async def send_initial():
        io = codec(active)
        await io.send([{"type": "user.message", "content": [{"type": "text", "text": "question"}]}])

    with active.activate():
        await active.run(send_initial)
    posts = len([r for r in wire.requests if r.method == "POST" and r.url.path.endswith("/events")])
    active = context()

    async def restore():
        io = codec(active)
        # Same request restores an accepted receipt; there is no new POST.
        await io.send([{"type": "user.message", "content": [{"type": "text", "text": "question"}]}])
        values = await io.replay(timeout_s=2)
        usage = await io.replay_usage()
        return values, usage

    with active.activate():
        values, usage = await active.run(restore)
    assert any(e.type == "agent.message" for e in values)
    assert values[-1].type == "session.status_idle"
    assert [u.turn_id for u in usage] == ["turn-1"]
    assert (
        len([r for r in wire.requests if r.method == "POST" and r.url.path.endswith("/events")])
        == posts
        == 1
    )
    assert all(source.closed for source in wire.sources)


@pytest.mark.parametrize("reuse_existing", [True, False], ids=["paused", "concurrent-replacement"])
async def test_next_preparation_replaces_a_session_still_waiting_for_an_action(
    composed, reuse_existing
):
    from daimon.core.turn.run import run_prepared_turn

    request, wire, _, _, runtime = composed
    first = await prepare_openai(request)
    original = wire.handle
    retirement_reads = 0

    def serve(req: httpx.Request) -> httpx.Response:
        nonlocal retirement_reads
        path = req.url.path.removeprefix("/v1")
        if path == f"/agents/sessions/{SESSION_ID}":
            assert req.method == "GET", "an unanswered action prevents deletion"
            if wire.session_id == "successor":
                retirement_reads += 1
                assert retirement_reads == 1, "retirement must not poll the paused session"
            value = wire.session()
            value.update(
                id=SESSION_ID,
                status="requires_action",
                required_actions=[
                    {
                        "type": "computer_use_approval_request",
                        "request_id": "approval",
                        "turn_id": "paused",
                        "request": {
                            "type": "browser_origin_access",
                            "origin": "https://example.com",
                        },
                    }
                ],
            )
            return httpx.Response(200, json=value)
        if path == f"/agents/sessions/{SESSION_ID}/turns":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": "paused",
                            "session_id": SESSION_ID,
                            "agent_id": "native-agent",
                            "subagent_id": None,
                            "status": "waiting",
                            "created_at": 0,
                        }
                    ],
                    "has_more": False,
                    "last_id": "paused",
                },
            )
        if path == f"/agents/sessions/{SESSION_ID}/items":
            return httpx.Response(200, json={"data": [], "has_more": False})
        if path == "/agents/sessions" and req.method == "POST":
            wire.session_id = "successor"
        return original(req)

    async with AsyncOpenAI(
        api_key="offline",
        max_retries=0,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(serve)),
    ) as sdk:
        runtime = replace(runtime, transport_factory=lambda revision, scope: SDKTransport(sdk))
        next_request = replace(
            request, deps=replace(request.deps, turn_runtimes={PROFILE: runtime})
        )
        successor = await prepare_openai(replace(next_request, reuse_existing=reuse_existing))
        assert not successor.reused and successor.ma_session_id != first.ma_session_id

        async def reseed() -> str:
            raise AssertionError("OpenAI must finish the new question in its replacement")

        outcome = await run_prepared_turn(
            next_request.deps,
            successor,
            tenant_id=TENANT,
            platform="slack",
            thread_id="thread",
            external_user_id="caller",
            user_message="next question",
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=reseed,
            recovery_lifecycle=lambda cancel: RecordingLifecycle(),
            operation_key="after-paused-openai",
        )
        assert outcome.state.error is None
        assert "answer turn-1" in str(outcome.state.content)
        again = await prepare_openai(next_request)
        assert again.reused and again.session_ref == successor.session_ref
        assert retirement_reads == 1


async def test_actual_cancel_ack_waits_and_completes_claim(composed):
    from daimon.core.mux_backend import TurnBackendRequest
    from daimon.core.turn.io import turn_io

    request, wire, store, _, runtime = composed
    prepared = await prepare_openai(request)
    binding = await store.get_binding(
        Slot(
            thread=ThreadRef(channel=REVISION.channel, thread_id="thread"),
            account_id=SCOPE.account_id,
        )
    )
    active = TurnPersistence(store, binding, SCOPE, operation_key="cancel-invocation")

    async def work():
        io = turn_io(
            request.deps.anthropic,
            SESSION_ID,
            scope=SCOPE,
            profile=PROFILE,
            backend_request=TurnBackendRequest(
                PROFILE,
                request.deps.anthropic,
                SCOPE,
                SESSION_ID,
                config=REVISION,
                session=prepared.session_ref,
                runtime=runtime,
            ),
            persistence=active,
        )
        await io.send([{"type": "user.message", "content": [{"type": "text", "text": "question"}]}])
        # Exercise native running-root lookup without consuming a fabricated id.
        wire.turns[-1]["status"] = "in_progress"
        stopped = await io.interrupt(timeout_s=2)
        assert stopped.stopped and stopped.outcome == "interrupted"
        receipt = await store.get_operation(SCOPE, "cancel-invocation:cancel:0")
        assert receipt.operation.status == "processed"

    # The session must actually report a running root for cancellation discovery.
    original = wire.session

    def running():
        value = original()
        if wire.turns and not wire.cancelled:
            value["status"] = "in_progress"
        return value

    wire.session = running
    with active.activate():
        await active.run(work)
    rows = await store.read_events(SESSION_ID)
    assert any(
        e.type == "session.turn_ended" and e.payload["outcome"] == "interrupted" for e in rows
    )
    assert (
        len(
            [
                r
                for r in wire.requests
                if r.method == "POST" and r.headers.get("Idempotency-Key", "").endswith(":cancel:0")
            ]
        )
        == 1
    )


async def test_durable_usage_revision_survives_runtime_restart(composed):
    request, _, store, _, _ = composed
    prepared = await prepare_openai(request)
    binding = await store.get_binding(
        Slot(
            thread=ThreadRef(channel=REVISION.channel, thread_id="thread"),
            account_id=SCOPE.account_id,
        )
    )

    async def allocate(meter):
        active = TurnPersistence(store, binding, SCOPE, operation_key="revision")

        async def call():
            return await OpenAIUsageRevisions().revise(
                prepared.session_ref, "openai:turn:root", meter
            )

        with active.activate():
            return await active.run(call)

    assert await allocate({"usage": None, "subagent_id": None}) == 1
    assert await allocate({"usage": None, "subagent_id": None}) == 1
    assert await allocate({"usage": {"input_tokens": 3}, "subagent_id": None}) == 2
    assert await allocate({"usage": {"input_tokens": 3}, "subagent_id": None}) == 2
    with pytest.raises(ScopeViolation):
        await OpenAIUsageRevisions().revise(prepared.session_ref, "root", {})
    reading = TurnPersistence(store, binding, SCOPE, operation_key="revision")

    async def newest():
        return await OpenAIUsageRevisions().latest(prepared.session_ref, "openai:turn:root")

    with reading.activate():
        meter = await reading.run(newest)
    assert meter == {"usage": {"input_tokens": 3}, "subagent_id": None}, meter


SLOT = Slot(
    thread=ThreadRef(channel=REVISION.channel, thread_id="thread"), account_id=SCOPE.account_id
)
FINAL_USAGE = {"input_tokens": 100, "output_tokens": 20}


def _root(usage: dict | None) -> dict:
    return {
        "id": "root",
        "session_id": SESSION_ID,
        "agent_id": "native-agent",
        "subagent_id": None,
        "status": "completed",
        "created_at": 0,
        "usage": usage,
    }


class LateTurn:
    """An ended root turn prepared with a late-usage scheduler, readable like the host reads it."""

    def __init__(self, composed, prepared, recorder) -> None:
        _, self.wire, self.store, self.observations, _ = composed
        self.prepared, self._recorder, self._reads = prepared, recorder, 0

    async def read(self, *, retained: bool = False) -> UsageObservation:
        """The root turn's observation as a turn in progress reads it."""
        self._reads += 1
        binding = await self.store.get_binding(SLOT)
        active = TurnPersistence(self.store, binding, SCOPE, operation_key=f"read-{self._reads}")

        async def reading():
            driver = cast(OpenAIDriver, self.prepared.backend)
            read = driver.usage.retained_turn if retained else driver.usage.reconcile_turn
            (value,) = await read(SCOPE, self.prepared.session_ref, "root")
            return value

        with active.activate():
            return await active.run(reading)

    async def record(self, value: UsageObservation) -> None:
        await self._recorder(observation=value)

    async def hold(self) -> Lease:
        """Another holder of the thread's lease, as a running turn would be."""
        return await self.store.acquire_lease(
            SLOT,
            holder="turn",
            turn_id="other",
            now=datetime.now(UTC),
            ttl=timedelta(minutes=5),
        )


@contextlib.asynccontextmanager
async def _late_turn(composed, late, *, serve=None, **changes) -> AsyncIterator[LateTurn]:
    request, wire, _, _, runtime = composed
    async with AsyncOpenAI(
        api_key="offline",
        max_retries=0,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(serve or wire.handle)),
    ) as sdk:
        runtime = replace(
            runtime,
            late_usage=late,
            transport_factory=lambda revision, scope: SDKTransport(sdk),
            **changes,
        )
        prepared = await prepare_openai(
            replace(request, deps=replace(request.deps, turn_runtimes={PROFILE: runtime}))
        )
        recorder = cast(ObservationRecorder, prepared._record)
        yield LateTurn(composed, prepared, recorder)


@pytest.mark.parametrize("retained", [False, True], ids=["null", "refused"])
async def test_an_unknown_turn_is_reread_after_it_and_recorded_measured(composed, retained):
    """The recorder never waits on late usage; the deferred re-read records the priced revision."""
    wire = composed[1]
    gate = asyncio.Event()

    async def held(delay: float) -> None:
        await gate.wait()

    late = LateUsage(delays_s=(1.0, 2.0), sleep=held)
    async with _late_turn(composed, late) as turn:
        wire.turns = [_root(None)]
        unknown = await turn.read(retained=retained)
        assert unknown.completeness == "unknown", unknown
        await turn.record(unknown)
        assert len(turn.observations) == 1, "the recorder returns before any re-read"
        wire.turns[0]["usage"] = FINAL_USAGE
        gate.set()
        await late.wait()
    later = [x["observation"] for x in turn.observations]
    assert [x.completeness for x in later] == ["unknown", "measured"], later
    assert (later[1].revision, later[1].input_tokens) == (unknown.revision + 1, 100), later


async def test_a_late_reread_charges_the_runtimes_own_price_and_infrastructure(composed):
    """The process's re-read prices the turn as the turn itself did."""
    from datetime import date
    from decimal import Decimal

    from daimon.core.pricing import ProviderPrice

    wire, gate = composed[1], asyncio.Event()
    price = ProviderPrice(
        provider="openai",
        model="gpt-6-luna",
        checked_on=date(2020, 1, 1),
        input=Decimal("7"),
        output=Decimal("9"),
        cache_read=Decimal("1"),
    )

    async def held(delay: float) -> None:
        await gate.wait()

    async def infrastructure(observation: UsageObservation) -> Decimal:
        return Decimal("0.0053")

    late = LateUsage(delays_s=(1.0,), sleep=held)
    async with _late_turn(composed, late, price=price, infrastructure=infrastructure) as turn:
        wire.turns = [_root(None)]
        await turn.record(await turn.read())
        wire.turns[0]["usage"] = FINAL_USAGE
        gate.set()
        await late.wait()
    reread = turn.observations[-1]
    assert reread["observation"].final, "the re-read recorded the final usage"
    assert (reread["provider_price"], reread["infrastructure_usd"]) == (
        price,
        Decimal("0.0053"),
    ), "the re-read must charge the runtime's tariff and infrastructure"


async def test_a_fallback_usage_when_the_resource_still_lacks_it_then_is_reread_to_the_final(
    composed,
):
    """A mid-turn snapshot kept as the fallback is billed, but never ends the re-reads."""
    wire, waits = composed[1], list[float]()

    async def sleep(delay: float) -> None:
        waits.append(delay)
        if len(waits) == 2:
            wire.turns[0]["usage"] = FINAL_USAGE

    running = True

    async def serve(req: httpx.Request) -> httpx.Response:
        if running and "/turns/" in req.url.path:
            return httpx.Response(200, json={**wire.turns[-1], "status": "in_progress"})
        return wire.handle(req)

    late = LateUsage(delays_s=(1.0, 2.0, 4.0), sleep=sleep)
    async with _late_turn(composed, late, serve=serve) as turn:
        wire.turns = [_root({"input_tokens": 50, "output_tokens": 5})]
        await turn.read()  # the spend guard stores a mid-turn snapshot
        running, wire.turns[0]["usage"] = False, None
        fallback = await turn.read()
        assert (fallback.completeness, fallback.input_tokens) == ("measured", 50), fallback
        assert not fallback.final, "a fallback is never final"
        await turn.record(fallback)
        await late.wait()
    assert waits == [1.0, 2.0], "the first re-read found only the fallback and went on"
    final = turn.observations[-1]["observation"]
    assert (final.input_tokens, final.output_tokens, final.final) == (100, 20, True), final


async def test_reread_when_the_thread_is_busy_then_retries_after_the_lease_frees(composed):
    """A running turn holding the lease makes the late read wait for its next attempt."""
    wire, waits = composed[1], list[float]()
    held = []

    async def sleep(delay: float) -> None:
        waits.append(delay)
        if len(waits) == 2:
            await turn.store.release_lease(held[0])

    late = LateUsage(delays_s=(1.0, 2.0, 4.0), sleep=sleep)
    async with _late_turn(composed, late) as turn:
        wire.turns = [_root(None)]
        unknown = await turn.read()
        wire.turns[0]["usage"] = FINAL_USAGE
        held.append(await turn.hold())
        await turn.record(unknown)
        await late.wait()
    assert waits == [1.0, 2.0], "the busy read retried once, then the read went through"
    assert turn.observations[-1]["observation"].final, turn.observations


@pytest.mark.parametrize("failure", ["error", "hang"])
async def test_reread_when_the_read_fails_or_hangs_then_the_lease_is_released(composed, failure):
    """A failed or timed-out read leaves the thread free for its turns."""
    wire = composed[1]
    down = False

    async def serve(req: httpx.Request) -> httpx.Response:
        if down and "/turns/" in req.url.path:
            if failure == "hang":
                await asyncio.Event().wait()
            raise httpx.ReadError("provider down")
        return wire.handle(req)

    async def never(delay: float) -> None:
        return None

    late = LateUsage(delays_s=(1.0,), sleep=never)
    async with _late_turn(composed, late, serve=serve, late_read_timeout_s=0.05) as turn:
        wire.turns = [_root(None)]
        unknown = await turn.read()
        down = True
        await turn.record(unknown)
        await late.wait()
        lease = await turn.hold()  # LeaseBusy here means the failed read kept the lease
        await turn.store.release_lease(lease)
    assert len(turn.observations) == 1, "nothing was read, so nothing more was recorded"


async def test_reread_when_the_thread_moved_to_another_session_then_logs_and_stops(composed):
    """A re-read of a turn whose thread is bound elsewhere is dropped, with a warning."""
    wire, waits = composed[1], list[float]()

    async def sleep(delay: float) -> None:
        waits.append(delay)

    late = LateUsage(delays_s=(1.0, 2.0), sleep=sleep)
    async with _late_turn(composed, late) as turn:
        wire.turns = [_root(None)]
        unknown = await turn.read()
        binding = await turn.store.get_binding(SLOT)
        moved = binding.model_copy(
            update={
                "native_refs": {**binding.native_refs, "session": "sess-other"},
                "generation": binding.generation + 1,
            }
        )
        await turn.store.put_binding(moved, expected_generation=binding.generation)
        with capture_logs() as logs:
            await turn.record(unknown)
            await late.wait()
    (event,) = [entry for entry in logs if entry["event"] == "late_usage.rebound"]
    assert (event["log_level"], event["turn_id"], event["session_id"]) == (
        "warning",
        "root",
        SESSION_ID,
    ), event
    assert event["bound_session_id"] == "sess-other", event
    assert waits == [1.0], "the re-reads stopped at the rebind"
    assert len(turn.observations) == 1, "the other session's turn was never read"


@pytest.mark.parametrize("composed", ["postgres"], indirect=True)
async def test_origin_approval_has_separate_claim_and_native_response(composed):
    from daimon.core.mux_backend import TurnBackendRequest
    from daimon.core.turn.io import turn_io

    request, wire, store, _, runtime = composed
    prepared = await prepare_openai(request)
    binding = await store.get_binding(
        Slot(
            thread=ThreadRef(channel=REVISION.channel, thread_id="thread"),
            account_id=SCOPE.account_id,
        )
    )
    active = TurnPersistence(store, binding, SCOPE, operation_key="approval-invocation")
    original = wire.handle
    posts = []

    def with_origin(req):
        if req.method == "GET" and req.url.path.endswith("/" + SESSION_ID) and wire.turns:
            value = wire.session()
            value["status"] = "requires_action"
            value["required_actions"] = [
                {
                    "type": "computer_use_approval_request",
                    "request_id": "origin-1",
                    "turn_id": "turn-1",
                    "request": {
                        "type": "browser_origin_access",
                        "origin": "https://example.com",
                        "reason": "requested page",
                    },
                }
            ]
            return httpx.Response(200, json=value)
        if req.method == "POST" and req.url.path.endswith("/events"):
            body = json.loads(req.content)
            if (
                body["events"][0]["type"]
                == "agent.session.input.computer_use_approval_request_result"
            ):
                posts.append((req.headers["Idempotency-Key"], body))
                return httpx.Response(202, json={})
        return original(req)

    # A new private transport binds the actual SDK fake to this documented shape.
    async with AsyncOpenAI(
        api_key="offline",
        max_retries=0,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(with_origin)),
    ) as sdk:
        rt = replace(runtime, transport_factory=lambda revision, scope: SDKTransport(sdk))

        async def work():
            io = turn_io(
                request.deps.anthropic,
                SESSION_ID,
                scope=SCOPE,
                profile=PROFILE,
                backend_request=TurnBackendRequest(
                    PROFILE,
                    request.deps.anthropic,
                    SCOPE,
                    SESSION_ID,
                    config=REVISION,
                    session=prepared.session_ref,
                    runtime=rt,
                ),
                persistence=active,
            )
            await io.send(
                [{"type": "user.message", "content": [{"type": "text", "text": "question"}]}]
            )
            wire.turns[-1]["status"] = "waiting"
            await io.send(
                [
                    {
                        "type": "user.tool_confirmation",
                        "tool_use_id": "openai:tool:origin-1",
                        "result": "allow",
                    }
                ]
            )
            with pytest.raises(OperationConflict):
                await io.send(
                    [
                        {
                            "type": "user.tool_confirmation",
                            "tool_use_id": "openai:tool:origin-1",
                            "result": "deny",
                        }
                    ]
                )

        with active.activate():
            await active.run(work)
    assert len(posts) == 1
    assert ":origin:" in posts[0][0] and ":send:" not in posts[0][0]
    assert posts[0][1] == {
        "events": [
            {
                "type": "agent.session.input.computer_use_approval_request_result",
                "request_id": "origin-1",
                "response": {"type": "browser_origin_access", "decision": "approve"},
            }
        ]
    }


@pytest.mark.parametrize("composed", ["postgres"], indirect=True)
@pytest.mark.parametrize(
    ("policy", "value"),
    [
        ("memory_read_only", True),
        ("hold", TurnHold(platform="slack", channel_id="C-SYN-1", client=True)),
        ("source_sealed", True),
        ("origin_seal_ids", frozenset({"C-SYN-1"})),
        ("slack_turn_context_id", UUID("00000000-0000-4000-8000-000000000001")),
        ("daimon_rule_tools", frozenset({"get_session"})),
    ],
)
async def test_held_and_read_only_turns_prepare(composed, policy, value):
    """Held, sealed, Slack-context and tool-rule turns run on a per-turn credential;
    the MCP server's host call gate applies the rules (`needs_host_gate`)."""
    request, *_ = composed
    request = replace(request, admission=replace(request.admission, **{policy: value}))
    prepared = await prepare_openai(request)
    assert prepared.session_ref is not None, f"a {policy} turn prepares its session"


async def test_configured_channel_refuses_unavailable_runtime_before_io(composed):
    from daimon.core.turn.errors import AdmissionDenied
    from daimon.core.turn.prepare import bind_session_impl

    request, wire, *_ = composed
    deps = replace(request.deps, turn_runtimes={})
    with pytest.raises(AdmissionDenied) as refused:
        await bind_session_impl(
            deps,
            request.admission,
            tenant_id=TENANT,
            platform="slack",
            external_user_id="caller",
            thread_id="thread",
            session_account_id=ACCOUNT,
            reuse_existing=True,
        )
    assert refused.value.reason == "backend_unsupported"
    assert wire.requests == []


async def test_delegation_control_is_required_before_native_io(composed):
    from daimon.core.turn.errors import AdmissionDenied

    request, wire, _, _, runtime = composed
    runtime = replace(
        runtime, controls=runtime.controls.model_copy(update={"multi_agent_enabled": None})
    )
    request = replace(request, deps=replace(request.deps, turn_runtimes={PROFILE: runtime}))
    with pytest.raises(AdmissionDenied) as refused:
        await prepare_openai(request)
    assert refused.value.reason == "backend_unsupported"
    assert wire.requests == []


async def test_saved_delegated_agent_refuses_before_session_post(composed):
    from daimon.core.turn.errors import AdmissionDenied

    request, wire, _, _, _ = composed
    wire.saved_delegation = True
    with pytest.raises(AdmissionDenied) as refused:
        await prepare_openai(request)
    assert refused.value.reason == "backend_unsupported"
    assert all(request.method == "GET" for request in wire.requests)


async def test_reused_delegated_session_cannot_settle_only_its_root(composed):
    from daimon.core.turn.errors import AdmissionDenied

    request, wire, store, observations, _ = composed
    await prepare_openai(request)
    wire.session_delegation = True
    # Both model meters would be billable. This bounded host refuses the
    # delegated session before input/usage callbacks, rather than debit root
    # 100 and silently omit the child's million tokens.
    wire.turns = [
        {
            "id": "root",
            "session_id": SESSION_ID,
            "subagent_id": None,
            "agent_id": "native-agent",
            "status": "completed",
            "created_at": 0,
            "usage": {"input_tokens": 100, "output_tokens": 20},
        },
        {
            "id": "child",
            "session_id": SESSION_ID,
            "subagent_id": "delegate",
            "agent_id": "native-agent",
            "status": "completed",
            "created_at": 0,
            "usage": {"input_tokens": 1000000, "output_tokens": 20},
        },
    ]
    with pytest.raises(AdmissionDenied) as refused:
        await prepare_openai(request)
    assert refused.value.reason == "backend_unsupported"
    assert observations == []
    assert await store.pending_outbox() == []
    assert not any(r.method == "POST" and r.url.path.endswith("/events") for r in wire.requests)


async def test_delegation_drift_after_preparation_refuses_before_input(composed):
    from daimon.core.turn.outcomes import drain_outcomes
    from daimon.core.turn.run import run_prepared_turn
    from daimon.core.turn.termination import TerminationReason

    request, wire, _, _, _ = composed
    prepared = await prepare_openai(request)
    wire.session_delegation = True

    async def reseed():
        raise AssertionError("delegation refusal must never retry input")

    lifecycle = RecordingLifecycle()
    outcome = await run_prepared_turn(
        request.deps,
        prepared,
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        external_user_id="caller",
        user_message="question",
        lifecycle=lifecycle,
        cancel=asyncio.Event(),
        reseed_user_message=reseed,
        recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        operation_key="delegation-drift",
    )
    await drain_outcomes()
    assert outcome.state.termination == TerminationReason.UPSTREAM
    assert outcome.state.error is not None
    assert lifecycle.terminal_success == []
    assert not any(r.method == "POST" and r.url.path.endswith("/events") for r in wire.requests)
    assert all(source.closed for source in wire.sources)


@pytest.mark.parametrize("composed", ["postgres"], indirect=True)
async def test_reauthorization_change_before_create_cannot_post(composed, monkeypatch):
    request, wire, _, _, _ = composed
    calls = 0

    async def reauthorize(deps, admitted):
        nonlocal calls
        calls += 1
        return admitted if calls == 1 else replace(admitted, source_sealed=True)

    monkeypatch.setattr(openai_host, "reauthorize", reauthorize)
    from daimon.core.turn.errors import AdmissionDenied

    with pytest.raises(AdmissionDenied):
        await prepare_openai(request)
    assert wire.requests == []


@pytest.mark.parametrize("mode", ["live", "replay"])
@pytest.mark.parametrize("native_status", ["failed", "cancelled"])
async def test_final_host_outcome_preserves_observed_root(
    composed, monkeypatch, mode, native_status
):
    """Native terminal -> fenced journal -> actual final host/lifecycle result."""
    from daimon.core.turn.outcomes import drain_outcomes
    from daimon.core.turn.prepare import bind_session_impl
    from daimon.core.turn.run import run_prepared_turn
    from daimon.core.turn.termination import TerminationReason

    request, wire, store, _, _ = composed

    class OutcomeStream(Stream):
        async def __aiter__(self):
            # The recovery surveillance stream remains open until history is
            # atomically published; an eventless loop would not prove replay.
            if mode == "replay" and len(self.wire.sources) % 2 == 0:
                await asyncio.Event().wait()
            if mode == "replay" and len(self.wire.sources) > 1:
                return
            await self.wire.sent.wait()
            root = self.wire.turns[-1]
            root["status"] = native_status
            events = [
                {
                    "type": "agent.session.turn.in_progress",
                    "event_id": root["id"] + ":running",
                    "turn": {**root, "status": "in_progress"},
                },
                {
                    "type": "agent.session.turn.item.done",
                    "event_id": root["id"] + ":answer",
                    "turn_id": root["id"],
                    "item": self.wire.items[-1],
                },
            ]
            if mode == "live":
                events.append(
                    {
                        "type": "agent.session.turn." + native_status,
                        "event_id": root["id"] + ":done",
                        "turn": dict(root),
                    }
                )
            for event in events:
                event["session_id"] = SESSION_ID
                yield ("data: " + json.dumps(event) + "\n\n").encode()
            if mode == "replay":
                raise httpx.ReadError("offline stream lost before terminal")
            await asyncio.Event().wait()

    monkeypatch.setattr(sys.modules[__name__], "Stream", OutcomeStream)
    prepared = await bind_session_impl(
        request.deps,
        request.admission,
        tenant_id=TENANT,
        platform="slack",
        external_user_id="caller",
        thread_id="thread",
        session_account_id=ACCOUNT,
        reuse_existing=True,
    )

    async def reseed():
        raise AssertionError("a failed or cancelled root must not be resent")

    lifecycle = RecordingLifecycle()
    outcome = await run_prepared_turn(
        request.deps,
        prepared,
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        external_user_id="caller",
        user_message="question",
        lifecycle=lifecycle,
        cancel=asyncio.Event(),
        reseed_user_message=reseed,
        recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        render_interval_s=0.01,
        operation_key="native-outcome-" + mode + "-" + native_status,
    )
    await drain_outcomes()
    terminals = [r for r in await store.read_events(SESSION_ID) if r.type == "session.turn_ended"]
    assert terminals and terminals[-1].payload["outcome"] == (
        "errored" if native_status == "failed" else "interrupted"
    )
    assert sum(r.method == "POST" and r.url.path.endswith("/events") for r in wire.requests) == 1
    assert all(source.closed for source in wire.sources)
    # A root the backend ended unasked, cancelled or failed, fails the reply on both paths;
    # the journal still records what the backend reported.
    assert outcome.state.termination == TerminationReason.UPSTREAM
    assert lifecycle.terminal_success == []
    assert outcome.state.error is not None
    assert len(lifecycle.terminal_failures) == 1


@pytest.mark.parametrize("append_mode", ["record", "record_many"])
async def test_native_command_pair_survives_live_and_recovery_journal(composed, append_mode):
    from daimon.core.turn.hosted_io import OpenAITurnIO
    from daimon.core.turn.openai_host import driver
    from mux.drivers.openai.normalize import EventNormalizer

    request, _, store, _, runtime = composed
    prepared = await prepare_openai(request)
    binding = await store.get_binding(
        Slot(
            thread=ThreadRef(channel=REVISION.channel, thread_id="thread"),
            account_id=SCOPE.account_id,
        )
    )
    pairs = EventNormalizer(SESSION_ID).normalize_batch(
        {
            "type": "agent.session.turn.item.done",
            "event_id": "actual-provider-command-event",
            "session_id": SESSION_ID,
            "turn_id": "root-pair",
            "item": {
                "id": "command-item",
                "type": "command_execution",
                "turn_id": "root-pair",
                "command": "printf fixture",
                "cwd": "/tmp",
                "exit_code": 0,
                "output": "fixture",
                "status": "completed",
                "duration_ms": 1,
            },
        }
    )
    assert [event.type for event in pairs] == ["agent.tool_use", "agent.tool_result"]
    assert {event.native.event_id for event in pairs} == {"actual-provider-command-event"}
    assert len({event.id for event in pairs}) == 2

    async def append(active):
        if append_mode == "record_many":
            await OpenAIRecoveryJournal().replace(prepared.session_ref, pairs)
        else:
            io = OpenAITurnIO(
                driver(runtime, REVISION, SCOPE, binding),
                SCOPE,
                prepared.session_ref,
                persistence=active,
                root_turn_id="root-pair",
            )
            for event in pairs:
                await io.accept_record(event)

    for invocation in ("pair-live", "pair-restart"):
        active = TurnPersistence(store, binding, SCOPE, operation_key=invocation)
        with active.activate():
            await active.run(lambda active=active: append(active))
        saved = await store.read_events(SESSION_ID)
        assert [event.type for event in saved] == ["agent.tool_use", "agent.tool_result"]
        assert [event.id for event in saved] == [event.id for event in pairs]
        assert [event.native for event in saved] == [event.native for event in pairs]


async def test_host_runtime_allows_omitted_optional_spend_control(composed):
    request, wire, _, _, runtime = composed
    runtime = replace(
        runtime, controls=runtime.controls.model_copy(update={"spend_limit_usd_cents": None})
    )
    assert runtime_for(runtime, REVISION) is runtime
    wire.expected_spend_limit = None
    request = replace(request, deps=replace(request.deps, turn_runtimes={PROFILE: runtime}))
    prepared = await prepare_openai(request)
    assert prepared.session_ref is not None and prepared.session_ref.id == SESSION_ID
    body = json.loads(next(r.content for r in wire.requests if r.method == "POST"))
    assert "spend_control" not in body
    assert body["agent"] == {"model": "gpt-6-luna", "multi_agent": {"enabled": False}}
    assert body["environment"]["container_size"] == "small"


@pytest.mark.parametrize("recorded_id", ["native-answer-event", "openai:item:retained-answer"])
async def test_recovery_after_upgrade_keeps_recorded_message_identity(composed, recorded_id):
    from daimon.core.turn.hosted_io import OpenAITurnIO
    from daimon.core.turn.openai_host import driver
    from mux.drivers.openai.normalize import EventNormalizer

    request, wire, store, _, runtime = composed
    prepared = await prepare_openai(request)
    binding = await store.get_binding(
        Slot(
            thread=ThreadRef(channel=REVISION.channel, thread_id="thread"),
            account_id=SCOPE.account_id,
        )
    )
    wire.items = [
        {
            "id": "retained-answer",
            "turn_id": "retained-root",
            "type": "message",
            "role": "assistant",
            "status": "completed",
            "content": [{"type": "output_text", "text": "retained answer"}],
        }
    ]
    message = EventNormalizer(SESSION_ID).saved_item(wire.items[0])
    assert message is not None
    # A previous release journaled the stream identity as both id and source.
    retained = message.model_copy(
        update={
            "id": recorded_id,
            "native": message.native.model_copy(update={"event_id": "native-answer-event"}),
        }
    )
    backend = driver(runtime, REVISION, SCOPE, binding)

    async def recover(active):
        io = OpenAITurnIO(
            backend,
            SCOPE,
            prepared.session_ref,
            persistence=active,
            root_turn_id="retained-root",
        )
        frames = await io.replay()
        assert [frame.id for frame in frames if frame.type == "agent.message"] == [
            "openai:item:retained-answer"
        ]
        page = await backend.events.list(
            SCOPE, prepared.session_ref, page=PageRequest(cursor=recorded_id, order="asc")
        )
        assert all(event.id != recorded_id for event in page.data)

    for invocation in ("before-upgrade", "first-recovery", "second-recovery"):
        active = TurnPersistence(store, binding, SCOPE, operation_key=invocation)
        with active.activate():
            if invocation == "before-upgrade":
                source = (
                    recorded_id if recorded_id.startswith("openai:item:") else "native-answer-event"
                )
                await active.run(
                    lambda active=active, source=source: active.record(
                        prepared.session_ref, retained, source_key=source
                    )
                )
            else:
                await active.run(lambda active=active: recover(active))
        saved = [
            event for event in await store.read_events(SESSION_ID) if event.type == "agent.message"
        ]
        assert len(saved) == 1
        assert saved[0].id == retained.id
        assert saved[0].native == retained.native
        assert saved[0].payload == retained.payload


@pytest.fixture(params=[None, 4])
async def prechange_controls(composed, request):
    application, wire, store, observations, runtime = composed
    cap = request.param
    runtime = replace(
        runtime, controls=runtime.controls.model_copy(update={"spend_limit_usd_cents": cap})
    )
    application = replace(
        application, deps=replace(application.deps, turn_runtimes={PROFILE: runtime})
    )
    wire.expected_spend_limit = cap
    spec = await runtime.session_plan(application)
    slot = Slot(
        thread=ThreadRef(channel=REVISION.channel, thread_id="thread"),
        account_id=SCOPE.account_id,
    )
    # Literal persisted control shape from before echo admission was added.
    controls = {
        "model": "gpt-6-luna",
        "multi_agent_enabled": False,
        "container_size": "small",
        "spend_limit_usd_cents": cap,
    }
    # The spec as persisted then, too: per-session `skills` came later as an additive field.
    persisted_spec = spec.model_dump(mode="json", exclude={"skills"})
    digest = request_digest({"spec": persisted_spec, "controls": controls})
    key = "openai:prepare:" + str(uuid5(NAMESPACE_URL, slot.model_dump_json()))
    await store.put_config_revision(REVISION)
    return application, wire, store, runtime, spec, slot, digest, key


@pytest.mark.parametrize("answer_source", ["space", "place"])
async def test_prechange_binding_follows_the_answer_source(prechange_controls, answer_source):
    from daimon.core.stores.mux_state import PostgresStateStore

    application, wire, store, runtime, _, slot, digest, _ = prechange_controls
    application = replace(application, continuity_decision=ContinuityDecision(answer_source, True))
    binding = ProviderBinding(
        id=str(uuid5(NAMESPACE_URL, "openai:binding:" + slot.model_dump_json())),
        thread=slot.thread,
        provider="openai",
        profile=PROFILE,
        native_refs={
            "session": SESSION_ID,
            "agent": "native-agent",
            "environment": "native-environment",
            "account_scope": "project",
            "model": "gpt-6-luna",
            "plan_digest": digest,
        },
        generation=1,
        config_revision=REVISION.local,
        legacy_account_id=SCOPE.account_id,
    )
    await store.put_binding(binding, expected_generation=0)
    # Reload real persisted state through a new owner, as after an upgrade.
    if isinstance(store, PostgresStateStore):
        store = PostgresStateStore(application.deps.sessionmaker)
        application = replace(application, deps=replace(application.deps, state_store=store))
    prepared = await prepare_openai(application)
    assert prepared.reused is (answer_source == "place")
    assert prepared.continuity.clean_start is (answer_source == "space")
    assert not prepared.continuity.user_prefix and not prepared.continuity.files
    retained = await store.get_binding(slot)
    assert retained is not None
    if answer_source == "space":
        assert retained.generation == binding.generation + 1
        assert retained.native_refs["answers"] == application.admission.agent.id
        assert any(request.method == "POST" for request in wire.requests)
    else:
        assert retained == binding
        assert not any(request.method == "POST" for request in wire.requests)


async def test_prechange_processed_creation_receipt_recovers_same_key_and_session(
    prechange_controls,
):
    from daimon.core.stores.mux_state import PostgresStateStore

    application, wire, store, runtime, spec, slot, digest, key = prechange_controls
    await store.begin_operation(
        SCOPE, key=key, request_digest=digest, operation_id=key, slot=slot, now=application.now()
    )
    lease = await store.acquire_lease(
        slot, holder="prior-process", turn_id=key, now=application.now(), ttl=timedelta(minutes=5)
    )
    try:
        await store.claim_send(SCOPE, key, now=application.now(), fence=lease)
        native = await openai_host.driver(runtime, REVISION, SCOPE).sessions.create(
            SCOPE, spec, key=key
        )
        assert native.state == "idle" and native.native is None
        receipt = await store.advance_operation(
            SCOPE,
            key,
            "processed",
            now=application.now(),
            fence=lease,
            resource=native.ref,
            result=native.model_dump(mode="json"),
        )
    finally:
        await store.release_lease(lease)
    assert await store.get_binding(slot) is None
    if isinstance(store, PostgresStateStore):
        store = PostgresStateStore(application.deps.sessionmaker)
        application = replace(application, deps=replace(application.deps, state_store=store))
    before = len(wire.requests)
    prepared = await prepare_openai(application)
    assert not prepared.reused and prepared.session_ref == native.ref
    recovered = await store.get_operation(SCOPE, key)
    assert recovered == receipt
    assert recovered.operation.request_digest == digest and recovered.operation.key == key
    binding = await store.get_binding(slot)
    assert binding.native_refs["plan_digest"] == digest
    assert all(request.method == "GET" for request in wire.requests[before:])
    created = [request for request in wire.requests if request.method == "POST"]
    assert len(created) == 1 and created[0].headers["Idempotency-Key"] == key
    again = await prepare_openai(application)
    assert again.reused and again.session_ref == native.ref
    assert len([request for request in wire.requests if request.method == "POST"]) == 1


async def test_existing_positional_runtime_constructor_keeps_billing_arguments(composed):
    _, _, _, _, runtime = composed
    retained = OpenAIHostRuntime(
        runtime.transport_factory,
        runtime.journal,
        runtime.usage_store,
        runtime.account_scope_id,
        runtime.session_plan,
        runtime.authorization,
        runtime.controls,
        runtime.price,
        runtime.infrastructure,
    )
    assert retained.price is runtime.price
    assert retained.infrastructure is runtime.infrastructure
    assert retained.mcp_secrets is None


async def test_a_shared_thread_binds_once_and_a_second_caller_continues_it(composed):
    request, wire, store, _, runtime = composed
    owner = uuid5(NAMESPACE_URL, "shared-owner-fixture")
    other = uuid5(NAMESPACE_URL, "second-caller")

    async def plan(prepared):
        return SessionSpec(
            agent=ResourceRef(
                id="native-agent",
                kind="agent",
                provider="openai",
                account_scope_id="project",
                tenant_id=prepared.scope.tenant_id,
                account_id=prepared.scope.account_id,
            ),
            agent_revision=Revision(local=0),
            config_revision=REVISION.local,
        )

    shared_runtime = replace(
        runtime,
        session_plan=plan,
        authorization=lambda scope, kind, id_: scope.tenant_id == SCOPE.tenant_id,
        controls=runtime.controls.model_copy(update={"mcp_enabled": False}),
    )
    deps = replace(request.deps, turn_runtimes={PROFILE: shared_runtime})

    def caller(account):
        return replace(
            request,
            deps=deps,
            admission=replace(request.admission, account_id=account, shared_owner=owner),
            scope=SCOPE.model_copy(update={"account_id": str(account)}),
            session_account_id=owner,
        )

    first = await prepare_openai(caller(ACCOUNT))
    second = await prepare_openai(caller(other))
    assert first.session_ref.id == second.session_ref.id and second.reused
    assert second.session_ref.account_id == str(other)
    thread = ThreadRef(channel=REVISION.channel, thread_id="thread")
    binding = await store.get_binding(Slot(thread=thread, account_id=None))
    assert binding.id == str(owner) and binding.legacy_account_id is None
    assert "daimon_chat_session_id" not in binding.native_refs
    assert await store.get_binding(Slot(thread=thread, account_id=SCOPE.account_id)) is None
    assert len([r for r in wire.requests if r.method == "POST"]) == 1
    # A shared turn mints no per-caller credential. An agent copy runs as the
    # thread owner: a caller's own scope never reaches the owner's session.
    assert first._finalize is None
    agent_origin = caller(other)
    agent_origin = replace(
        agent_origin,
        admission=replace(agent_origin.admission, backend_revision_origin="agent"),
    )
    with pytest.raises(ScopeViolation):
        await prepare_openai(agent_origin)
