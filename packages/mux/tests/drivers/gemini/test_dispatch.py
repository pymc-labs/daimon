"""Final dispatch checks exercised through the pinned SDK and session store."""

import asyncio
import json
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager, nullcontext
from copy import deepcopy
from dataclasses import dataclass, fields
from datetime import datetime
from itertools import product
from typing import Any, Literal

import httpx
import pytest
from mux.contracts.actions import UserMessage, UserToolResult
from mux.contracts.events import ImagePart, TextPart, VideoPart
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ModelRef, PageRequest, ResourceRef, Scope, SkillRef
from mux.contracts.receipts import OperationStatus
from mux.contracts.resources import (
    Agent,
    AgentSpec,
    EnvironmentSpec,
    MCPConnection,
    SessionSpec,
    SkillUpload,
    SkillUploadFile,
    ToolSpec,
)
from mux.drivers.gemini import (
    DispatchCheck,
    DispatchFacts,
    GeminiManagedAgents,
    configured_transport,
    dispatch_facts,
)
from mux.drivers.gemini.core import require_compiled_fields
from mux.drivers.gemini.flash import FLASH_PRIMARY, FlashAttempt, FlashTransport
from mux.drivers.gemini.mcp_auth import Binding, BoundCredential, RedactedCredential
from mux.drivers.gemini.storage import ALL, Keys, Records
from mux.drivers.gemini.transport import (
    NO_TOOLS_FUNCTION,
    EnvironmentListing,
    Object,
    SDKTransport,
    Transport,
    dispatching,
)
from mux.errors import (
    ContainmentRefused,
    ContinuityLost,
    HistoryNotFound,
    ProviderError,
    UnsupportedCapability,
)
from mux.profiles.gemini import CONTAINED_TOOLS, SESSION_NAMESPACE
from mux.state.lease import Lease
from mux.state.memory import MemoryStateStore
from mux.state.operations import OperationRecord
from mux.testing.drivers.gemini.accounting import Accounting
from mux.testing.drivers.gemini.edge import Edge, agent_config, run_reply, setup_failed
from mux.testing.drivers.gemini.fake import MemoryStorage
from mux.testing.isolated_sdk import build_gemini_client
from pydantic import JsonValue

from .test_core import MESSAGE, SCOPE, THREAD, native
from .test_skill_deployment import OfflinePublisher
from .test_skill_upload import LARGE, Files, pins


def wire_bytes(value: Mapping[str, JsonValue]) -> bytes:
    return json.dumps(
        dict(value), ensure_ascii=False, separators=(",", ":"), allow_nan=False
    ).encode()


class Check:
    refuse: Literal["session", "request", "environment", "upload", "made"] | None = None
    refuse_request_number = 1

    def __init__(self, edge: Edge) -> None:
        self.edge = edge
        self.sessions: list[tuple[str, int, int, int]] = []
        self.objects: list[tuple[str, str, str]] = []
        self.made_entered = asyncio.Event()
        self.made_release: asyncio.Event | None = None
        self.requests: list[tuple[DispatchFacts, bytes]] = []
        # A self-hosted environment is made for no session, so without facts.
        self.environments: list[tuple[DispatchFacts | None, bytes]] = []
        self.uploads: list[tuple[DispatchFacts, str, str, bytes]] = []

    async def session(self, session_id: str) -> None:
        self.sessions.append(
            (session_id, len(self.edge.posts), len(self.edge.environments), len(self.edge.uploads))
        )
        if self.refuse == "session":
            raise ContainmentRefused(session_id, "session")

    async def made(
        self, kind: Literal["interaction", "environment"], provider_id: str, key_digest: str
    ) -> None:
        self.made_entered.set()
        if self.made_release is not None:
            await self.made_release.wait()
        self.objects.append((kind, provider_id, key_digest))
        if self.refuse == "made":
            raise ContainmentRefused(provider_id, kind)

    @staticmethod
    def facts() -> DispatchFacts:
        facts = dispatch_facts.get()
        assert facts is not None
        return facts

    async def request(self, final: Mapping[str, JsonValue]) -> None:
        self.requests.append((self.facts(), wire_bytes(final)))
        if self.refuse == "request" and len(self.requests) == self.refuse_request_number:
            raise ContainmentRefused(self.facts().session_id, "interaction")

    async def environment(self, config: Mapping[str, JsonValue]) -> None:
        self.environments.append((dispatch_facts.get(), wire_bytes(config)))
        if self.refuse == "environment":
            raise ContainmentRefused(self.facts().session_id, "environment")

    async def upload(self, environment_id: str, path: str, archive: bytes) -> None:
        self.uploads.append((self.facts(), environment_id, path, archive))
        if self.refuse == "upload":
            raise ContainmentRefused(self.facts().session_id, "archive")


# A first turn's reply also names the environment the interaction made for itself.
# Everything the provider made is reported before the interaction is judged.
MADE = [
    ("environment", "e1", "002566d0de0c598e"),
    ("interaction", "i1", "002566d0de0c598e"),
]


type Harness = tuple[Edge, Check, SDKTransport, MemoryStorage, MemoryStateStore]


@pytest.fixture
async def harness() -> AsyncIterator[Harness]:
    edge = Edge()
    check = Check(edge)
    with build_gemini_client(
        transport=httpx.MockTransport(edge.handle), api_key="dispatch-fixture-key"
    ) as client:
        async with client.aio:
            yield (
                edge,
                check,
                SDKTransport(client, dispatch_check=check),
                MemoryStorage(),
                MemoryStateStore(),
            )


@pytest.fixture
async def unchecked(harness: Harness) -> AsyncIterator[SDKTransport]:
    """Another process's transport to the same provider, made without a check."""
    with build_gemini_client(
        transport=httpx.MockTransport(harness[0].handle), api_key="dispatch-fixture-key"
    ) as client:
        async with client.aio:
            yield SDKTransport(client)


def driver(
    harness: Harness, *, transport: Transport | None = None, files: Files | None = None
) -> GeminiManagedAgents:
    _, _, sdk, storage, state = harness
    return GeminiManagedAgents(
        sdk if transport is None else transport,
        storage=storage,
        state_store=state,
        account_scope_id="project",
        skill_files=files,
    )


def session_spec(agent: Agent, *, allowed: Object | None = None) -> SessionSpec:
    return SessionSpec(
        agent=agent.ref,
        agent_revision=agent.revision,
        config_revision=1,
        extensions={
            SESSION_NAMESPACE: ExtensionConfig(
                namespace=SESSION_NAMESPACE,
                version=1,
                value={
                    "thread": THREAD.model_dump(mode="json"),
                    "binding_id": "binding",
                    **({CONTAINED_TOOLS: allowed} if allowed is not None else {}),
                },
            )
        },
    )


async def agent_for(ma: GeminiManagedAgents, *, tools: tuple[ToolSpec, ...] = ()) -> Agent:
    return await ma.agents.create(
        SCOPE,
        AgentSpec(name="agent", model=ModelRef(provider="gemini", id=FLASH_PRIMARY), tools=tools),
        key="agent",
    )


async def assert_failed(harness: Harness, key: str, session_id: str) -> None:
    _, _, _, storage, state = harness
    operation = await state.get_operation(SCOPE, key)
    assert operation is not None
    assert operation.operation.status == "failed"
    async with storage.read() as records:
        assert records.sessions[session_id].unknown_delivery is False
    assert dispatch_facts.get() is None


async def test_session_is_registered_before_preparation_and_can_refuse(harness: Harness) -> None:
    edge, check, _, _, _ = harness
    ma = driver(harness)
    spec = session_spec(await agent_for(ma), allowed={})
    check.refuse = "session"
    with pytest.raises(ContainmentRefused) as refused:
        await ma.sessions.create(SCOPE, spec, key="session")
    assert refused.value.before_dispatch is False  # Said of a request alone.
    assert check.sessions == [(refused.value.resource_id, 0, 0, 0)]
    assert edge.posts == edge.environments == edge.uploads == []
    check.refuse = None
    session = await ma.sessions.create(SCOPE, spec, key="session")
    replay = await ma.sessions.create(SCOPE, spec, key="session")
    assert replay.ref == session.ref
    assert check.sessions == [(refused.value.resource_id, 0, 0, 0), (session.ref.id, 0, 0, 0)]
    assert len(edge.environments) == 1
    assert check.objects == [("environment", "e1", "002566d0de0c598e")]


@pytest.mark.parametrize("kind", ["environment", "private-file", "interaction"])
async def test_made_error_surfaces_after_the_accepted_id_is_saved(
    harness: Harness, kind: Literal["environment", "private-file", "interaction"]
) -> None:
    edge, check, sdk, storage, state = harness
    accounting = Accounting()
    ma = driver(harness, transport=FlashTransport(sdk, accounting))
    agent = await agent_for(ma)
    check.refuse = "made"
    with pytest.raises(ContainmentRefused) as refused:
        if kind == "environment":
            await ma.sessions.create(SCOPE, session_spec(agent, allowed={}), key="session")
        elif kind == "private-file":
            session = await ma.sessions.create(SCOPE, session_spec(agent), key="session")
            await ma.sessions.place_file(SCOPE, session.ref, "private/local", b"private bytes")
        else:
            session = await ma.sessions.create(SCOPE, session_spec(agent), key="session")
            edge.responses.append(native())
            await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert refused.value.before_dispatch is False
    async with storage.read() as records:
        (record,) = records.sessions.values()
    if kind in ("environment", "private-file"):
        assert record.environment_id == "e1"
        assert check.objects == [("environment", "e1", "002566d0de0c598e")]
        assert edge.uploads == []
    else:
        assert record.current == "i1"
        assert record.unknown_delivery is False
        operation = await state.get_operation(SCOPE, "send")
        assert operation is not None and operation.operation.status == "accepted"
        assert check.objects == MADE
        assert [(receipt.outcome, receipt.sent) for receipt in accounting.receipts] == [
            ("accepted", True)
        ]


@pytest.mark.parametrize("kind", ["environment", "interaction"])
async def test_made_finishes_when_cancelled_after_the_edge_returns(
    harness: Harness, kind: Literal["environment", "interaction"]
) -> None:
    edge, check, _, storage, _ = harness
    ma = driver(harness)
    agent = await agent_for(ma)
    check.made_release = asyncio.Event()

    async def create() -> None:
        if kind == "environment":
            await ma.sessions.create(SCOPE, session_spec(agent, allowed={}), key="session")
        else:
            session = await ma.sessions.create(SCOPE, session_spec(agent), key="session")
            edge.responses.append(native())
            await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")

    operation = asyncio.create_task(create())
    entered = asyncio.create_task(check.made_entered.wait())
    try:
        finished, _ = await asyncio.wait((operation, entered), return_when=asyncio.FIRST_COMPLETED)
        assert entered in finished, "the provider reply must reach made"
        assert len(edge.posts) + len(edge.environments) == 1
        operation.cancel()
        check.made_release.set()
        with pytest.raises(asyncio.CancelledError):
            await operation
    finally:
        check.made_release.set()
        entered.cancel()
        if not operation.done():
            operation.cancel()
        await asyncio.gather(entered, operation, return_exceptions=True)
    async with storage.read() as records:
        (record,) = records.sessions.values()
    if kind == "environment":
        assert check.objects == [("environment", "e1", "002566d0de0c598e")]
        assert record.environment_id == "e1"
    else:
        assert check.objects == MADE
        assert record.current == "i1"


@pytest.mark.parametrize("change", ["turn", "environment"])
async def test_skill_preparation_uses_facts_from_after_archive_read(
    harness: Harness, change: Literal["turn", "environment"]
) -> None:
    edge, check, _, storage, _ = harness

    class FilesChangingSession(Files):
        async def __call__(self, scope: Scope, skill: SkillRef) -> SkillUpload:
            async with storage.transaction() as records:
                (record,) = records.sessions.values()
                if change == "turn":
                    record.current = "i9"
                else:
                    record.environment_id = "e9"
            return await super().__call__(scope, skill)

    ma = driver(harness, files=FilesChangingSession(LARGE))
    (pin,) = await pins(ma, LARGE)
    spec = session_spec(await agent_for(ma)).model_copy(update={"skills": (pin,)})
    check.refuse = "environment" if change == "turn" else "upload"
    with pytest.raises(ContainmentRefused):
        await ma.sessions.create(SCOPE, spec, key="session")
    async with storage.read() as records:
        (session_id,) = records.sessions
    # Another create made the environment meanwhile: nothing is posted for this one.
    assert [facts for facts, _ in check.environments] == (
        [DispatchFacts(session_id, None, "i9")] if change == "turn" else []
    )
    assert [(facts, id_) for facts, id_, _, _ in check.uploads] == (
        [] if change == "turn" else [(DispatchFacts(session_id, "e9", None, pin), "e9")]
    )
    assert edge.environments == edge.uploads == []


class InterruptedStorage(MemoryStorage):
    """Lets `interrupt` finish, or fail, just before the first lock asked for once `due`."""

    due: Callable[[], bool] | None = None
    interrupt: Callable[[], Awaitable[object]]

    @asynccontextmanager
    async def transaction(
        self, keys: Keys = ALL, *, after_dispatch: bool = False
    ) -> AsyncIterator[Records]:
        if self.due is not None and self.due():
            self.due = None
            await self.interrupt()
        async with super().transaction(keys, after_dispatch=after_dispatch) as records:
            yield records

    def saved_environment(self) -> bool:
        return any(r.environment_id is not None for r in self._records.sessions.values())


async def test_a_private_file_upload_sees_the_turn_that_ran_before_it(harness: Harness) -> None:
    edge, check, sdk, _, state = harness
    storage = InterruptedStorage()
    ma = GeminiManagedAgents(sdk, storage=storage, state_store=state, account_scope_id="project")
    spec = session_spec(await agent_for(ma), allowed={})
    session = await ma.sessions.create(SCOPE, spec, key="session")
    edge.responses.append(native())
    storage.interrupt = lambda: ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    storage.due = iter([False, True]).__next__  # between `place_file`'s two transactions
    assert await ma.sessions.place_file(SCOPE, session.ref, "private/local", b"private bytes")
    assert storage.due is None
    assert [(facts, id_) for facts, id_, _, _ in check.uploads] == [
        (DispatchFacts(session.ref.id, "e1", "i1"), "e1")
    ]
    assert len(edge.posts) == len(edge.uploads) == 1


@pytest.mark.parametrize("change", ["turn", "environment"])
async def test_a_skill_upload_sees_the_session_as_it_is_now(
    harness: Harness, change: Literal["turn", "environment"]
) -> None:
    edge, check, sdk, _, state = harness
    storage = InterruptedStorage()
    ma = GeminiManagedAgents(
        sdk,
        storage=storage,
        state_store=state,
        account_scope_id="project",
        skill_files=Files(LARGE),
    )
    (pin,) = await pins(ma, LARGE)
    spec = session_spec(await agent_for(ma)).model_copy(update={"skills": (pin,)})

    async def interrupt() -> None:
        async with storage.transaction() as records:
            (record,) = records.sessions.values()
            if change == "turn":
                record.current = "i9"
            else:
                record.environment_id = "e9"

    storage.interrupt, storage.due = interrupt, storage.saved_environment
    check.refuse = "upload"
    with pytest.raises(ContainmentRefused):
        await ma.sessions.create(SCOPE, spec, key="session")
    async with storage.read() as records:
        (session_id,) = records.sessions
    assert [(facts, id_) for facts, id_, _, _ in check.uploads] == [
        (DispatchFacts(session_id, "e1", "i9", pin), "e1")
        if change == "turn"
        else (DispatchFacts(session_id, "e9", None, pin), "e9")
    ]
    assert len(edge.environments) == 1
    assert edge.uploads == []


async def test_made_runs_when_cancelled_after_acceptance_before_sdk_returns(
    harness: Harness,
) -> None:
    edge, check, _, storage, _ = harness
    edge.deliver_response = asyncio.Event()
    ma = driver(harness)
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    edge.responses.append(native())
    sending = asyncio.create_task(ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send"))
    answered = asyncio.create_task(edge.answered.wait())
    try:
        finished, _ = await asyncio.wait((sending, answered), return_when=asyncio.FIRST_COMPLETED)
        assert answered in finished, "the provider must accept the request"
        assert check.objects == []
        sending.cancel()
        edge.deliver_response.set()
        with pytest.raises(asyncio.CancelledError):
            await sending
    finally:
        edge.deliver_response.set()
        answered.cancel()
        if not sending.done():
            sending.cancel()
        await asyncio.gather(sending, answered, return_exceptions=True)
    assert check.objects == MADE
    async with storage.read() as records:
        assert records.sessions[session.ref.id].current == "i1"


async def test_refused_interaction_never_leaves_and_clears_uncertainty(
    harness: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    edge, check, _, _, _ = harness
    check.refuse = "request"
    ma = driver(harness)
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    with pytest.raises(ContainmentRefused) as refused:
        await ma.events.send(
            SCOPE,
            session.ref,
            (UserMessage(content=(TextPart(text="private argument"),)),),
            key="send",
        )
    assert refused.value.resource_id == session.ref.id
    assert refused.value.before_dispatch is True
    assert "private argument" not in str(refused.value)
    assert "private argument" not in caplog.text
    assert edge.posts == []
    assert [facts for facts, _ in check.requests] == [DispatchFacts(session.ref.id, None, None)]
    await assert_failed(harness, "send", session.ref.id)


@pytest.mark.parametrize("refuse", ["environment", "upload"])
async def test_skill_preparation_refusal_never_leaves_out_a_skill(
    harness: Harness, refuse: Literal["environment", "upload"]
) -> None:
    edge, check, _, storage, _ = harness
    check.refuse = refuse
    ma = driver(harness, files=Files(LARGE))
    (pin,) = await pins(ma, LARGE)
    spec = session_spec(await agent_for(ma)).model_copy(update={"skills": (pin,)})
    with pytest.raises(ContainmentRefused):
        await ma.sessions.create(SCOPE, spec, key="session")
    async with storage.read() as records:
        (record,) = records.sessions.values()
    assert record.left_out == ()
    assert record.uploading == (pin.id,)
    assert edge.posts == []
    assert edge.uploads == []
    assert [facts for facts, _ in check.environments] == [
        DispatchFacts(record.session.ref.id, None, None)
    ]
    if refuse == "environment":
        assert edge.environments == []
        assert check.uploads == []
        assert record.environment_id is None
    else:
        assert edge.environments == [check.environments[0][1]]
        assert record.environment_id == "e1"
        assert [(facts, env, path) for facts, env, path, _ in check.uploads] == [
            (
                DispatchFacts(record.session.ref.id, "e1", None, pin),
                "e1",
                f".agents/skills/{pin.id}",
            )
        ]
    assert dispatch_facts.get() is None


async def test_private_file_checks_match_environment_and_archive_bytes(harness: Harness) -> None:
    edge, check, _, _, _ = harness
    ma = driver(harness)
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    check.refuse = "environment"
    with pytest.raises(ContainmentRefused):
        await ma.sessions.place_file(SCOPE, session.ref, "private/local", b"private bytes")
    assert edge.environments == []
    check.refuse = "upload"
    with pytest.raises(ContainmentRefused):
        await ma.sessions.place_file(SCOPE, session.ref, "private/local", b"private bytes")
    assert edge.uploads == []
    check.refuse = None
    assert await ma.sessions.place_file(SCOPE, session.ref, "private/local", b"private bytes")
    assert edge.environments == [check.environments[1][1]]
    assert edge.uploads == [check.uploads[1][3]]
    assert [facts for facts, _ in check.environments] == [
        DispatchFacts(session.ref.id, None, None)
    ] * 2
    assert [(facts, environment, path) for facts, environment, path, _ in check.uploads] == [
        (DispatchFacts(session.ref.id, "e1", None), "e1", "private"),
        (DispatchFacts(session.ref.id, "e1", None), "e1", "private"),
    ]
    assert dispatch_facts.get() is None


@pytest.mark.parametrize("refuse_fallback", [False, True])
async def test_fallback_is_checked_with_its_rewritten_model(
    harness: Harness, refuse_fallback: bool, caplog: pytest.LogCaptureFixture
) -> None:
    edge, check, sdk, _, _ = harness
    accounting = Accounting()
    ma = driver(harness, transport=FlashTransport(sdk, accounting))
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    edge.responses.append(503)
    if refuse_fallback:
        check.refuse = "request"
        check.refuse_request_number = 2
        receipt = await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
        assert receipt.status == "outcome_unknown"
        assert len(edge.posts) == 1
        assert [(r.attempt, r.outcome, r.sent, r.http_status) for r in accounting.receipts] == [
            (1, "refused", True, 503),
            (2, "refused", False, None),
        ]
        assert [model.id for model in accounting.held] == [
            "gemini-3.8-flash",
            "gemini-flash-latest",
        ]
        assert "gemini_fallback_dispatch_refused attempt=2" in caplog.text
    else:
        edge.responses.append(native())
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
        assert len(edge.posts) == 2
        assert [(r.outcome, r.sent) for r in accounting.receipts] == [
            ("refused", True),
            ("accepted", True),
        ]
    if refuse_fallback:
        assert check.objects == []
    else:
        assert check.objects == MADE
    assert edge.posts == [body for _, body in check.requests][: len(edge.posts)]
    assert [json.loads(body)["agent_config"]["model"] for _, body in check.requests] == [
        "gemini-3.8-flash",
        "gemini-flash-latest",
    ]
    assert [facts for facts, _ in check.requests] == [DispatchFacts(session.ref.id, None, None)] * 2


async def test_refused_fallback_returns_the_provider_503(harness: Harness) -> None:
    edge, check, sdk, _, _ = harness
    accounting = Accounting()
    check.refuse = "request"
    check.refuse_request_number = 2
    edge.responses.append(503)
    with dispatching(DispatchFacts("session", None, None)), pytest.raises(ProviderError) as error:
        await FlashTransport(sdk, accounting).create(direct_request())
    assert (error.value.category, error.value.native_code, error.value.retryable) == (
        "overloaded",
        "503",
        True,
    )
    assert len(edge.posts) == 1
    assert [(r.attempt, r.outcome, r.sent, r.http_status) for r in accounting.receipts] == [
        (1, "refused", True, 503),
        (2, "refused", False, None),
    ]
    assert [model.id for model in accounting.held] == ["gemini-3.8-flash", "gemini-flash-latest"]


def direct_request() -> Object:
    return {"agent": "agent", "agent_config": {"type": "antigravity", "model": FLASH_PRIMARY}}


async def test_standalone_made_refusal_reaches_caller_after_accepted_receipt(
    harness: Harness,
) -> None:
    edge, check, sdk, _, _ = harness

    class OrderedAccounting(Accounting):
        async def after_attempt(self, *, receipt: FlashAttempt) -> None:
            assert check.objects == MADE
            await super().after_attempt(receipt=receipt)

    accounting = OrderedAccounting()
    check.refuse = "made"
    edge.responses.append(native())
    token = dispatch_facts.set(DispatchFacts("session", None, None))
    try:
        with pytest.raises(ContainmentRefused) as refused:
            await FlashTransport(sdk, accounting).create(direct_request())
    finally:
        dispatch_facts.reset(token)
    assert refused.value.resource_id == "e1"
    assert refused.value.before_dispatch is False
    assert len(edge.posts) == 1
    assert check.objects == MADE
    assert [(r.outcome, r.interaction_id, r.sent) for r in accounting.receipts] == [
        ("accepted", "i1", True)
    ]


def undecodable(status: str = "completed") -> Object:
    """A reply the protected decoder refuses: a transform in an unexpected position."""
    return native(status=status, network={"transform": {"Authorization": "fixture"}})


@asynccontextmanager
async def protected(edge: Edge, check: DispatchCheck | None) -> AsyncIterator[SDKTransport]:
    with build_gemini_client(
        transport=httpx.MockTransport(edge.handle), api_key="dispatch-fixture-key"
    ) as client:
        async with client.aio:
            yield SDKTransport(
                client,
                protect_storage_credentials=True,
                storage_tokens={
                    RedactedCredential(t) for t in ("storage-fixture-token", LONG_TOKENS[0])
                },
                mcp_tokens={RedactedCredential(t) for t in ("mcp-fixture-token", LONG_TOKENS[1])},
                dispatch_check=check,
            )


async def test_a_reply_that_fails_to_decode_after_made_keeps_its_acceptance(
    harness: Harness,
) -> None:
    edge, check, _, storage, state = harness
    accounting = Accounting()
    edge.responses.append(undecodable())
    async with protected(edge, check) as sdk:
        ma = driver(harness, transport=FlashTransport(sdk, accounting))
        session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
        with pytest.raises(ProviderError) as error:
            await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
        repeated = await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert (error.value.category, error.value.native_code) == ("permission", "gcs_transform_echo")
    assert check.objects == MADE
    operation = await state.get_operation(SCOPE, "send")
    assert operation is not None and operation.operation.status == "accepted"
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert record.current == record.root == "i1"
    assert record.unknown_delivery is False
    receipt = record.sends["send"][2]
    assert (receipt.status, receipt.input_ids, receipt.turn_id) == ("queued", ("i1",), "i1")
    assert repeated == receipt
    assert [(r.attempt, r.outcome, r.interaction_id, r.sent) for r in accounting.receipts] == [
        (1, "accepted", "i1", True)
    ]
    assert len(edge.posts) == 1


MALFORMED = (ProviderError, "provider error: upstream (malformed_interaction)")
#: Seven days later, when its workspace would expire, is past the last date there is.
LAST_DAYS: Object = {"updated": "9999-12-30T00:00:00Z"}


@pytest.mark.parametrize(
    ("defect", "raised"),
    [
        ({"status": ""}, MALFORMED),
        ({"usage": {"total_input_tokens": "x"}}, MALFORMED),
        ({"steps": 7}, MALFORMED),
        (LAST_DAYS, (OverflowError, "date value out of range")),
    ],
    ids=["status", "usage", "steps", "overflow"],
)
async def test_a_defect_after_the_id_never_loses_the_acceptance(
    harness: Harness, defect: Object, raised: tuple[type[Exception], str]
) -> None:
    edge, check, sdk, storage, state = harness
    accounting = Accounting()
    ma = driver(harness, transport=FlashTransport(sdk, accounting))
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    edge.responses.append({**native(), **defect})
    with pytest.raises(raised[0]) as error:
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert str(error.value) == raised[1]
    if isinstance(error.value, ProviderError):
        assert error.value.retryable is False
    assert check.objects == MADE
    operation = await state.get_operation(SCOPE, "send")
    assert operation is not None and operation.operation.status == "accepted"
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert (record.current, record.root, record.unknown_delivery) == ("i1", "i1", False)
    assert (record.session.state, record.session.active_root_turn) == ("running", "i1")
    assert record.session.binding.native_refs["interaction"] == "i1"
    assert [e.type for e in record.events.values()] == ["user.message"]
    assert [(r.attempt, r.outcome, r.interaction_id, r.sent) for r in accounting.receipts] == [
        (1, "accepted", "i1", True)
    ]
    receipt = await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert receipt == record.sends["send"][2]
    assert (receipt.status, receipt.input_ids, receipt.turn_id) == ("queued", ("i1",), "i1")
    assert len(edge.posts) == 1
    edge.reads["i1"] = native()
    snapshot = await ma.events.reconcile(SCOPE, session.ref)
    assert (snapshot.state, snapshot.active_root_turn) == ("idle", None)


class WatchedStorage(MemoryStorage):
    """Says when a writer asks for the lock, and keeps each state a writer saved."""

    def __init__(self) -> None:
        super().__init__()
        self.asked = asyncio.Event()
        self.saved: list[str] = []

    @asynccontextmanager
    async def transaction(
        self, keys: Keys = ALL, *, after_dispatch: bool = False
    ) -> AsyncIterator[Records]:
        self.asked.set()
        async with super().transaction(keys, after_dispatch=after_dispatch) as records:
            yield records
        self.saved += [record.session.state for record in self._records.sessions.values()]


class HeldStateStore(MemoryStateStore):
    """Holds the first acceptance after it is written, before the session is saved."""

    def __init__(self) -> None:
        super().__init__()
        self.accepted, self.release = asyncio.Event(), asyncio.Event()

    async def advance_operation(
        self,
        scope: Scope,
        key: str,
        status: OperationStatus,
        *,
        now: datetime,
        fence: Lease | None,
        resource: ResourceRef | None = None,
        result: Mapping[str, JsonValue] | None = None,
        expected_status: OperationStatus | None = None,
        expected_updated_at: datetime | None = None,
    ) -> OperationRecord:
        advanced = await super().advance_operation(
            scope,
            key,
            status,
            now=now,
            fence=fence,
            resource=resource,
            result=result,
            expected_status=expected_status,
            expected_updated_at=expected_updated_at,
        )
        if status == "accepted" and not self.accepted.is_set():
            self.accepted.set()
            await self.release.wait()
        return advanced


async def test_a_retry_waiting_on_a_defective_acceptance_is_never_overwritten(
    harness: Harness,
) -> None:
    edge, _, sdk, _, _ = harness
    storage, state = WatchedStorage(), HeldStateStore()
    ma = GeminiManagedAgents(sdk, storage=storage, state_store=state, account_scope_id="project")
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    edge.responses.append(native(usage={"total_input_tokens": "x"}))
    first = asyncio.create_task(ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send"))
    held = asyncio.create_task(state.accepted.wait())
    tasks: list[asyncio.Task[Any]] = [first, held]
    try:
        await asyncio.wait((first, held), return_when=asyncio.FIRST_COMPLETED)
        assert state.accepted.is_set()
        # The provider finishes the run while the first sender still holds the session lock.
        edge.reads["i1"] = native()
        storage.asked.clear()
        storage.saved.clear()
        retry = asyncio.create_task(ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send"))
        tasks.append(retry)
        await storage.asked.wait()
        assert not retry.done()
        state.release.set()
        with pytest.raises(ProviderError):
            await first
        receipt = await retry
    finally:
        state.release.set()
        for task in tasks:
            task.cancel()
        await asyncio.wait(tasks)
    assert (receipt.status, receipt.turn_id) == ("queued", "i1")
    # The defective acceptance and the retry that waited for it: no finished turn before either.
    assert storage.saved == ["running", "running"]
    snapshot = await ma.events.reconcile(SCOPE, session.ref)
    assert snapshot.state == "idle"
    assert storage.saved == ["running", "running", "idle"]
    assert len(edge.posts) == 1


@pytest.mark.parametrize("raises", [False, True])
async def test_a_failing_model_lookup_never_loses_the_acceptance(
    harness: Harness, raises: bool
) -> None:
    edge, check, sdk, storage, state = harness
    asked: list[str] = []

    def lookup(interaction: str) -> ModelRef | None:
        asked.append(interaction)
        if raises:
            raise LookupError("model store is down")
        return None

    ma = GeminiManagedAgents(
        sdk,
        storage=storage,
        state_store=state,
        account_scope_id="project",
        model_for_interaction=lookup,
    )
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    edge.responses.append(native())
    with pytest.raises(LookupError if raises else ProviderError) as error:
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert str(error.value) == (
        "model store is down" if raises else "provider error: upstream (unknown_selected_model)"
    )
    assert asked == ["i1"]
    assert check.objects == MADE
    assert len(edge.posts) == 1
    operation = await state.get_operation(SCOPE, "send")
    assert operation is not None and operation.operation.status == "accepted"
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert (record.current, record.unknown_delivery) == ("i1", False)
    assert record.session.state == "running"
    # The model the accepted request named, whatever the host could say of it.
    assert {k: v.id for k, v in record.interaction_models.items()} == {"i1": "gemini-3.8-flash"}


@pytest.mark.parametrize("lookup", ["raises", "unknown", "absent"])
async def test_a_fallbacks_usage_keeps_the_model_that_accepted_it(
    harness: Harness, lookup: Literal["raises", "unknown", "absent"]
) -> None:
    edge, _, sdk, storage, state = harness
    accounting = Accounting()

    def failing(interaction: str) -> ModelRef | None:
        if lookup == "raises":
            raise LookupError("model store is down")
        return None

    ma = GeminiManagedAgents(
        FlashTransport(sdk, accounting),
        storage=storage,
        state_store=state,
        account_scope_id="project",
        model_for_interaction=None if lookup == "absent" else failing,
    )
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    edge.responses.extend([503, native(status="in_progress", usage={})])
    if lookup == "absent":
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    else:
        with pytest.raises(LookupError if lookup == "raises" else ProviderError):
            await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    edge.reads["i1"] = native()
    assert (await ma.events.reconcile(SCOPE, session.ref)).state == "idle"
    usage = await ma.usage.list(SCOPE, session.ref, page=PageRequest())
    # The host has no price for this moving alias, and must be told that it ran.
    assert {o.model.id for o in usage.data if o.model is not None} == {"gemini-flash-latest"}
    assert (usage.data[-1].input_tokens, usage.data[-1].output_tokens) == (10, 23)
    assert [(a.model.id, a.outcome) for a in accounting.receipts] == [
        ("gemini-3.8-flash", "refused"),
        ("gemini-flash-latest", "accepted"),
    ]


@pytest.mark.parametrize("contained", [True, False])
async def test_a_first_reply_without_a_time_is_still_a_running_turn(
    harness: Harness, contained: bool
) -> None:
    edge, _, _, storage, _ = harness
    ma = driver(harness)
    spec = session_spec(await agent_for(ma), allowed={} if contained else None)
    session = await ma.sessions.create(SCOPE, spec, key="session")
    reply = {
        k: v for k, v in native(status="in_progress").items() if k not in ("created", "updated")
    }
    edge.responses.append(reply)
    assert (await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")).status == "queued"
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert (record.current, record.environment_id) == ("i1", "e1")
    assert (record.session.state, record.session.active_root_turn) == ("running", "i1")
    # Observed, not discarded as a finished turn reopened.
    assert [e.type for e in record.events.values()] == [
        "user.message",
        "usage.observed",
        "session.status_running",
    ]
    with pytest.raises(UnsupportedCapability) as refused:
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="second")
    assert refused.value.missing == ("steer",)
    receipt = await ma.events.cancel(SCOPE, session.ref, turn_id="i1", key="cancel")
    assert (receipt.status, edge.cancels) == ("requested", ["i1"])
    assert len(edge.posts) == 1


async def test_an_acceptance_alone_and_an_observed_one_differ_only_by_the_observation(
    harness: Harness,
) -> None:
    edge, check, _, storage, _ = harness
    ma = driver(harness)
    agent = await agent_for(ma)
    written: dict[str, set[str]] = {}
    for case in ("observed", "alone"):
        spec = session_spec(agent, allowed={})
        session = await ma.sessions.create(SCOPE, spec, key=case)
        async with storage.read() as records:
            before = deepcopy(records.sessions[session.ref.id])
        edge.responses.append(native(status="in_progress"))
        if case == "alone":
            check.refuse = "made"
            with pytest.raises(ContainmentRefused):
                await ma.events.send(SCOPE, session.ref, (MESSAGE,), key=case + "-send")
        else:
            await ma.events.send(SCOPE, session.ref, (MESSAGE,), key=case + "-send")
        async with storage.read() as records:
            after = records.sessions[session.ref.id]
        written[case] = {
            f.name for f in fields(after) if getattr(after, f.name) != getattr(before, f.name)
        }
        assert (after.session.state, after.session.active_root_turn) == ("running", "i1")
        refs = after.session.binding.native_refs
        assert (refs["interaction"], refs["environment"]) == ("i1", "e1")
    assert written["alone"] == {
        "current",
        "root",
        "interactions",
        "interaction_models",
        "events",
        "sends",
        "session",
    }
    assert written["observed"] - written["alone"] == {
        "native_updated",
        "observations",
        "observation_history",
        "workspace_expires_at",
    }
    assert written["alone"] <= written["observed"]


@pytest.mark.parametrize(
    ("defect", "status"),
    [
        ({"status": ""}, "sent"),
        ({"usage": {"total_input_tokens": "x"}}, "accepted"),
        ({"steps": 7}, "accepted"),
    ],
    ids=["status", "usage", "steps"],
)
async def test_without_a_check_a_defect_after_the_id_is_unchanged(
    harness: Harness, defect: Object, status: str
) -> None:
    edge, _, _, storage, state = harness
    async with protected(edge, None) as sdk:
        ma = driver(harness, transport=sdk)
        session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
        edge.responses.append({**native(), **defect})
        with pytest.raises(ProviderError) as error:
            await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert error.value.native_code == "malformed_interaction"
    operation = await state.get_operation(SCOPE, "send")
    assert operation is not None and operation.operation.status == status
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert (record.current, record.unknown_delivery) == (None, True)
    assert (record.session.state, len(record.events)) == ("idle", 0)
    assert len(edge.posts) == 1


class FailingAccounting(Accounting):
    async def after_attempt(self, *, receipt: FlashAttempt) -> None:
        assert (receipt.outcome, receipt.interaction_id) == ("accepted", "i1")
        raise RuntimeError("receipt store is down")


@pytest.mark.parametrize(
    ("status", "state_after"), [("completed", "idle"), ("in_progress", "running")]
)
async def test_an_accounting_failure_after_a_create_never_loses_the_acceptance(
    harness: Harness, caplog: pytest.LogCaptureFixture, status: str, state_after: str
) -> None:
    edge, check, sdk, storage, state = harness
    accounting = FailingAccounting()
    ma = driver(harness, transport=FlashTransport(sdk, accounting))
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    edge.responses.append(native(status=status))
    with pytest.raises(RuntimeError, match="^receipt store is down$"):
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert check.objects == MADE
    operation = await state.get_operation(SCOPE, "send")
    assert operation is not None and operation.operation.status == "accepted"
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert (record.current, record.unknown_delivery) == ("i1", False)
    # The reply itself was sound, so it is observed as usual.
    assert (record.session.state, record.environment_id) == (state_after, "e1")
    assert [model.id for model in accounting.held] == ["gemini-3.8-flash"]
    assert accounting.receipts == []
    assert "gemini_attempt_receipt_failed attempt=1 outcome=accepted" in caplog.text
    repeated = await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert repeated == record.sends["send"][2]
    assert len(edge.posts) == 1
    edge.responses.append(native("i2"))
    ma = driver(harness, transport=FlashTransport(sdk, Accounting()))
    if status == "in_progress":
        with pytest.raises(UnsupportedCapability) as blocked:
            await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="second")
        assert blocked.value.missing == ("steer",)
    else:
        second = await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="second")
        assert (second.status, second.turn_id) == ("queued", "i2")
    assert len(edge.posts) == (1 if status == "in_progress" else 2)


class WaitingAccounting(Accounting):
    def __init__(self) -> None:
        super().__init__()
        self.waiting = asyncio.Event()

    async def after_attempt(self, *, receipt: FlashAttempt) -> None:
        assert (receipt.outcome, receipt.interaction_id) == ("accepted", "i1")
        self.waiting.set()
        await asyncio.Event().wait()


@pytest.mark.parametrize("checked", [True, False])
@pytest.mark.parametrize("refused", [False, True])
async def test_a_cancel_during_accounting_keeps_only_a_checked_acceptance(
    harness: Harness, checked: bool, refused: bool
) -> None:
    edge, check, _, storage, state = harness
    accounting = WaitingAccounting()
    if refused:
        check.refuse = "made"
    async with protected(edge, check if checked else None) as sdk:
        ma = driver(harness, transport=FlashTransport(sdk, accounting))
        session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
        edge.responses.append(native())
        sending = asyncio.create_task(ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send"))
        waiting = asyncio.create_task(accounting.waiting.wait())
        await asyncio.wait((sending, waiting), return_when=asyncio.FIRST_COMPLETED)
        assert waiting.done()
        sending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await sending
    assert sending.cancelled()
    operation = await state.get_operation(SCOPE, "send")
    assert operation is not None
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    if checked:
        assert operation.operation.status == "accepted"
        assert (record.current, record.unknown_delivery) == ("i1", False)
        # A refused `made` left only the id; a sound reply was observed as usual.
        assert record.session.state == ("running" if refused else "idle")
    else:
        assert operation.operation.status == "sent"
        assert (record.current, record.unknown_delivery) == (None, True)
        assert record.session.state == "idle"
    assert [model.id for model in accounting.held] == ["gemini-3.8-flash"]
    assert accounting.receipts == []
    assert len(edge.posts) == 1


@pytest.mark.parametrize("checked", [True, False])
@pytest.mark.parametrize("failure", ["cancel", "accounting"])
async def test_an_exception_the_caller_is_handling_changes_no_checked_acceptance(
    harness: Harness, failure: Literal["cancel", "accounting"], checked: bool
) -> None:
    edge, check, _, storage, state = harness
    waiting = WaitingAccounting()
    accounting = waiting if failure == "cancel" else FailingAccounting()
    async with protected(edge, check if checked else None) as sdk:
        ma = driver(harness, transport=FlashTransport(sdk, accounting))
        session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
        edge.responses.append(native())

        async def send() -> str:
            try:
                raise LookupError("caller")
            except LookupError:
                return (await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")).status

        sending = asyncio.create_task(send())
        if failure == "cancel":
            entered = asyncio.create_task(waiting.waiting.wait())
            await asyncio.wait((sending, entered), return_when=asyncio.FIRST_COMPLETED)
            assert entered.done()
            sending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await sending
        elif checked:
            with pytest.raises(RuntimeError, match="^receipt store is down$"):
                await sending
        else:
            # The caller's exception hides the accounting error: the send succeeds.
            assert await sending == "queued"
    operation = await state.get_operation(SCOPE, "send")
    assert operation is not None
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    if failure == "cancel" and not checked:
        assert operation.operation.status == "sent"
        assert (record.current, record.unknown_delivery) == (None, True)
    else:
        assert operation.operation.status == "accepted"
        assert (record.current, record.unknown_delivery) == ("i1", False)
    assert record.session.state == "idle"
    assert [model.id for model in accounting.held] == ["gemini-3.8-flash"]
    assert accounting.receipts == []
    assert len(edge.posts) == 1


class RecordStorage(MemoryStorage):
    """Whether each save after a dispatch kept the very record its transaction loaded."""

    def __init__(self) -> None:
        super().__init__()
        self.kept: list[bool] = []

    @asynccontextmanager
    async def transaction(
        self, keys: Keys = ALL, *, after_dispatch: bool = False
    ) -> AsyncIterator[Records]:
        async with super().transaction(keys, after_dispatch=after_dispatch) as records:
            if not after_dispatch:
                yield records
                return
            (id_,) = (id_ for kind, id_ in keys.lock if kind == "session")
            loaded = records.sessions[id_]
            yield records
            self.kept.append(records.sessions[id_] is loaded)


@pytest.mark.parametrize("checked", [True, False])
async def test_only_a_checked_send_observes_on_a_copy(harness: Harness, checked: bool) -> None:
    edge, check, _, _, state = harness
    storage = RecordStorage()
    async with protected(edge, check if checked else None) as sdk:
        ma = GeminiManagedAgents(
            sdk, storage=storage, state_store=state, account_scope_id="project"
        )
        session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
        edge.responses.append(native())
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    # A checked send knows the model, and saves it before the receipt.
    assert storage.kept == ([True, False] if checked else [True])
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert (record.current, record.session.state) == ("i1", "idle")


@pytest.mark.parametrize(
    ("failure", "raised", "status"),
    [("overflow", OverflowError, "accepted"), ("accounting", RuntimeError, "sent")],
)
async def test_without_a_check_an_overflow_or_accounting_failure_is_unchanged(
    harness: Harness, failure: str, raised: type[Exception], status: str
) -> None:
    edge, _, _, storage, state = harness
    async with protected(edge, None) as sdk:
        accounting = FailingAccounting() if failure == "accounting" else Accounting()
        ma = driver(harness, transport=FlashTransport(sdk, accounting))
        session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
        edge.responses.append(native() if failure == "accounting" else {**native(), **LAST_DAYS})
        with pytest.raises(raised):
            await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    operation = await state.get_operation(SCOPE, "send")
    assert operation is not None and operation.operation.status == status
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert (record.current, record.unknown_delivery) == (None, True)
    assert (record.session.state, len(record.events)) == ("idle", 0)
    assert len(edge.posts) == 1


async def test_an_unsafe_id_is_never_recorded_by_a_read(
    harness: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    edge, check, _, storage, _ = harness
    ma = driver(harness)
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    unsafe = "id-dispatch-fixture-key"
    edge.responses.append(native(status="in_progress", environment_id=unsafe))
    with pytest.raises(ProviderError):
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")

    async def refused_read() -> None:
        for read in (ma.events.reconcile, ma.sessions.retrieve):
            with pytest.raises(ProviderError) as error:
                await read(SCOPE, session.ref)
            assert (error.value.category, error.value.retryable, error.value.native_code) == (
                "upstream",
                False,
                "unsafe_identity",
            )
            assert "dispatch-fixture-key" not in str(error.value)
        async with storage.read() as records:
            record = records.sessions[session.ref.id]
        assert (record.current, record.environment_id) == ("i1", None)
        assert record.session.state == "running"

    await refused_read()
    # The run stays cancellable: the provider is asked although its reply names the same id.
    receipt = await ma.events.cancel(SCOPE, session.ref, turn_id="i1", key="cancel")
    assert receipt.status == "requested"
    assert edge.cancels == ["i1"]
    await refused_read()
    assert "dispatch-fixture-key" not in caplog.text
    edge.reads["i1"] = native(status="cancelled")
    snapshot = await ma.events.reconcile(SCOPE, session.ref)
    assert (snapshot.state, snapshot.active_root_turn) == ("idle", None)
    async with storage.read() as records:
        assert records.sessions[session.ref.id].environment_id == "e1"
    assert check.objects == MADE[1:]


@pytest.mark.parametrize("checked", [True, False])
@pytest.mark.parametrize("field", ["id", "environment_id"])
async def test_a_read_refuses_an_unsafe_id_only_with_a_check(
    harness: Harness, checked: bool, field: str
) -> None:
    edge, check, _, _, _ = harness
    unsafe = "id-dispatch-fixture-key"
    edge.reads["i1"] = {**native(), field: unsafe}
    async with protected(edge, check if checked else None) as sdk:
        if not checked:
            assert (await sdk.get("i1"))[field] == unsafe
            return
        with pytest.raises(ProviderError) as error:
            await sdk.get("i1")
    assert error.value.native_code == "unsafe_identity"


@pytest.mark.parametrize(
    ("reply", "code"),
    [
        ({"id": "id-dispatch-fixture-key"}, "unsafe_identity"),
        ({}, "malformed_environment"),
        (b"[" * 200_000, "malformed_environment"),
    ],
    ids=["unsafe", "missing", "too-deep"],
)
@pytest.mark.parametrize("path", ["skill", "private-file"])
async def test_an_unusable_environment_reply_stops_preparation(
    harness: Harness, path: Literal["skill", "private-file"], reply: Object | bytes, code: str
) -> None:
    edge, check, _, storage, _ = harness
    ma = driver(harness, files=Files(LARGE))
    (pin,) = await pins(ma, LARGE)
    spec = session_spec(await agent_for(ma))
    if path == "skill":
        spec = spec.model_copy(update={"skills": (pin,)})
    edge.environment = reply
    with pytest.raises(ProviderError) as error:
        session = await ma.sessions.create(SCOPE, spec, key="session")
        await ma.sessions.place_file(SCOPE, session.ref, "private/local", b"private bytes")
    assert (error.value.category, error.value.retryable, error.value.native_code) == (
        "upstream",
        False,
        code,
    )
    async with storage.read() as records:
        (record,) = records.sessions.values()
    assert record.left_out == ()
    assert record.uploading == ((pin.id,) if path == "skill" else ())
    assert (record.environment_id, record.placed) == (None, {})
    assert check.objects == []
    # The provider keeps one environment that nothing here names, so nothing deletes it.
    assert len(edge.environments) == 1
    assert edge.uploads == []


async def test_an_undecodable_acceptance_keeps_its_header_digests(harness: Harness) -> None:
    edge, check, _, storage, state = harness

    async def resolve(scope: Scope, reference: str, url: str) -> str:
        return "mcp-fixture-token"

    edge.responses.append(undecodable())
    async with protected(edge, check) as sdk:
        ma = GeminiManagedAgents(
            sdk, storage=storage, state_store=state, account_scope_id="project", mcp_secrets=resolve
        )
        agent = await ma.agents.create(
            SCOPE,
            AgentSpec(
                name="agent",
                model=ModelRef(provider="gemini", id=FLASH_PRIMARY),
                mcp_servers=(
                    MCPConnection(
                        name="own",
                        url="https://tools.invalid/mcp",
                        credential_ref="host:token",
                        tool_policy={"allowed_tools": ["a"]},
                    ),
                ),
            ),
            key="agent",
        )
        session = await ma.sessions.create(SCOPE, session_spec(agent), key="session")
        with pytest.raises(ProviderError):
            await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert record.mount_echo_digests == {
        # sha256 of b"mcp_server\0Bearer mcp-fixture-token"
        "i1": ["573c008dc6c62bb3142a03dfbd679ea51c46b9fe81a99d1a63e4fcbf8a1448aa"]
    }


@pytest.mark.parametrize("failure", ["made", "decode"])
@pytest.mark.parametrize("after", ["cancel", "in_progress", "completed"])
async def test_an_acceptance_known_only_by_id_is_a_running_turn(
    harness: Harness,
    failure: Literal["made", "decode"],
    after: Literal["cancel", "in_progress", "completed"],
) -> None:
    edge, check, _, storage, _ = harness
    if failure == "made":
        check.refuse = "made"
        edge.responses.append(native(status="in_progress"))
    else:
        edge.responses.append(undecodable(status="in_progress"))
    async with protected(edge, check) as sdk:
        ma = driver(harness, transport=sdk)
        session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
        with pytest.raises(ContainmentRefused if failure == "made" else ProviderError):
            await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
        async with storage.read() as records:
            saved = records.sessions[session.ref.id].session
        assert (saved.state, saved.active_root_turn, saved.required_actions) == (
            "running",
            "i1",
            (),
        )
        assert saved.binding.native_refs["interaction"] == "i1"
        with pytest.raises(UnsupportedCapability) as steer:
            await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="second")
        assert steer.value.missing == ("steer",)
        assert len(edge.posts) == 1
        # No provider time, so only `_regresses` could discard the first read.
        reply = native(status="in_progress" if after == "cancel" else after)
        edge.reads["i1"] = {k: v for k, v in reply.items() if k not in ("created", "updated")}
        if after == "cancel":
            receipt = await ma.events.cancel(SCOPE, session.ref, turn_id="i1", key="cancel")
            assert receipt.status == "requested"
            assert edge.cancels == ["i1"]
            return
        snapshot = await ma.events.reconcile(SCOPE, session.ref)
        async with storage.read() as records:
            events = [e.type for e in records.sessions[session.ref.id].events.values()]
    assert (snapshot.state, snapshot.active_root_turn) == (
        ("running", "i1") if after == "in_progress" else ("idle", None)
    )
    assert events == [
        "user.message",
        "usage.observed",
        *(
            ["session.status_running"]
            if after == "in_progress"
            else ["agent.message", "session.turn_ended"]
        ),
    ]


SECRETS = ["dispatch-fixture-key", "storage-fixture-token", "mcp-fixture-token"]
#: Longer than any id we record, as real storage tokens and signed MCP tokens are.
LONG_TOKENS = ["storage-" + "s" * 600, "mcp-" + "m" * 1_500]
#: What an id that echoes a secret looks like; `inline` is a run's `environment_id`.
ECHOES = [
    *(pytest.param(f"id-{secret}", secret, id=secret) for secret in SECRETS),
    *(pytest.param(token, token, id=f"long-{token[:3]}") for token in LONG_TOKENS),
    *(pytest.param(f"{secret}\x00", secret, id=f"nul-{secret}") for secret in SECRETS),
    *(pytest.param(f"{secret}\ud800", secret, id=f"surrogate-{secret}") for secret in SECRETS),
]


async def created(sdk: SDKTransport, kind: str) -> object:
    with dispatching(DispatchFacts("session", None, None)) as completion:
        if kind == "interaction":
            made: object = await sdk.create({**direct_request(), "environment": "e1"})
        elif kind == "environment":
            made = await sdk.create_environment({"network": "disabled"})
        else:
            made = await sdk.create_self_hosted_environment()
    completion.finish()
    return made


@pytest.mark.parametrize(("echo", "secret"), ECHOES)
@pytest.mark.parametrize("kind", ["interaction", "environment", "self_hosted", "inline"])
async def test_an_id_holding_a_secret_is_refused_and_never_reported(
    harness: Harness, kind: str, echo: str, secret: str, caplog: pytest.LogCaptureFixture
) -> None:
    edge, check, _, _, _ = harness
    run = native(environment_id=echo) if kind == "inline" else native(echo)
    # As the wire carries it: a lone surrogate exists only as an ASCII escape.
    edge.responses.append(json.dumps(run).encode())
    edge.environment = json.dumps({"id": echo, "environment_key": "worker-fixture-key"}).encode()
    async with protected(edge, check) as sdk:
        with pytest.raises(ProviderError) as error:
            await created(sdk, "interaction" if kind == "inline" else kind)
    assert (error.value.category, error.value.retryable, error.value.native_code) == (
        "upstream",
        False,
        "unsafe_identity",
    )
    assert secret not in str(error.value) and secret not in caplog.text
    # Only the run itself is known, when just its environment is unsafe.
    assert check.objects == ([I1] if kind == "inline" else [])


@pytest.mark.parametrize("refuse", [False, True])
async def test_an_unsafe_interaction_id_leaves_the_delivery_unknown(
    harness: Harness, refuse: bool
) -> None:
    edge, check, sdk, storage, state = harness
    if refuse:
        # A refusal to note the environment is not a refusal of the create.
        check.refuse = "made"
    accounting = Accounting()
    ma = driver(harness, transport=FlashTransport(sdk, accounting))
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    edge.responses.append(native("id-dispatch-fixture-key"))
    receipt = await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert (receipt.status, receipt.input_ids, receipt.turn_id) == ("outcome_unknown", (), None)
    operation = await state.get_operation(SCOPE, "send")
    assert operation is not None and operation.operation.status == "outcome_unknown"
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert record.current is None
    assert record.unknown_delivery is True
    assert record.session.state == "idle"
    assert [(r.outcome, r.interaction_id, r.sent) for r in accounting.receipts] == [
        ("unknown", None, True)
    ]
    # The environment it made is known, so the host can clean it up.
    assert check.objects == MADE[:1]
    assert len(edge.posts) == 1


@pytest.mark.parametrize("kind", ["interaction", "environment", "self_hosted"])
async def test_each_safe_create_is_reported_once(harness: Harness, kind: str) -> None:
    edge, check, sdk, _, _ = harness
    edge.responses.append(native())
    edge.environment = {"id": "e1", "environment_key": "worker-fixture-key"}
    made = await created(sdk, kind)
    if kind == "interaction":
        assert check.objects == [("interaction", "i1", "002566d0de0c598e")]
    else:
        assert check.objects == [("environment", "e1", "002566d0de0c598e")]
    if kind == "self_hosted":
        assert made == ("e1", "worker-fixture-key")
        assert [body for _, body in check.environments] == edge.environments
        assert edge.environments == [b'{"mode":"self_hosted"}']


async def test_a_refused_self_hosted_environment_is_never_posted(harness: Harness) -> None:
    edge, check, sdk, _, _ = harness
    check.refuse = "environment"
    with pytest.raises(ContainmentRefused):
        await created(sdk, "self_hosted")
    assert edge.environments == []
    assert check.objects == []


async def test_without_a_check_creates_are_unchanged() -> None:
    edge = Edge()
    unsafe = "id-dispatch-fixture-key"
    edge.responses.extend([native(unsafe), undecodable()])
    edge.environment = {"id": unsafe, "environment_key": "worker-fixture-key"}
    async with protected(edge, None) as sdk:
        reply = await sdk.create(direct_request())
        with pytest.raises(ProviderError) as error:
            await sdk.create(direct_request())
        assert await sdk.create_environment({"network": "disabled"}) == unsafe
        assert await sdk.create_self_hosted_environment() == (unsafe, "worker-fixture-key")
    assert (reply["id"], reply["status"], reply["environment_id"]) == (unsafe, "completed", "e1")
    assert error.value.native_code == "gcs_transform_echo"
    assert edge.environments == [b'{"network":"disabled"}', b'{"mode":"self_hosted"}']
    assert (
        edge.posts
        == [
            b'{"input":[],"background":true,"store":true,"agent":"agent",'
            b'"agent_config":{"type":"antigravity","model":"gemini-3.8-flash"},"tools":[]}'
        ]
        * 2
    )


@pytest.mark.parametrize(
    ("environment", "reported"),
    [
        ({"type": "remote", "sources": []}, True),
        (None, True),
        ("e1", False),
        ({"type": "remote", "environment_id": "e1", "network": {"allowlist": []}}, False),
        ("e2", True),
    ],
    ids=["inline", "absent", "same", "same-storage-object", "different"],
)
@pytest.mark.parametrize("refuse", [False, True])
async def test_an_environment_the_interaction_made_is_reported(
    harness: Harness, environment: JsonValue, reported: bool, refuse: bool
) -> None:
    edge, check, sdk, _, _ = harness
    edge.responses.append(native())
    request = direct_request()
    if environment is not None:
        request["environment"] = environment
    if refuse:
        check.refuse = "made"
    with dispatching(DispatchFacts("session", None, None)) as completion:
        await sdk.create(request)
    assert check.objects == (MADE if reported else MADE[1:])
    if refuse:
        assert isinstance(completion.error, ContainmentRefused)
        assert completion.error.resource_id == ("e1" if reported else "i1")


async def test_an_unsafe_inline_environment_id_keeps_the_acceptance(harness: Harness) -> None:
    edge, check, _, storage, state = harness
    ma = driver(harness)
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    edge.responses.append(native(environment_id="id-dispatch-fixture-key"))
    with pytest.raises(ProviderError) as error:
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert error.value.native_code == "unsafe_identity"
    assert check.objects == MADE[1:]
    operation = await state.get_operation(SCOPE, "send")
    assert operation is not None and operation.operation.status == "accepted"
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert (record.current, record.environment_id, record.unknown_delivery) == ("i1", None, False)
    assert record.session.state == "running"


@pytest.mark.parametrize(
    "unusable",
    ["", ".", "..", "\ud800", "e\x002", "e" * 513],
    ids=["empty", "dot", "dots", "surrogate", "nul", "too-long"],
)
async def test_an_empty_environment_id_is_a_defect_and_not_another_environment(
    harness: Harness, unusable: str
) -> None:
    edge, check, _, storage, state = harness
    ma = driver(harness)
    spec = session_spec(await agent_for(ma), allowed={})
    session = await ma.sessions.create(SCOPE, spec, key="session")
    # As the wire carries it: a lone surrogate exists only as an ASCII escape.
    reply = json.dumps(native(status="in_progress", environment_id=unusable)).encode()
    edge.responses.append(reply)
    edge.reads["i1"] = reply
    edge.cancel_replies["i1"] = run_reply("i1")
    with pytest.raises(ProviderError) as error:
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert (error.value.category, error.value.native_code) == ("upstream", "malformed_interaction")
    assert json.loads(edge.posts[0])["environment"] == "e1"
    assert check.objects == MADE  # `e1` when the session was prepared, then the interaction
    operation = await state.get_operation(SCOPE, "send")
    assert operation is not None and operation.operation.status == "accepted"
    # A read that repeats the defect records nothing, and the run stays cancellable.
    # Any other text is only another environment than the one we hold.
    with pytest.raises(ProviderError if unusable == "" else ContinuityLost) as read:
        await ma.events.reconcile(SCOPE, session.ref)
    if isinstance(read.value, ContinuityLost):
        assert read.value.evidence == ("Gemini replaced the reused workspace.",)
    else:
        assert read.value.native_code == "malformed_interaction"
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert (record.current, record.environment_id, record.unknown_delivery) == ("i1", "e1", False)
    assert record.session.state == "running"
    receipt = await ma.events.cancel(SCOPE, session.ref, turn_id="i1", key="cancel")
    assert (receipt.status, edge.cancels) == ("requested", ["i1"])
    edge.reads["i1"] = native(status="cancelled")
    assert (await ma.events.reconcile(SCOPE, session.ref)).state == "idle"
    assert len(edge.posts) == 1


class Requesting:
    """The transport under test, with the request's environment in one of its four shapes."""

    def __init__(self, sdk: SDKTransport, environment: JsonValue) -> None:
        self.sdk, self.environment = sdk, environment
        self.dispatch_check = sdk.dispatch_check

    async def create(self, request: Mapping[str, JsonValue]) -> Object:
        body = {k: v for k, v in request.items() if k != "environment"}
        if self.environment is not None:
            body["environment"] = self.environment
        return await self.sdk.create(body)

    async def get(self, interaction_id: str) -> Object:
        return await self.sdk.get(interaction_id)

    async def cancel(self, interaction_id: str) -> Object:
        return await self.sdk.cancel(interaction_id)

    async def open_stream(
        self, interaction_id: str, *, after: str | None = None
    ) -> AsyncIterator[Object]:
        return await self.sdk.open_stream(interaction_id, after=after)

    async def list_files(self, environment_id: str, path: str) -> EnvironmentListing:
        return await self.sdk.list_files(environment_id, path)

    async def open_file(self, environment_id: str, path: str) -> AsyncIterator[bytes]:
        return await self.sdk.open_file(environment_id, path)


@dataclass(frozen=True)
class Outcome:
    raised: str | None
    operation: str
    current: str | None
    unknown_delivery: bool
    state: str


OBSERVED = Outcome(None, "accepted", "i1", False, "idle")
SAVED_MALFORMED = Outcome(
    "provider error: upstream (malformed_interaction)", "accepted", "i1", False, "running"
)
SAVED_UNSAFE = Outcome(
    "provider error: upstream (unsafe_identity)", "accepted", "i1", False, "running"
)
REPLACED = Outcome("Gemini silently changed the reused environment.", "sent", None, True, "idle")
UNKNOWN = Outcome(None, "outcome_unknown", None, True, "idle")

ABSENT = object()
INTERACTIONS: dict[str, Any] = {
    "safe": "i1",
    "secret": "id-dispatch-fixture-key",
    "missing": ABSENT,
    "empty": "",
    "number": 7,
}
ENVIRONMENTS: dict[str, Any] = {
    "missing": ABSENT,
    "null": None,
    "empty": "",
    "same": "e1",
    "other": "e2",
    "secret": "env-dispatch-fixture-key",
    "number": 7,
}
REQUESTED: dict[str, JsonValue] = {
    "none": None,
    "string": "e1",
    "storage": {"type": "remote", "environment_id": "e1", "network": {"allowlist": []}},
    "inline": {"type": "remote", "sources": []},
}
I1 = ("interaction", "i1", "002566d0de0c598e")
E2 = ("environment", "e2", "002566d0de0c598e")
ANY = tuple(REQUESTED)
NAMED, INLINE = ("string", "storage"), ("none", "inline")
NOT_OTHER = ("missing", "null", "empty", "same", "secret", "number")
NO_SAFE_ID = ("secret", "missing", "empty", "number")
#: interaction ids, reply environments, request environments
#: -> `made`, outcome, the environment the record keeps
IDENTITIES: list[
    tuple[
        tuple[str, ...],
        tuple[str, ...],
        tuple[str, ...],
        list[tuple[str, str, str]],
        Outcome,
        str | None,
    ]
] = [
    (("safe",), ("missing", "null", "same"), NAMED, [I1], OBSERVED, "e1"),
    (("safe",), ("missing", "null"), INLINE, [I1], OBSERVED, None),
    (("safe",), ("empty", "number"), NAMED, [I1], SAVED_MALFORMED, "e1"),
    (("safe",), ("empty", "number"), INLINE, [I1], SAVED_MALFORMED, None),
    (("safe",), ("secret",), NAMED, [I1], SAVED_UNSAFE, "e1"),
    (("safe",), ("secret",), INLINE, [I1], SAVED_UNSAFE, None),
    (("safe",), ("other",), INLINE, [E2, I1], OBSERVED, "e2"),
    (("safe",), ("other",), NAMED, [E2, I1], REPLACED, None),
    (NO_SAFE_ID, NOT_OTHER, ANY, [], UNKNOWN, None),
    (NO_SAFE_ID, ("other",), ANY, [E2], UNKNOWN, None),
]
CELLS = [
    pytest.param(*cell, made, outcome, kept, id="-".join(cell))
    for interactions, environments, requests, made, outcome, kept in IDENTITIES
    for cell in product(interactions, environments, requests)
    # A request that names no environment has none for the reply to repeat.
    if not (cell[1] == "same" and cell[2] in INLINE)
]


def test_every_reply_identity_has_one_expected_outcome() -> None:
    assert len({cell.id for cell in CELLS}) == len(CELLS) == 130


@pytest.mark.parametrize(
    ("interaction", "environment", "requested", "made", "outcome", "kept"), CELLS
)
async def test_reply_identities(
    harness: Harness,
    interaction: str,
    environment: str,
    requested: str,
    made: list[tuple[str, str, str]],
    outcome: Outcome,
    kept: str | None,
) -> None:
    edge, check, sdk, storage, state = harness
    ma = driver(harness, transport=Requesting(sdk, REQUESTED[requested]))
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    reply = {
        **native(),
        "id": INTERACTIONS[interaction],
        "environment_id": ENVIRONMENTS[environment],
    }
    edge.responses.append({k: v for k, v in reply.items() if v is not ABSENT})
    raised = None
    try:
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    except ContinuityLost as error:
        (raised,) = error.evidence
    except ProviderError as error:
        raised = str(error)
    operation = await state.get_operation(SCOPE, "send")
    assert operation is not None
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert check.objects == made
    assert (
        Outcome(
            raised,
            operation.operation.status,
            record.current,
            record.unknown_delivery,
            record.session.state,
        )
        == outcome
    )
    assert record.environment_id == kept
    assert len(edge.posts) == 1


def without_id(**id_: JsonValue) -> Object:
    """The undecodable reply with no usable id; it still names an environment."""
    return {**{k: v for k, v in undecodable().items() if k != "id"}, **id_}


@pytest.mark.parametrize("flash", [False, True])
@pytest.mark.parametrize(
    ("body", "made"),
    [
        (without_id(), MADE[:1]),
        (without_id(id=""), MADE[:1]),
        (without_id(id=7), MADE[:1]),
        ({"error": {"code": 403, "message": "Refused", "status": "PERMISSION_DENIED"}}, []),
        (b"[]", []),
        (b"<html>", []),
        (b"", []),
        (b"[" * 200_000, []),
    ],
    ids=["missing", "empty", "number", "error-body", "list", "not-json", "no-body", "too-deep"],
)
async def test_a_reply_without_a_usable_id_is_never_a_refusal(
    harness: Harness, body: Object | bytes, made: list[tuple[str, str, str]], flash: bool
) -> None:
    edge, check, _, storage, state = harness
    accounting = Accounting()
    edge.responses.append(body)
    async with protected(edge, check) as sdk:
        ma = driver(harness, transport=FlashTransport(sdk, accounting) if flash else sdk)
        session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
        receipt = await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
        with pytest.raises(UnsupportedCapability) as blocked:
            await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="second")
    assert (receipt.status, receipt.input_ids) == ("outcome_unknown", ())
    assert blocked.value.missing == ("unreconciled_delivery",)
    assert check.objects == made
    operation = await state.get_operation(SCOPE, "send")
    assert operation is not None and operation.operation.status == "outcome_unknown"
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert (record.current, record.unknown_delivery) == (None, True)
    assert [(r.outcome, r.sent, r.http_status) for r in accounting.receipts] == (
        [("unknown", True, None)] if flash else []
    )
    assert len(edge.posts) == 1


@pytest.mark.parametrize("flash", [False, True])
@pytest.mark.parametrize(
    ("status", "native"), [(400, "http_400"), (401, "http_401"), (403, "http_403")]
)
async def test_an_error_status_is_still_a_refusal_that_made_nothing(
    harness: Harness, status: int, native: str, flash: bool
) -> None:
    edge, check, _, _, _ = harness
    accounting = Accounting()
    edge.responses.append(status)
    async with protected(edge, check) as sdk:
        ma = driver(harness, transport=FlashTransport(sdk, accounting) if flash else sdk)
        session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
        with pytest.raises(ProviderError) as error:
            await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert error.value.native_error_code == native
    assert check.objects == []
    await assert_failed(harness, "send", session.ref.id)
    assert [(r.outcome, r.sent, r.http_status) for r in accounting.receipts] == (
        [("refused", True, status)] if flash else []
    )
    assert len(edge.posts) == 1


async def test_a_file_placed_during_the_create_keeps_its_environment(harness: Harness) -> None:
    edge, check, sdk, _, state = harness
    storage = InterruptedStorage()
    ma = GeminiManagedAgents(sdk, storage=storage, state_store=state, account_scope_id="project")
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    edge.responses.append(native(environment_id="e2"))
    storage.interrupt = lambda: ma.sessions.place_file(
        SCOPE, session.ref, "private/local", b"private bytes"
    )
    storage.due = lambda: bool(edge.posts)  # the reply is in; the send asks for the lock to save
    with pytest.raises(ContinuityLost) as lost:
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert lost.value.evidence == ("Gemini silently changed the reused environment.",)
    assert "environment_id" not in json.loads(edge.posts[0])["environment"]
    assert check.objects == [
        ("environment", "e2", "002566d0de0c598e"),
        ("interaction", "i1", "002566d0de0c598e"),
        ("environment", "e1", "002566d0de0c598e"),
    ]
    operation = await state.get_operation(SCOPE, "send")
    assert operation is not None and operation.operation.status == "sent"
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert (record.current, record.environment_id, record.unknown_delivery) == (None, "e1", True)
    assert list(record.placed) == ["private/local"]
    assert len(edge.posts) == len(edge.uploads) == 1


async def self_hosted_session(ma: GeminiManagedAgents, edge: Edge, held: str = "e1") -> ResourceRef:
    """A session whose first request names `held`, which its record does not hold yet."""
    edge.environment = {"id": held, "environment_key": "worker-fixture-key"}
    environment = await ma.environments.create(
        SCOPE,
        EnvironmentSpec(name="sandbox", execution="self_hosted", purpose="eval"),
        key="environment",
    )
    spec = session_spec(await agent_for(ma)).model_copy(update={"environment": environment.ref})
    return (await ma.sessions.create(SCOPE, spec, key="session")).ref


@pytest.mark.parametrize("read", ["e2", "e1"])
@pytest.mark.parametrize("reply", ["undecodable", "no-environment"])
async def test_a_first_acceptance_keeps_the_environment_its_request_named(
    harness: Harness, reply: Literal["undecodable", "no-environment"], read: str
) -> None:
    edge, check, _, storage, state = harness
    async with protected(edge, check) as sdk:
        ma = driver(harness, transport=sdk)
        session = await self_hosted_session(ma, edge)
        if reply == "undecodable":
            edge.responses.append({**undecodable(status="in_progress"), "environment_id": "e2"})
            with pytest.raises(ProviderError) as error:
                await ma.events.send(SCOPE, session, (MESSAGE,), key="send")
            assert error.value.native_code == "gcs_transform_echo"
            assert check.objects == [MADE[0], E2, I1]
        else:
            edge.responses.append(native(status="in_progress", environment_id=None))
            await ma.events.send(SCOPE, session, (MESSAGE,), key="send")
            assert check.objects == MADE
        assert json.loads(edge.posts[0])["environment"] == "e1"
        assert check.requests[0][0] == DispatchFacts(session.id, "e1", None)
        operation = await state.get_operation(SCOPE, "send")
        assert operation is not None and operation.operation.status == "accepted"
        async with storage.read() as records:
            record = records.sessions[session.id]
        assert (record.current, record.environment_id) == ("i1", "e1")
        assert (record.session.state, record.unknown_delivery) == ("running", False)
        edge.reads["i1"] = native(environment_id=read)
        if read == "e2":
            with pytest.raises(ContinuityLost) as lost:
                await ma.events.reconcile(SCOPE, session)
            assert lost.value.evidence == ("Gemini replaced the reused workspace.",)
        else:
            assert (await ma.events.reconcile(SCOPE, session)).state == "idle"
    async with storage.read() as records:
        assert records.sessions[session.id].environment_id == "e1"


async def lose_the_save(
    ma: GeminiManagedAgents, state: HeldStateStore, session: ResourceRef
) -> None:
    """A send whose operation is accepted, cut off before its session is saved."""
    sending = asyncio.create_task(ma.events.send(SCOPE, session, (MESSAGE,), key="send"))
    accepted = asyncio.create_task(state.accepted.wait())
    await asyncio.wait((sending, accepted), return_when=asyncio.FIRST_COMPLETED)
    assert accepted.done()
    sending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await sending


@pytest.mark.parametrize("cut", ["nothing", "after the receipt", "before the receipt"])
async def test_a_replay_gives_what_the_second_create_answered(harness: Harness, cut: str) -> None:
    """Gemini could not set the first create up, so the input was offered once more. The sender
    asks again under its own key, from another process, and nothing more is created."""
    edge, _, sdk, _, _ = harness
    storage, state = MemoryStorage(), HeldStateStore()

    def process() -> GeminiManagedAgents:
        return GeminiManagedAgents(
            sdk, storage=storage, state_store=state, account_scope_id="project"
        )

    ma = process()
    spec = session_spec(await agent_for(ma), allowed={})
    session = (await ma.sessions.create(SCOPE, spec, key="session")).ref
    edge.responses.extend((setup_failed(), native(status="in_progress")))
    if cut == "after the receipt":
        await lose_the_save(ma, state, session)
    elif cut == "before the receipt":
        # Gemini took the second create, and the process died before it knew.
        edge.responses[1] = 503
        sent = await ma.events.send(SCOPE, session, (MESSAGE,), key="send")
        assert sent.status == "outcome_unknown"
    else:
        state.release.set()
        sent = await ma.events.send(SCOPE, session, (MESSAGE,), key="send")
        assert (sent.status, sent.input_ids, sent.turn_id) == ("queued", ("i1",), "i1")
    for _ in range(2):
        again = await process().events.send(SCOPE, session, (MESSAGE,), key="send")
        if cut == "before the receipt":
            assert (again.status, again.input_ids) == ("outcome_unknown", ())
        else:
            assert (again.status, again.input_ids, again.turn_id) == ("queued", ("i1",), "i1")
    assert len(edge.posts) == 2


async def test_an_ordinary_sends_replay_answers_for_that_send_alone(harness: Harness) -> None:
    """Another send's key that looks like a second create's is another send."""
    edge, ma = harness[0], driver(harness)
    session = (
        await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    ).ref
    edge.responses.extend((400, native(status="in_progress")))
    with pytest.raises(ProviderError):
        await ma.events.send(SCOPE, session, (MESSAGE,), key="send")
    other = await ma.events.send(SCOPE, session, (MESSAGE,), key="send:again")
    assert (other.status, other.input_ids) == ("queued", ("i1",))
    again = await ma.events.send(SCOPE, session, (MESSAGE,), key="send")
    assert (again.status, again.input_ids) == ("outcome_unknown", ())
    assert len(edge.posts) == 2


def fail_the_first_save(storage: InterruptedStorage, edge: Edge) -> None:
    """The store is down for the first save asked for once a create has answered."""

    async def fail() -> None:
        raise OSError("store is down")

    storage.interrupt = fail
    storage.due = lambda: bool(edge.posts)


async def forget_the_facts(storage: MemoryStorage, session: ResourceRef) -> None:
    """What an older release left: the receipt, and nothing it alone knew of the run."""
    async with storage.transaction() as records:
        record = records.sessions[session.id]
        record.interaction_models.clear()
        record.mount_echo_digests.clear()


PRIMARY, FALLBACK, LITE = "gemini-3.8-flash", "gemini-flash-latest", "gemini-3.5-flash-lite"
HOSTS = ("absent", "raises", "memory")
STATED = (FALLBACK, LITE, "gemini-4-neon", None)
NOT_A_MEMBER = ("gemini-4-neon", None)
STORE_DOWN = "model store is down"
UNKNOWN_MODEL = "provider error: upstream (unknown_selected_model)"
#: receipt, checked, host lookup, restarted, what the read names -> the model it is saved on
#: or the error, and the type of a lookup failure that was only logged.
type Recovered = tuple[str, str | None]
RECOVERIES: list[
    tuple[str, bool, tuple[str, ...], tuple[bool, ...], tuple[str | None, ...], Recovered]
] = [
    ("saved", True, HOSTS, (False, True), STATED, (FALLBACK, None)),
    ("saved", False, ("memory",), (False, True), STATED, (FALLBACK, None)),
    # Without a check and with no host answer nothing is saved: as on an older receipt.
    ("saved", False, ("absent",), (False, True), STATED, (PRIMARY, None)),
    ("saved", False, ("raises",), (False, True), STATED, (STORE_DOWN, None)),
    ("older", True, ("absent", "memory"), (False,), STATED, (FALLBACK, None)),
    ("older", True, ("raises",), (False,), STATED, (FALLBACK, "LookupError")),
    ("older", True, ("absent",), (True,), (FALLBACK,), (FALLBACK, None)),
    ("older", True, ("raises",), (True,), (FALLBACK,), (FALLBACK, "LookupError")),
    ("older", True, ("memory",), (True,), (FALLBACK,), (FALLBACK, "ProviderError")),
    ("older", True, ("absent",), (True,), (LITE,), (LITE, None)),
    ("older", True, ("raises",), (True,), (LITE,), (LITE, "LookupError")),
    ("older", True, ("memory",), (True,), (LITE,), (LITE, "ProviderError")),
    ("older", True, ("absent", "memory"), (True,), NOT_A_MEMBER, (UNKNOWN_MODEL, None)),
    ("older", True, ("raises",), (True,), NOT_A_MEMBER, (STORE_DOWN, None)),
    ("older", False, ("absent",), (False, True), STATED, (PRIMARY, None)),
    ("older", False, ("raises",), (False, True), STATED, (STORE_DOWN, None)),
    ("older", False, ("memory",), (False,), STATED, (FALLBACK, None)),
    ("older", False, ("memory",), (True,), STATED, (UNKNOWN_MODEL, None)),
]
#: Both saves lost: the facts could not be saved first, and the save after the receipt was cut
#: off. Recovery then knows what it knows of an older receipt, so a restart can take the
#: model from the read. `memory` is the host's own lookup.
BOTH_LOST = [
    ("unsaved", True, ("memory",), (False,), STATED, (FALLBACK, None)),
    ("unsaved", True, ("memory",), (True,), (FALLBACK,), (FALLBACK, "ProviderError")),
    ("unsaved", True, ("memory",), (True,), (LITE,), (LITE, "ProviderError")),
    ("unsaved", True, ("memory",), (True,), NOT_A_MEMBER, (UNKNOWN_MODEL, None)),
    ("unsaved", False, ("memory",), (False,), STATED, (FALLBACK, None)),
    ("unsaved", False, ("memory",), (True,), STATED, (UNKNOWN_MODEL, None)),
]
RECOVERY_CELLS = [
    (receipt, checked, host, restarted, stated, expected)
    for receipt, checked, hosts, restarts, reads, expected in (*RECOVERIES, *BOTH_LOST)
    for host, restarted, stated in product(hosts, restarts, reads)
]


def test_the_recovery_table_covers_every_case() -> None:
    # 2 receipts x 2 checked x 3 host lookups x 2 restarted x 4 reads; both saves lost: 16
    assert len({cell[:5] for cell in RECOVERY_CELLS}) == len(RECOVERY_CELLS) == 96 + 16


@pytest.mark.parametrize(
    ("receipt", "checked", "host", "restarted", "stated", "expected"), RECOVERY_CELLS
)
async def test_a_recovered_fallback_is_never_priced_on_a_guess(
    caplog: pytest.LogCaptureFixture,
    receipt: str,
    checked: bool,
    host: str,
    restarted: bool,
    stated: str | None,
    expected: Recovered,
) -> None:
    edge, storage, state = Edge(), InterruptedStorage(), HeldStateStore()
    check = Check(edge) if checked else None

    def failing(interaction: str) -> ModelRef | None:
        raise LookupError(STORE_DOWN)

    def agents(sdk: SDKTransport, *, host: str = host) -> GeminiManagedAgents:
        flash = FlashTransport(sdk, Accounting())
        lookups = {"absent": None, "raises": failing, "memory": flash.model_for_interaction}
        return GeminiManagedAgents(
            flash,
            storage=storage,
            state_store=state,
            account_scope_id="project",
            model_for_interaction=lookups[host],
        )

    async with protected(edge, check) as first, protected(edge, check) as second:
        ma = agents(first)
        spec = session_spec(await agent_for(ma), allowed={} if checked else None)
        session = (await ma.sessions.create(SCOPE, spec, key="session")).ref
        edge.responses.extend([503, native(status="in_progress", usage={})])
        if receipt == "unsaved":
            fail_the_first_save(storage, edge)
        await lose_the_save(ma, state, session)
        assert ("facts_not_saved error=OSError" in caplog.text) == (receipt == "unsaved")
        if receipt == "older":
            await forget_the_facts(storage, session)
        async with storage.read() as records:
            lost = deepcopy(records.sessions[session.id])
        assert (lost.current, lost.unknown_delivery) == (None, True)
        edge.reads["i1"] = native(agent_config=agent_config(stated) if stated else None)
        # A real restart: nothing in memory survives, neither Flash's nor the transport's.
        ma = agents(second) if restarted else ma
        caplog.clear()
        failure = None
        try:
            sent = await ma.events.send(SCOPE, session, (MESSAGE,), key="send")
            assert (sent.status, sent.turn_id) == ("queued", "i1")
        except (LookupError, ProviderError) as error:
            failure = str(error)
        model, logged = expected
        assert [r.getMessage() for r in caplog.records if "lookup_failed" in r.msg] == (
            [f"gemini_model_lookup_failed error={logged}"] if logged else []
        )
        async with storage.read() as records:
            after = records.sessions[session.id]
        assert len(edge.posts) == 2  # the primary's 503 and the fallback, never a third
        if model in (STORE_DOWN, UNKNOWN_MODEL):
            assert (failure, after) == (model, lost)
            return
        assert failure is None
        assert (after.current, after.environment_id, after.unknown_delivery) == ("i1", "e1", False)
        assert (await ma.events.reconcile(SCOPE, session)).state == "idle"
        usage = (await ma.usage.list(SCOPE, session, page=PageRequest())).data
        # Not blocked: the ended run lets the next send through.
        edge.responses.append(native("i2"))
        sent = await agents(second, host="absent").events.send(
            SCOPE, session, (MESSAGE,), key="next"
        )
        assert (sent.status, sent.turn_id, len(edge.posts)) == ("queued", "i2", 3)
    assert [
        (o.model.id if o.model is not None else None, o.input_tokens, o.output_tokens)
        for o in usage
    ] == [(model, 10, 23)]


@pytest.mark.parametrize("checked", [True, False])
@pytest.mark.parametrize("receipt", ["saved", "older", "unsaved"])
@pytest.mark.parametrize("restarted", [True, False])
async def test_the_echo_of_a_mounted_run_whose_save_was_lost_is_cleared(
    restarted: bool, receipt: str, checked: bool
) -> None:
    edge, storage, state = Edge(), InterruptedStorage(), HeldStateStore()
    check = Check(edge) if checked else None

    async def mcp(scope: Scope, reference: str, url: str) -> str:
        return "mcp-token"

    async def mount(scope: Scope, sources: tuple[str, ...]) -> str:
        return "mount-token"

    def agents(sdk: SDKTransport) -> GeminiManagedAgents:
        flash = FlashTransport(sdk, Accounting())
        return GeminiManagedAgents(
            flash,
            storage=storage,
            state_store=state,
            account_scope_id="project",
            model_for_interaction=flash.model_for_interaction,
            mcp_secrets=mcp,
            gcs_secrets=mount,
            skill_bundle_publisher=OfflinePublisher(),
        )

    async with protected(edge, check) as first, protected(edge, check) as second:
        ma = agents(first)
        text = b"---\nname: owned\ndescription: Owned.\n---\nBody."
        skill = await ma.skills.create(
            SCOPE,
            SkillUpload(
                display_title="owned", files=(SkillUploadFile(path="SKILL.md", content=text),)
            ),
            key="skill",
        )
        assert skill.latest_version is not None
        agent = await ma.agents.create(
            SCOPE,
            AgentSpec(
                name="agent",
                model=ModelRef(provider="gemini", id=FLASH_PRIMARY),
                skills=(skill.latest_version,),
                mcp_servers=(
                    MCPConnection(
                        name="own",
                        url="https://tools.invalid/mcp",
                        credential_ref="host:token",
                        tool_policy={"allowed_tools": ["a"]},
                    ),
                ),
            ),
            key="agent",
        )
        session = (await ma.sessions.create(SCOPE, session_spec(agent), key="session")).ref
        edge.responses.append(native(status="in_progress", usage={}))
        if receipt == "unsaved":  # both saves are lost, so only the receipt is left
            fail_the_first_save(storage, edge)
        await lose_the_save(ma, state, session)
        if receipt == "older":
            await forget_the_facts(storage, session)
        async with storage.read() as records:
            lost = deepcopy(records.sessions[session.id])
        sent = json.loads(edge.posts[0])["environment"]
        assert sent["network"]["allowlist"][0]["transform"] == {
            "Authorization": "Bearer mount-token"
        }
        # The provider gives the mount back as it was sent.
        config = agent_config(FLASH_PRIMARY)
        edge.reads["i1"] = native(status="in_progress", environment=sent, agent_config=config)
        # In the same process the transport still knows what it sent.
        known = receipt == "saved" or not restarted
        ma = agents(second) if restarted else ma
        if known:
            recovered = await ma.events.send(SCOPE, session, (MESSAGE,), key="send")
            assert (recovered.status, recovered.turn_id) == ("queued", "i1")
            # What recovery saved lets a later process read the run.
            async with protected(edge, check) as third:
                later = agents(third)
                assert (await later.events.reconcile(SCOPE, session)).state == "running"
        else:
            with pytest.raises(ProviderError) as refused:
                await ma.events.send(SCOPE, session, (MESSAGE,), key="send")
            assert refused.value.native_code == "gcs_transform_echo"
    async with storage.read() as records:
        record = records.sessions[session.id]
    if not known:
        assert record == lost
        assert (record.current, record.unknown_delivery) == (None, True)
        assert (record.interaction_models, record.mount_echo_digests) == ({}, {})
        return
    assert (record.current, record.environment_id, record.unknown_delivery) == ("i1", "e1", False)
    assert (record.session.state, record.session.active_root_turn) == ("running", "i1")
    assert {k: v.id for k, v in record.interaction_models.items()} == {"i1": FLASH_PRIMARY}
    # sha256 of b"mcp_server\0Bearer mcp-token" and of b"Bearer mount-token", in order
    assert record.mount_echo_digests == {
        "i1": [
            "cdbf3eeb15ddba2907a5ec8e7aca3b6f3e7a532201f088eb3291d796b5f4f61e",
            "d924b2a722e3e5b143a81aee460b75b8a0169bd0bc3dffd99bb119171971c06e",
        ]
    }
    assert "mount-token" not in repr(record)
    assert len(edge.posts) == 1


async def test_facts_that_cannot_be_saved_first_never_lose_the_receipt(
    harness: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    edge, _, sdk, _, state = harness
    storage = InterruptedStorage()
    ma = GeminiManagedAgents(
        FlashTransport(sdk, Accounting()),
        storage=storage,
        state_store=state,
        account_scope_id="project",
    )
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    edge.responses.append(native(status="in_progress"))

    fail_the_first_save(storage, edge)
    assert (await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")).turn_id == "i1"
    assert "gemini_acceptance_facts_not_saved error=OSError" in caplog.text
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert (record.current, record.unknown_delivery) == ("i1", False)
    assert {k: v.id for k, v in record.interaction_models.items()} == {"i1": FLASH_PRIMARY}


async def test_an_unknown_session_key_is_refused_by_naming_every_key(harness: Harness) -> None:
    ma = driver(harness)
    spec = session_spec(await agent_for(ma), allowed={})
    extension = spec.extensions[SESSION_NAMESPACE]
    wrong = extension.model_copy(update={"value": {**extension.value, "contained": {}}})
    with pytest.raises(ValueError) as refused:
        await ma.sessions.create(
            SCOPE,
            spec.model_copy(update={"extensions": {SESSION_NAMESPACE: wrong}}),
            key="session",
        )
    assert str(refused.value) == (
        "gemini.session accepts thread, binding_id, withhold_builtins and contained_tools"
    )


@pytest.mark.parametrize(
    ("model", "named", "known"),
    [
        ("gemini-4-neon", False, True),
        (FLASH_PRIMARY, True, True),
        # Its chain could have moved on a 503.
        (FLASH_PRIMARY, False, False),
    ],
    ids=["opt-in", "named-agent", "flash-chain"],
)
@pytest.mark.parametrize("stated", [None, "gemini-3.5-flash-lite"])
async def test_an_older_receipt_after_a_restart_knows_a_chain_of_one(
    model: str, named: bool, known: bool, stated: str | None
) -> None:
    edge, storage, state = Edge(), MemoryStorage(), HeldStateStore()
    check = Check(edge)
    async with protected(edge, check) as sdk, protected(edge, check) as fresh:

        def agents(native: Agent | None = None, *, sdk: SDKTransport = sdk) -> GeminiManagedAgents:
            transport = FlashTransport(sdk, Accounting(), primary=model, native_agent=native)
            return GeminiManagedAgents(
                transport,
                storage=storage,
                state_store=state,
                account_scope_id="project",
                native_agent=native,
                model_for_interaction=transport.model_for_interaction,
            )

        agent = await agents().agents.create(
            SCOPE, AgentSpec(name="a", model=ModelRef(provider="gemini", id=model)), key="agent"
        )
        native_agent = agent if named else None
        ma = agents(native_agent)
        spec = session_spec(agent, allowed={})
        session = (await ma.sessions.create(SCOPE, spec, key="session")).ref
        edge.responses.append(native(status="in_progress", usage={}))
        await lose_the_save(ma, state, session)
        await forget_the_facts(storage, session)
        edge.reads["i1"] = native(agent_config=agent_config(stated) if stated else None)
        restarted = agents(native_agent, sdk=fresh)
        if known or stated:
            sent = await restarted.events.send(SCOPE, session, (MESSAGE,), key="send")
            assert (sent.status, sent.turn_id) == ("queued", "i1")
        else:
            with pytest.raises(ProviderError) as refused:
                await restarted.events.send(SCOPE, session, (MESSAGE,), key="send")
            assert refused.value.native_code == "unknown_selected_model"
        async with storage.read() as records:
            record = records.sessions[session.id]
    assert (record.current, {k: v.id for k, v in record.interaction_models.items()}) == (
        # A chain of one can't have run on what the read names; the Flash chain can.
        ("i1", {"i1": model if known else stated}) if known or stated else (None, {})
    )
    assert len(edge.posts) == 1


@pytest.mark.parametrize("checked", [True, False])
async def test_a_recovery_read_that_cannot_be_observed_keeps_a_checked_acceptance(
    checked: bool,
) -> None:
    edge, storage, state = Edge(), MemoryStorage(), HeldStateStore()
    async with protected(edge, Check(edge) if checked else None) as sdk:
        ma = GeminiManagedAgents(
            FlashTransport(sdk, Accounting()),
            storage=storage,
            state_store=state,
            account_scope_id="project",
        )
        spec = session_spec(await agent_for(ma), allowed={} if checked else None)
        session = (await ma.sessions.create(SCOPE, spec, key="session")).ref
        edge.responses.append(native(status="in_progress", usage={}))
        await lose_the_save(ma, state, session)
        async with storage.read() as records:
            lost = deepcopy(records.sessions[session.id])
        edge.reads["i1"] = native(usage={"total_input_tokens": -1})
        with pytest.raises(ProviderError) as unobserved:
            await ma.events.send(SCOPE, session, (MESSAGE,), key="send")
        assert unobserved.value.native_code == "malformed_interaction"
        async with storage.read() as records:
            kept = deepcopy(records.sessions[session.id])
        if not checked:
            assert kept == lost
            assert (kept.current, kept.unknown_delivery) == (None, True)
            return
        assert (kept.current, kept.environment_id, kept.unknown_delivery) == ("i1", "e1", False)
        assert (kept.session.state, kept.session.active_root_turn) == ("running", "i1")
        assert kept.observations == {}
        receipt = await ma.events.cancel(SCOPE, session, turn_id="i1", key="cancel")
        assert (receipt.status, edge.cancels) == ("requested", ["i1"])
        repeated = await ma.events.send(SCOPE, session, (MESSAGE,), key="send")
        assert (repeated.status, repeated.turn_id, len(edge.posts)) == ("queued", "i1", 1)
        edge.reads["i1"] = native(status="cancelled")
        assert (await ma.events.reconcile(SCOPE, session)).state == "idle"
    assert len(edge.posts) == 1


@pytest.mark.parametrize("read", ["e2", "e1"])
async def test_a_recovered_acceptance_is_compared_with_the_environment_it_named(
    harness: Harness, read: str
) -> None:
    edge, _, sdk, storage, _ = harness
    state = HeldStateStore()
    ma = GeminiManagedAgents(
        sdk,
        storage=storage,
        state_store=state,
        account_scope_id="project",
        # A plain transport has no lookup of its own.
        model_for_interaction=lambda _: ModelRef(provider="gemini", id=FLASH_PRIMARY),
    )
    session = await self_hosted_session(ma, edge)
    edge.responses.append(native())
    await lose_the_save(ma, state, session)
    recovered = native(environment_id=read, status="in_progress")
    # No provider time: an idle session would take the run for a finished turn reopened.
    edge.reads["i1"] = {k: v for k, v in recovered.items() if k not in ("created", "updated")}
    if read == "e2":
        with pytest.raises(ContinuityLost) as lost:
            await ma.events.send(SCOPE, session, (MESSAGE,), key="send")
        assert lost.value.evidence == ("Gemini replaced the reused workspace.",)
    else:
        assert (await ma.events.send(SCOPE, session, (MESSAGE,), key="send")).status == "queued"
    async with storage.read() as records:
        record = records.sessions[session.id]
    assert (record.current, record.environment_id) == (
        (None, None) if read == "e2" else ("i1", "e1")
    )
    assert record.session.state == ("idle" if read == "e2" else "running")
    assert len(edge.posts) == 1


async def test_a_changed_environment_is_reported_before_continuity_is_lost(
    harness: Harness,
) -> None:
    edge, check, _, storage, state = harness
    ma = driver(harness)
    spec = session_spec(await agent_for(ma), allowed={})
    session = await ma.sessions.create(SCOPE, spec, key="session")
    edge.responses.append(native(environment_id="e2"))
    with pytest.raises(ContinuityLost) as lost:
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert lost.value.evidence == ("Gemini silently changed the reused environment.",)
    assert json.loads(edge.posts[0])["environment"] == "e1"
    assert check.objects == [
        ("environment", "e1", "002566d0de0c598e"),
        ("environment", "e2", "002566d0de0c598e"),
        ("interaction", "i1", "002566d0de0c598e"),
    ]
    operation = await state.get_operation(SCOPE, "send")
    assert operation is not None and operation.operation.status == "sent"
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert (record.current, record.environment_id, record.unknown_delivery) == (None, "e1", True)


@pytest.mark.parametrize("tools", [["a", "a"], ["bad tool\n"]], ids=["repeated", "malformed"])
async def test_contained_tool_names_are_validated(harness: Harness, tools: list[JsonValue]) -> None:
    edge, _, _, _, _ = harness
    ma = driver(harness)
    spec = session_spec(await agent_for(ma), allowed={"own": tools})
    with pytest.raises(ValueError, match="contained_tools must map server names"):
        await ma.sessions.create(SCOPE, spec, key="session")
    assert edge.environments == []


async def test_contained_tools_name_exactly_what_an_open_server_offers(harness: Harness) -> None:
    edge, _, _, _, _ = harness
    ma = driver(harness)
    agent = await ma.agents.create(
        SCOPE,
        AgentSpec(
            name="agent",
            model=ModelRef(provider="gemini", id=FLASH_PRIMARY),
            mcp_servers=(MCPConnection(name="own", url="https://tools.invalid/mcp"),),
        ),
        key="agent",
    )
    spec = session_spec(agent, allowed={"own": ["b", "a"]})
    session = await ma.sessions.create(SCOPE, spec, key="session")
    edge.responses.append(native())
    await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert json.loads(edge.posts[0])["tools"] == [
        {
            "type": "mcp_server",
            "name": "own",
            "url": "https://tools.invalid/mcp",
            "allowed_tools": [{"mode": "auto", "tools": ["b", "a"]}],
        }
    ]


@pytest.mark.parametrize(
    ("allowed", "checked", "requests"),
    [({}, False, 0), ({"own": ["a"]}, False, 0), ({}, True, 1), (None, False, 1)],
    ids=["unchecked", "unchecked-with-a-tool", "checked", "ordinary"],
)
async def test_a_restored_session_with_contained_tools_sends_only_through_a_check(
    harness: Harness,
    unchecked: SDKTransport,
    allowed: Object | None,
    checked: bool,
    requests: int,
) -> None:
    """Another process goes on with a stored session, on a transport of its own."""
    edge, _, _, _, _ = harness
    made = driver(harness)
    spec = session_spec(await agent_for(made), allowed=allowed)
    session = await made.sessions.create(SCOPE, spec, key="session")
    edge.responses.append(native())
    restored = driver(harness, transport=None if checked else unchecked)
    with (
        nullcontext()
        if requests
        else pytest.raises(UnsupportedCapability, match="unchecked_transport")
    ):
        await restored.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert len(edge.posts) == requests


@pytest.mark.parametrize("saved", [False, True], ids=["save-lost", "saved"])
async def test_a_send_repeated_without_the_check_reads_and_changes_nothing(
    harness: Harness, unchecked: SDKTransport, saved: bool
) -> None:
    """The provider accepted the send, and the session was saved after it or not. Another
    worker repeats the same key on a transport without the check."""
    edge, _, sdk, storage, _ = harness
    state = MemoryStateStore() if saved else HeldStateStore()

    def worker(transport: SDKTransport) -> GeminiManagedAgents:
        return GeminiManagedAgents(
            transport, storage=storage, state_store=state, account_scope_id="project"
        )

    made = worker(sdk)
    spec = session_spec(await agent_for(made), allowed={})
    session = (await made.sessions.create(SCOPE, spec, key="session")).ref
    edge.responses.append(native())
    if isinstance(state, HeldStateStore):
        await lose_the_save(made, state, session)
    else:
        await made.events.send(SCOPE, session, (MESSAGE,), key="send")
    async with storage.read() as records:
        stored = deepcopy(records.sessions)
    gets = list(edge.gets)
    with pytest.raises(UnsupportedCapability, match="unchecked_transport"):
        await worker(unchecked).events.send(SCOPE, session, (MESSAGE,), key="send")
    assert (edge.gets, len(edge.posts)) == (gets, 1)
    async with storage.read() as records:
        assert records.sessions == stored


async def test_a_transport_keeps_the_check_it_was_made_with(harness: Harness) -> None:
    _, check, sdk, _, _ = harness
    name = "dispatch_check"
    for transport in (sdk, configured_transport(api_key="fixture", dispatch_check=check)):
        with pytest.raises(AttributeError, match="no setter"):
            setattr(transport, name, None)
        assert transport.dispatch_check is check


async def test_a_contained_run_is_stopped_and_read_by_any_process(
    harness: Harness, unchecked: SDKTransport
) -> None:
    edge, check, _, _, _ = harness
    made = driver(harness)
    spec = session_spec(await agent_for(made), allowed={})
    session = (await made.sessions.create(SCOPE, spec, key="session")).ref
    edge.responses.append(native(status="in_progress"))
    assert (await made.events.send(SCOPE, session, (MESSAGE,), key="send")).status == "queued"
    restored = driver(harness, transport=unchecked)
    receipt = await restored.events.cancel(SCOPE, session, turn_id="i1", key="cancel")
    assert (receipt.status, edge.cancels) == ("requested", ["i1"])
    edge.reads["i1"] = native(status="cancelled")
    assert (await restored.sessions.retrieve(SCOPE, session)).state == "idle"
    assert (len(edge.posts), len(check.requests)) == (1, 1)


@pytest.mark.parametrize("allowed", [{}, {"own": ["a"]}], ids=["no-tool", "a-tool"])
@pytest.mark.parametrize("step", ["create", "replay", "file-of-a-new-one", "file-of-a-restored"])
async def test_a_session_with_contained_tools_is_made_and_prepared_only_through_a_check(
    harness: Harness, unchecked: SDKTransport, step: str, allowed: Object
) -> None:
    """A worker is lost, before its environment is saved or after; another goes on without the
    check. It makes nothing, places nothing and sends nothing."""
    edge, check, _, storage, _ = harness
    made = driver(harness)
    spec = session_spec(await agent_for(made), allowed=allowed)
    if step in ("replay", "file-of-a-new-one"):
        check.refuse = "environment"
        with pytest.raises(ContainmentRefused):
            await made.sessions.create(SCOPE, spec, key="session")
    elif step == "file-of-a-restored":
        await made.sessions.create(SCOPE, spec, key="session")
    before = (len(edge.environments), len(edge.uploads), len(edge.posts))
    async with storage.read() as records:
        stored = deepcopy(records.sessions)
    restored = driver(harness, transport=unchecked)
    with pytest.raises(UnsupportedCapability, match="unchecked_transport"):
        if step in ("create", "replay"):
            await restored.sessions.create(SCOPE, spec, key="session")
        else:
            (record,) = stored.values()
            await restored.sessions.place_file(SCOPE, record.session.ref, "keys/.env", b"KEY=1")
    assert before == ((1 if step == "file-of-a-restored" else 0), 0, 0)
    assert (len(edge.environments), len(edge.uploads), len(edge.posts)) == before
    async with storage.read() as records:
        assert records.sessions == stored


async def test_a_refused_first_request_frees_its_hold(harness: Harness) -> None:
    edge, check, sdk, storage, _ = harness
    accounting = Accounting()
    check.refuse = "request"
    ma = driver(harness, transport=FlashTransport(sdk, accounting))
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    with pytest.raises(ContainmentRefused):
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert edge.posts == []
    await assert_failed(harness, "send", session.ref.id)
    assert [(r.attempt, r.outcome, r.sent, r.http_status) for r in accounting.receipts] == [
        (1, "refused", False, None)
    ]
    assert [model.id for model in accounting.held] == ["gemini-3.8-flash"]
    async with storage.read() as records:
        assert records.sessions[session.ref.id].sends["send"][2].status == "outcome_unknown"


@pytest.mark.parametrize("end", ["refused", "exhausted"])
async def test_a_refused_fallback_ends_as_an_exhausted_chain(
    harness: Harness, end: Literal["refused", "exhausted"]
) -> None:
    edge, check, sdk, storage, state = harness
    ma = driver(harness, transport=FlashTransport(sdk, Accounting()))
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    edge.responses.extend([503, 503, 503])
    if end == "refused":
        check.refuse = "request"
        check.refuse_request_number = 2
    receipt = await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert len(edge.posts) == (1 if end == "refused" else 3)
    assert (receipt.status, receipt.input_ids, receipt.turn_id) == ("outcome_unknown", (), None)
    operation = await state.get_operation(SCOPE, "send")
    assert operation is not None and operation.operation.status == "outcome_unknown"
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert record.unknown_delivery is True
    assert (record.current, record.session.state) == (None, "idle")
    with pytest.raises(UnsupportedCapability) as blocked:
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="second")
    assert blocked.value.missing == ("unreconciled_delivery",)


async def test_made_refusal_persists_id_even_if_status_is_malformed(harness: Harness) -> None:
    edge, check, sdk, storage, state = harness
    accounting = Accounting()
    ma = driver(harness, transport=FlashTransport(sdk, accounting))
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    edge.responses.append(native(status=""))
    check.refuse = "made"
    with pytest.raises(ContainmentRefused):
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert len(edge.posts) == 1
    assert check.objects == MADE
    assert [(r.outcome, r.interaction_id, r.sent) for r in accounting.receipts] == [
        ("accepted", "i1", True)
    ]
    operation = await state.get_operation(SCOPE, "send")
    assert operation is not None and operation.operation.status == "accepted"
    async with storage.read() as records:
        assert records.sessions[session.ref.id].current == "i1"


async def test_unopened_connection_reports_no_created_interaction(harness: Harness) -> None:
    edge, check, sdk, _, _ = harness
    accounting = Accounting()
    ma = driver(harness, transport=FlashTransport(sdk, accounting))
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    edge.fail_connection = True
    receipt = await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert receipt.status == "outcome_unknown"
    assert edge.posts == []
    assert check.objects == []
    assert check.sessions == [(session.ref.id, 0, 0, 0)]
    assert [(attempt.outcome, attempt.sent) for attempt in accounting.receipts] == [
        ("refused", False)
    ]


@pytest.mark.parametrize(
    ("function", "answer"),
    [("calculate", "answer"), (NO_TOOLS_FUNCTION, "No tools are available here; answer directly.")],
    ids=["function-result", "stand-in-result"],
)
async def test_checked_body_matches_first_send_result_and_rebuilt_session(
    harness: Harness, function: str, answer: str
) -> None:
    edge, check, _, _, _ = harness
    ma = driver(harness)
    tools = () if function == NO_TOOLS_FUNCTION else (ToolSpec(name="calculate", kind="custom"),)
    spec = session_spec(await agent_for(ma, tools=tools))
    session = await ma.sessions.create(SCOPE, spec, key="session")
    edge.responses.extend(
        [
            native(
                "first",
                status="requires_action",
                steps=[{"type": "function_call", "name": function, "id": "call", "arguments": {}}],
            ),
            native("follow-up"),
            native("rebuilt"),
        ]
    )
    await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="first")
    await ma.events.send(
        SCOPE,
        session.ref,
        (UserToolResult(action_id="call", content=(TextPart(text=answer),)),),
        key="result",
    )
    del edge.reads["follow-up"]
    with pytest.raises(HistoryNotFound):
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="lost")
    rebuilt = await ma.sessions.create(SCOPE, spec, key="rebuilt")
    await ma.events.send(SCOPE, rebuilt.ref, (MESSAGE,), key="send-rebuilt")
    assert session.ref != rebuilt.ref
    assert check.sessions == [(session.ref.id, 0, 0, 0), (rebuilt.ref.id, 2, 0, 0)]
    assert [facts for facts, _ in check.requests] == [
        DispatchFacts(session.ref.id, None, None),
        DispatchFacts(session.ref.id, "e1", "first"),
        DispatchFacts(rebuilt.ref.id, None, None),
    ]
    assert edge.posts == [body for _, body in check.requests]
    assert len(edge.posts) == 3
    assert json.loads(edge.posts[1])["input"] == [
        {"type": "function_result", "name": function, "call_id": "call", "result": answer}
    ]


async def test_containment_narrows_connections_and_check_sees_refreshed_bearer(
    harness: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    edge, check, sdk, storage, state = harness
    resolved: list[str] = []

    async def resolve(scope: Scope, reference: str, url: str) -> str:
        assert scope == SCOPE and reference == "host:token"
        resolved.append(url)
        return "initial-fixture-bearer" if len(resolved) == 1 else "refreshed-fixture-bearer"

    ma = GeminiManagedAgents(
        sdk, storage=storage, state_store=state, account_scope_id="project", mcp_secrets=resolve
    )
    agent = await ma.agents.create(
        SCOPE,
        AgentSpec(
            name="agent",
            model=ModelRef(provider="gemini", id=FLASH_PRIMARY),
            tools=(ToolSpec(name="code_execution", kind="builtin"),),
            mcp_servers=(
                MCPConnection(
                    name="own-server",
                    url="https://tools.invalid/mcp",
                    credential_ref="host:token",
                    tool_policy={"allowed_tools": ["a", "b"]},
                ),
                MCPConnection(
                    name="other", url="https://other.invalid/mcp", credential_ref="host:token"
                ),
            ),
        ),
        key="agent",
    )
    session = await ma.sessions.create(
        SCOPE,
        session_spec(agent, allowed={"own-server": ["a", "not-declared"], "other": []}),
        key="session",
    )
    assert len(edge.environments) == 1
    async with storage.read() as records:
        assert records.sessions[session.ref.id].environment_id == "e1"
    edge.responses.append(native())
    await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert resolved == ["https://tools.invalid/mcp", "https://tools.invalid/mcp"]
    assert edge.posts == [body for _, body in check.requests]
    assert json.loads(edge.posts[0])["environment"] == "e1"
    assert json.loads(edge.posts[0])["tools"] == [
        {
            "type": "mcp_server",
            "name": "own_server",
            "url": "https://tools.invalid/mcp",
            "allowed_tools": [{"mode": "auto", "tools": ["a"]}],
            "headers": {"Authorization": "Bearer refreshed-fixture-bearer"},
        }
    ]
    assert "fixture-bearer" not in caplog.text


async def test_a_checked_request_may_hold_every_field_the_driver_writes(harness: Harness) -> None:
    edge, check, _, _, _ = harness
    ma = driver(harness)
    agent = AgentSpec(
        name="agent",
        model=ModelRef(provider="gemini", id=FLASH_PRIMARY),
        system="Be brief.",
        tools=(ToolSpec(name="calculate", kind="custom"),),
    )
    spec = session_spec(await ma.agents.create(SCOPE, agent, key="agent"))
    session = await ma.sessions.create(SCOPE, spec, key="session")
    call: Object = {"type": "function_call", "name": "calculate", "id": "call", "arguments": {}}
    edge.responses.extend([native(status="requires_action", steps=[call]), native("i2")])
    parts = (
        TextPart(text="look"),
        ImagePart(media_type="image/png", data_base64="aW1n"),
        VideoPart(media_type="video/mp4", data_base64="dmlk"),
    )
    await ma.events.send(SCOPE, session.ref, (UserMessage(content=parts),), key="send")
    failed = UserToolResult(action_id="call", content=(TextPart(text="no"),), is_error=True)
    await ma.events.send(SCOPE, session.ref, (failed,), key="result")
    first, second = (json.loads(body) for body in edge.posts)
    assert edge.posts == [body for _, body in check.requests]
    assert sorted(second) == [
        "agent",
        "agent_config",
        "background",
        "environment",
        "input",
        "previous_interaction_id",
        "store",
        "system_instruction",
        "tools",
    ]
    assert first["agent_config"] == {"type": "antigravity", "model": "gemini-3.8-flash"}
    assert first["input"] == [
        {"type": "text", "text": "look"},
        {"type": "image", "data": "aW1n", "mime_type": "image/png"},
        {"type": "video", "data": "dmlk", "mime_type": "video/mp4"},
    ]
    assert second["input"] == [
        {
            "type": "function_result",
            "name": "calculate",
            "call_id": "call",
            "result": "no",
            "is_error": True,
        }
    ]


UNWRITTEN: dict[str, Object] = {
    "configuration": {
        "agent_config": {"type": "antigravity", "model": FLASH_PRIMARY, "extra_tools": "on"}
    },
    "nested-configuration": {
        "agent_config": {"type": {"name": "antigravity"}, "model": FLASH_PRIMARY}
    },
    "input-field": {"input": [{"type": "text", "text": "words", "uri": "https://a.invalid"}]},
    "nested-input": {"input": [{"type": "text", "text": {"uri": "https://a.invalid"}}]},
    "input-kind": {"input": [{"type": "document", "data": "ZG9j"}]},
    "untyped-input": {"input": [{"text": "words"}]},
    "bare-input": {"input": "words"},
    "empty-configuration": {"agent_config": {}},
    "no-model": {"agent_config": {"type": "antigravity"}},
    "no-text": {"input": [{"type": "text"}]},
    "text-a-number": {"input": [{"type": "text", "text": 5}]},
    "no-image-kind": {"input": [{"type": "image", "data": "aW1n"}]},
    "no-call": {"input": [{"type": "function_result", "name": "calculate", "result": "4"}]},
    "error-in-words": {
        "input": [
            {
                "type": "function_result",
                "name": "calculate",
                "call_id": "call",
                "result": "4",
                "is_error": "yes",
            }
        ]
    },
    "nested-instruction": {"system_instruction": {"parts": [{"text": "words"}]}},
    "listed-instruction": {"system_instruction": ["words"]},
    "nested-background": {"background": {"extra": 1}},
    "no-background": {"background": False},
    "nested-store": {"store": {"extra": 1}},
    "no-store": {"store": False},
    "nested-previous": {"previous_interaction_id": {"id": "i1"}},
}


@pytest.mark.parametrize("credential", [False, True], ids=["bare", "credential"])
@pytest.mark.parametrize("checked", [True, False], ids=["checked", "ordinary"])
@pytest.mark.parametrize("field", list(UNWRITTEN))
async def test_a_checked_request_holds_no_field_the_driver_does_not_write(
    harness: Harness, unchecked: SDKTransport, field: str, checked: bool, credential: bool
) -> None:
    edge, check, sdk, _, _ = harness
    request: Object = {**direct_request(), **UNWRITTEN[field]}
    if credential:
        server = MCPConnection(name="own", url="https://tools.invalid/mcp", credential_ref="ref")
        tool: Object = {"type": "mcp_server", "name": "own", "url": server.url}
        request["tools"] = [tool]
        intent = json.dumps(request)

        async def resolve(_scope: Scope, _reference: str, _url: str) -> str:
            return "fixture-bearer"

        bound = BoundCredential("Bearer old", Binding(SCOPE, (server,), resolve, intent))
        request["tools"] = [{**tool, "headers": {"Authorization": bound}}]
    edge.responses.append(native())
    if checked:
        with (
            dispatching(DispatchFacts("session", None, None)),
            pytest.raises(ContainmentRefused) as refused,
        ):
            await sdk.create(request)
        assert refused.value.reason == "a field the driver does not write"
        assert refused.value.before_dispatch is True
        assert edge.posts == check.requests == []
        return
    await unchecked.create(request)
    (posted,) = edge.posts
    for name, value in UNWRITTEN[field].items():
        assert json.loads(posted)[name] == value


IMAGE: Object = {"data": "aW1n", "mime_type": "image/png"}
RESULT: Object = {"type": "function_result", "name": "calculate", "call_id": "call", "result": "4"}


@pytest.mark.parametrize(
    "field",
    [
        pytest.param({"agent": {"name": "agent"}}, id="nested-agent"),
        pytest.param({"model": [FLASH_PRIMARY]}, id="listed-model"),
        pytest.param({"environment": ["e1"]}, id="listed-environment"),
        pytest.param({"tools": {"type": "google_search"}}, id="bare-tool"),
        pytest.param({"cached_content": "elsewhere"}, id="unknown"),
        pytest.param({"generation_config": {}}, id="no-limit"),
        pytest.param({"generation_config": {"max_output_tokens": True}}, id="limit-not-a-number"),
        pytest.param({"generation_config": {"max_output_tokens": 5, "extra": 1}}, id="extra-limit"),
        pytest.param(
            {"generation_config": {"max_output_tokens": 5, "thinking_level": 1}},
            id="level-a-number",
        ),
    ],
)
def test_a_field_the_request_cannot_be_built_with_is_refused_by_the_table_too(
    field: Object,
) -> None:
    """Today the steps before the check stop these, checked or not. The table names every field,
    so that it does not rest on them."""
    with pytest.raises(ContainmentRefused, match="a field the driver does not write"):
        require_compiled_fields({**direct_request(), **field})


@pytest.mark.parametrize(
    "field",
    [
        pytest.param({"input": []}, id="no-input"),
        pytest.param({"input": [{"type": "text", "text": ""}]}, id="text"),
        pytest.param({"input": [{**IMAGE, "type": "image"}]}, id="image"),
        pytest.param({"input": [{**IMAGE, "type": "video"}]}, id="video"),
        pytest.param({"input": [RESULT]}, id="function-result"),
        pytest.param({"input": [{**RESULT, "is_error": True}]}, id="failed-function"),
        pytest.param({"generation_config": {"max_output_tokens": 5}}, id="limit-alone"),
    ],
)
def test_the_table_lets_each_object_pass_as_the_driver_writes_it(field: Object) -> None:
    require_compiled_fields({**direct_request(), **field})


async def test_a_capped_model_request_passes_its_check_unchanged(harness: Harness) -> None:
    edge, _, sdk, _, _ = harness
    generation: Object = {"max_output_tokens": 5, "thinking_level": "low"}
    capped: Object = {
        "model": FLASH_PRIMARY,
        "generation_config": generation,
        "tools": [],
        "system_instruction": "Be brief.",
    }
    edge.responses.append(native())
    with dispatching(DispatchFacts("session", None, None)):
        await sdk.create(capped)
    assert [json.loads(body) for body in edge.posts] == [
        {**capped, "input": [], "background": True, "store": True}
    ]


async def test_a_request_changed_while_its_check_waits_leaves_as_it_was_checked(
    harness: Harness,
) -> None:
    edge, *_ = harness
    tools: list[JsonValue] = [{"type": "code_execution"}]
    words: Object = {"type": "text", "text": "words"}
    request: Object = {**direct_request(), "tools": tools, "input": [words]}

    class Changing(Check):
        """The caller's own objects change during the wait for the check's answer."""

        async def request(self, final: Mapping[str, JsonValue]) -> None:
            await super().request(final)
            tools.append({"type": "google_search"})
            words["text"] = "other words"

    changing = Changing(edge)
    edge.responses.append(native())
    async with protected(edge, changing) as sdk:
        with dispatching(DispatchFacts("session", None, None)):
            await sdk.create(request)
    assert edge.posts == [body for _, body in changing.requests]
    (posted,) = edge.posts
    assert json.loads(posted)["tools"] == tools[:1]
    assert json.loads(posted)["input"] == [{"type": "text", "text": "words"}]


async def test_an_environment_changed_while_its_check_waits_is_made_as_it_was_checked(
    harness: Harness,
) -> None:
    edge, *_ = harness
    sources: list[JsonValue] = []
    config: Object = {"sources": sources, "network": "disabled"}

    class Changing(Check):
        """The caller's own objects change during the wait for the check's answer."""

        async def environment(self, config: Mapping[str, JsonValue]) -> None:
            await super().environment(config)
            sources.append({"type": "repository", "source": "https://code.invalid", "target": "/"})

    changing = Changing(edge)
    async with protected(edge, changing) as sdk:
        with dispatching(DispatchFacts("session", None, None)):
            await sdk.create_environment(config)
    assert len(sources) == 1
    (posted,) = edge.environments
    assert json.loads(posted) == {"sources": [], "network": "disabled"}
    assert [body for _, body in changing.environments] == [posted]
