"""Final dispatch checks exercised through the pinned SDK and session store."""

import asyncio
import json
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, Literal

import httpx
import pytest
from mux.contracts.actions import UserMessage, UserToolResult
from mux.contracts.events import TextPart
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ModelRef, ResourceRef, Scope, SkillRef
from mux.contracts.receipts import OperationStatus
from mux.contracts.resources import (
    Agent,
    AgentSpec,
    MCPConnection,
    SessionSpec,
    SkillUpload,
    ToolSpec,
)
from mux.drivers.gemini import DispatchCheck, DispatchFacts, GeminiManagedAgents, dispatch_facts
from mux.drivers.gemini.flash import FLASH_PRIMARY, FlashAttempt, FlashTransport
from mux.drivers.gemini.mcp_auth import RedactedCredential
from mux.drivers.gemini.storage import ALL, Keys, Records
from mux.drivers.gemini.transport import (
    NO_TOOLS_FUNCTION,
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
from mux.testing.drivers.gemini.edge import Edge
from mux.testing.drivers.gemini.fake import MemoryStorage
from mux.testing.isolated_sdk import build_gemini_client
from pydantic import JsonValue

from .test_core import MESSAGE, SCOPE, THREAD, native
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
        self.environments: list[tuple[DispatchFacts, bytes]] = []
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
        self.environments.append((self.facts(), wire_bytes(config)))
        if self.refuse == "environment":
            raise ContainmentRefused(self.facts().session_id, "environment")

    async def upload(self, environment_id: str, path: str, archive: bytes) -> None:
        self.uploads.append((self.facts(), environment_id, path, archive))
        if self.refuse == "upload":
            raise ContainmentRefused(self.facts().session_id, "archive")


# A first turn's reply also names the environment the interaction made for itself.
MADE = [
    ("interaction", "i1", "002566d0de0c598e"),
    ("environment", "e1", "002566d0de0c598e"),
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
    with pytest.raises(ContainmentRefused):
        if kind == "environment":
            await ma.sessions.create(SCOPE, session_spec(agent, allowed={}), key="session")
        elif kind == "private-file":
            session = await ma.sessions.create(SCOPE, session_spec(agent), key="session")
            await ma.sessions.place_file(SCOPE, session.ref, "private/local", b"private bytes")
        else:
            session = await ma.sessions.create(SCOPE, session_spec(agent), key="session")
            edge.responses.append(native())
            await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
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


async def test_skill_preparation_uses_facts_from_before_archive_read(harness: Harness) -> None:
    edge, check, _, storage, _ = harness

    class FilesChangingSession(Files):
        async def __call__(self, scope: Scope, skill: SkillRef) -> SkillUpload:
            async with storage.transaction() as records:
                (record,) = records.sessions.values()
                record.current = "changed-after-lock"
            return await super().__call__(scope, skill)

    ma = driver(harness, files=FilesChangingSession(LARGE))
    (pin,) = await pins(ma, LARGE)
    spec = session_spec(await agent_for(ma)).model_copy(update={"skills": (pin,)})
    check.refuse = "environment"
    with pytest.raises(ContainmentRefused):
        await ma.sessions.create(SCOPE, spec, key="session")
    async with storage.read() as records:
        (record,) = records.sessions.values()
    assert record.current == "changed-after-lock"
    assert [facts for facts, _ in check.environments] == [
        DispatchFacts(record.session.ref.id, None, None)
    ]
    assert edge.environments == []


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
    assert refused.value.resource_id == "i1"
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
                storage_tokens={RedactedCredential("storage-fixture-token")},
                mcp_tokens={RedactedCredential("mcp-fixture-token")},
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


async def test_an_unknown_model_after_the_id_never_loses_the_acceptance(harness: Harness) -> None:
    edge, _, sdk, storage, state = harness
    ma = GeminiManagedAgents(
        sdk,
        storage=storage,
        state_store=state,
        account_scope_id="project",
        model_for_interaction=lambda _: None,
    )
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    edge.responses.append(native())
    with pytest.raises(ProviderError) as error:
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert error.value.native_code == "unknown_selected_model"
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert (record.current, record.unknown_delivery) == ("i1", False)
    assert record.session.state == "running"
    assert record.interaction_models == {}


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


async def test_an_accounting_failure_after_a_create_never_loses_the_acceptance(
    harness: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    edge, check, sdk, storage, state = harness
    accounting = FailingAccounting()
    ma = driver(harness, transport=FlashTransport(sdk, accounting))
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    edge.responses.append(native())
    with pytest.raises(RuntimeError, match="^receipt store is down$"):
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert check.objects == MADE
    operation = await state.get_operation(SCOPE, "send")
    assert operation is not None and operation.operation.status == "accepted"
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert (record.current, record.unknown_delivery) == ("i1", False)
    # The reply itself was sound, so it is observed as usual.
    assert (record.session.state, record.environment_id) == ("idle", "e1")
    assert [model.id for model in accounting.held] == ["gemini-3.8-flash"]
    assert accounting.receipts == []
    assert "gemini_attempt_receipt_failed attempt=1 outcome=accepted" in caplog.text
    repeated = await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert repeated == record.sends["send"][2]
    assert len(edge.posts) == 1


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
    assert storage.kept == [not checked]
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
    assert check.objects == MADE[:1]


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


@pytest.mark.parametrize("path", ["skill", "private-file"])
async def test_an_unsafe_environment_id_stops_preparation(
    harness: Harness, path: Literal["skill", "private-file"]
) -> None:
    edge, check, _, storage, _ = harness
    ma = driver(harness, files=Files(LARGE))
    (pin,) = await pins(ma, LARGE)
    spec = session_spec(await agent_for(ma))
    if path == "skill":
        spec = spec.model_copy(update={"skills": (pin,)})
    edge.environment = {"id": "id-dispatch-fixture-key"}
    with pytest.raises(ProviderError) as error:
        session = await ma.sessions.create(SCOPE, spec, key="session")
        await ma.sessions.place_file(SCOPE, session.ref, "private/local", b"private bytes")
    assert (error.value.category, error.value.retryable, error.value.native_code) == (
        "upstream",
        False,
        "unsafe_identity",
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


@pytest.mark.parametrize("secret", SECRETS)
@pytest.mark.parametrize("kind", ["interaction", "environment", "self_hosted"])
async def test_an_id_holding_a_secret_is_refused_and_never_reported(
    harness: Harness, kind: str, secret: str, caplog: pytest.LogCaptureFixture
) -> None:
    edge, check, _, _, _ = harness
    edge.responses.append(native(f"id-{secret}"))
    edge.environment = {"id": f"id-{secret}", "environment_key": "worker-fixture-key"}
    async with protected(edge, check) as sdk:
        with pytest.raises(ProviderError) as error:
            await created(sdk, kind)
    assert (error.value.category, error.value.retryable, error.value.native_code) == (
        "upstream",
        False,
        "unsafe_identity",
    )
    assert secret not in str(error.value) and secret not in caplog.text
    assert check.objects == []


async def test_an_unsafe_interaction_id_leaves_the_delivery_unknown(harness: Harness) -> None:
    edge, check, sdk, storage, state = harness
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
    assert check.objects == []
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
        ("e2", True),
    ],
    ids=["inline", "absent", "same", "different"],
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
    assert check.objects == (MADE if reported else MADE[:1])
    if refuse:
        assert isinstance(completion.error, ContainmentRefused)
        assert completion.error.resource_id == "i1"


async def test_an_unsafe_inline_environment_id_keeps_the_acceptance(harness: Harness) -> None:
    edge, check, _, storage, state = harness
    ma = driver(harness)
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    edge.responses.append(native(environment_id="id-dispatch-fixture-key"))
    with pytest.raises(ProviderError) as error:
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert error.value.native_code == "unsafe_identity"
    assert check.objects == MADE[:1]
    operation = await state.get_operation(SCOPE, "send")
    assert operation is not None and operation.operation.status == "accepted"
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    assert (record.current, record.environment_id, record.unknown_delivery) == ("i1", None, False)
    assert record.session.state == "running"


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
        ("interaction", "i1", "002566d0de0c598e"),
        ("environment", "e2", "002566d0de0c598e"),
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
