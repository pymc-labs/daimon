"""Final dispatch checks exercised through the pinned SDK and session store."""

import asyncio
import json
from collections import deque
from collections.abc import AsyncIterator, Mapping
from typing import Literal

import httpx
import pytest
from mux.contracts.actions import UserMessage, UserToolResult
from mux.contracts.events import TextPart
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ModelRef, Scope, SkillRef
from mux.contracts.resources import (
    Agent,
    AgentSpec,
    MCPConnection,
    SessionSpec,
    SkillUpload,
    ToolSpec,
)
from mux.drivers.gemini import GeminiManagedAgents
from mux.drivers.gemini.flash import FLASH_PRIMARY, FlashAttempt, FlashTransport
from mux.drivers.gemini.transport import (
    NO_TOOLS_FUNCTION,
    DispatchFacts,
    Object,
    SDKTransport,
    Transport,
    dispatch_facts,
    dispatching,
)
from mux.errors import ContainmentRefused, HistoryNotFound, ProviderError
from mux.profiles.gemini import CONTAINED_TOOLS, SESSION_NAMESPACE
from mux.state.memory import MemoryStateStore
from mux.testing.drivers.gemini.accounting import Accounting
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

    def __init__(self, edge: "Edge") -> None:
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


class Edge:
    """Synthetic replies at the HTTP edge, with request bytes kept independently."""

    def __init__(self) -> None:
        self.posts: list[bytes] = []
        self.environments: list[bytes] = []
        self.uploads: list[bytes] = []
        self.responses: deque[Object | int] = deque()
        self.reads: dict[str, Object] = {}
        self.fail_connection = False
        self.answered = asyncio.Event()
        self.deliver_response: asyncio.Event | None = None

    async def handle(self, request: httpx.Request) -> httpx.Response:
        response = self.reply(request)
        if self.deliver_response is not None and request.method == "POST":
            self.answered.set()
            await self.deliver_response.wait()
        return response

    def reply(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "POST" and path.endswith("/environments"):
            self.environments.append(request.content)
            return httpx.Response(200, json={"id": "e1"})
        if request.method == "PUT" and "/files/" in path:
            self.uploads.append(request.content)
            return httpx.Response(200, json={})
        if request.method == "POST" and path.endswith("/interactions"):
            if self.fail_connection:
                raise httpx.ConnectError("connection refused", request=request)
            self.posts.append(request.content)
            reply = self.responses.popleft()
            if isinstance(reply, int):
                return httpx.Response(
                    reply, json={"error": {"code": reply, "message": "Unavailable"}}
                )
            self.reads[str(reply["id"])] = reply
            return httpx.Response(200, json=reply)
        if request.method == "GET" and "/interactions/" in path:
            saved = self.reads.get(path.rsplit("/", 1)[-1])
            return httpx.Response(200, json=saved) if saved is not None else httpx.Response(404)
        raise AssertionError("Unexpected provider operation")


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
        assert check.objects == [("interaction", "i1", "002566d0de0c598e")]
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
        assert check.objects == [("interaction", "i1", "002566d0de0c598e")]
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
    assert check.objects == [("interaction", "i1", "002566d0de0c598e")]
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
        assert check.objects == [("interaction", "i1", "002566d0de0c598e")]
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
            assert check.objects == [("interaction", "i1", "002566d0de0c598e")]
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
    assert check.objects == [("interaction", "i1", "002566d0de0c598e")]
    assert [(r.outcome, r.interaction_id, r.sent) for r in accounting.receipts] == [
        ("accepted", "i1", True)
    ]


async def test_made_precedes_validation_of_other_reply_fields(harness: Harness) -> None:
    edge, check, _, _, _ = harness
    # The protected decoder refuses a transform in an unexpected position.
    edge.responses.append(native(network={"transform": {"Authorization": "fixture"}}))
    with build_gemini_client(
        transport=httpx.MockTransport(edge.handle), api_key="dispatch-fixture-key"
    ) as client:
        async with client.aio:
            checked = SDKTransport(client, protect_storage_credentials=True, dispatch_check=check)
            with (
                dispatching(DispatchFacts("session", None, None)),
                pytest.raises(ProviderError) as error,
            ):
                await checked.create(direct_request())
    assert error.value.category == "permission"
    assert check.objects == [("interaction", "i1", "002566d0de0c598e")]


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
    assert check.objects == [("interaction", "i1", "002566d0de0c598e")]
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
