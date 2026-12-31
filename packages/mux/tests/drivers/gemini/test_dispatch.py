"""Final dispatch checks exercised through the pinned SDK and session store."""

import json
from collections import deque
from collections.abc import AsyncIterator, Mapping
from typing import Literal

import httpx
import pytest
from mux.contracts.actions import UserMessage, UserToolResult
from mux.contracts.events import TextPart
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ModelRef, Scope
from mux.contracts.resources import Agent, AgentSpec, MCPConnection, SessionSpec, ToolSpec
from mux.drivers.gemini import GeminiManagedAgents
from mux.drivers.gemini.flash import FLASH_PRIMARY, FlashTransport
from mux.drivers.gemini.transport import (
    NO_TOOLS_FUNCTION,
    DispatchFacts,
    Object,
    SDKTransport,
    Transport,
    dispatch_facts,
)
from mux.errors import ContainmentRefused, HistoryNotFound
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
    refuse: Literal["request", "environment", "upload"] | None = None
    refuse_request_number = 1

    def __init__(self) -> None:
        self.requests: list[tuple[DispatchFacts, bytes]] = []
        self.environments: list[tuple[DispatchFacts, bytes]] = []
        self.uploads: list[tuple[DispatchFacts, str, str, bytes]] = []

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

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "POST" and path.endswith("/environments"):
            self.environments.append(request.content)
            return httpx.Response(200, json={"id": "e1"})
        if request.method == "PUT" and "/files/" in path:
            self.uploads.append(request.content)
            return httpx.Response(200, json={})
        if request.method == "POST" and path.endswith("/interactions"):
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
    edge, check = Edge(), Check()
    with build_gemini_client(transport=httpx.MockTransport(edge.handle)) as client:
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
    harness: Harness, refuse_fallback: bool
) -> None:
    edge, check, sdk, _, _ = harness
    accounting = Accounting()
    ma = driver(harness, transport=FlashTransport(sdk, accounting))
    session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
    edge.responses.append(503)
    if refuse_fallback:
        check.refuse = "request"
        check.refuse_request_number = 2
        with pytest.raises(ContainmentRefused):
            await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
        assert len(edge.posts) == 1
        assert [(r.outcome, r.sent) for r in accounting.receipts] == [
            ("refused", True),
            ("refused", False),
        ]
        await assert_failed(harness, "send", session.ref.id)
    else:
        edge.responses.append(native())
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
        assert len(edge.posts) == 2
        assert [(r.outcome, r.sent) for r in accounting.receipts] == [
            ("refused", True),
            ("accepted", True),
        ]
    assert edge.posts == [body for _, body in check.requests][: len(edge.posts)]
    assert [json.loads(body)["agent_config"]["model"] for _, body in check.requests] == [
        "gemini-3.8-flash",
        "gemini-flash-latest",
    ]
    assert [facts for facts, _ in check.requests] == [DispatchFacts(session.ref.id, None, None)] * 2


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
    edge.responses.append(native())
    await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
    assert resolved == ["https://tools.invalid/mcp", "https://tools.invalid/mcp"]
    assert edge.posts == [body for _, body in check.requests]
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
