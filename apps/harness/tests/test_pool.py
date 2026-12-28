"""The pool manager on `FakeRuntime`: auth, routing, lifecycle, limits, adoption, orphans, retention,
and the provider keys it keeps from the containers.

Each started "container" is the real harness app served on the conversation's Unix socket.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import shutil
import stat
import tempfile
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Literal

import httpx
import pytest
import uvicorn
from daimon.testing.eventually import eventually
from daimon_harness import pool as pool_module
from daimon_harness.auth import Authenticator
from daimon_harness.catalog import Catalog
from daimon_harness.model_adapter import ModelAdapter
from daimon_harness.pi_adapter import PiModelAdapter
from daimon_harness.pool import (
    BUSY_GRACE_S,
    GENERATION_KEEP_S,
    MODEL_REQUESTS,
    SPARE_KEEP_S,
    Pool,
    PoolConfig,
    _every,
    claim_run_root,
    container_env,
    create_pool_apps,
    passed_environment,
    socket_groups,
)
from daimon_harness.pool_keys import derive, load_secret
from daimon_harness.pool_runtime import CONV_TARGET, FakeRuntime, Limits, PoolRuntimeError
from daimon_harness.providers import ProviderRegistry, load_registry
from daimon_harness.relay import (
    MAX_BODY_BYTES,
    USAGE_UNKNOWN,
    VIDEO_BODY_BYTES,
    lookups,
    provider_auth,
)
from daimon_harness.service import capabilities, create_app
from fastapi import HTTPException
from mux.drivers.selfhosted.transport import sandbox_id
from mux.drivers.selfhosted.wire import IF_ROOM, ModelEntry
from mux.testing.fake_model_server import say
from mux.testing.fake_model_server.runner import serve
from starlette.requests import ClientDisconnect, Request
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from .conftest import FakeModelAdapter, turn
from .test_pi_turns import REQUEST, SETTLED, Fake, of, session
from .test_pi_turns import reply as pi_reply
from .test_service import stream_events

HOST_TOKEN = "host-token-0123"
OPERATOR_CREDENTIAL = "operator-credential-4567"
UPSTREAM_KEY = "sk-upstream-key-89ab"
EXTRA_HEADER = "operator-header-cdef"
SECRET = bytes(range(32))
KEY = sandbox_id("session-1")
JSON = {"Accept": "application/json"}
SSE = {"Accept": "text/event-stream"}
PROVIDERS = """
[[provider]]
id = "local"
api = "chat_completions"
base_url = "http://upstream.test/v1"
key_env = "LOCAL_KEY"
headers = { x-extra = "operator-header-cdef" }
quiet_efforts = { tiny = "none" }
price = "free"
[[provider.model]]
id = "tiny"
[[provider]]
id = "msgs"
api = "messages"
base_url = "http://upstream.test"
key_env = "LOCAL_KEY"
auth = "x_api_key"
[[provider.model]]
id = "m"
[[provider]]
id = "resp"
api = "responses"
base_url = "http://upstream.test/openai/v1"
key_env = "LOCAL_KEY"
auth = "api_key"
[[provider.model]]
id = "m"
"""
CHAT_REPLY = {
    "choices": [{"message": {"role": "assistant", "content": "hi"}, "finish_reason": "stop"}],
    "usage": {"prompt_tokens": 7, "completion_tokens": 3},
}


def key(n: int) -> str:
    return sandbox_id(f"session-{n}")


def events(n: int = 1) -> str:
    return f"/v0/sessions/session-{n}/events?session_id=session-{n}"


def turn_for(n: int, mode: str) -> dict[str, object]:
    return {**turn(mode), "session_id": f"session-{n}"}


@dataclass
class Seen:
    key: str
    path: str
    headers: dict[str, str]


@dataclass
class Containers:
    """The launcher: serves the harness app on the conversation's socket, recording requests."""

    root: Path
    seen: list[Seen] = field(default_factory=list[Seen])
    started: list[str] = field(default_factory=list[str])
    broken: bool = False
    held: set[tuple[str, str]] = field(default_factory=set[tuple[str, str]])
    """Each key's paths that do not answer while they are here, and "launch" for its start."""
    adapter: Callable[[Mapping[str, str]], ModelAdapter] = lambda env: FakeModelAdapter()

    async def launch(self, key: str, env: Mapping[str, str]) -> Callable[[], Awaitable[None]]:
        self.started.append(key)
        if self.broken:

            async def nothing() -> None: ...

            return nothing
        await self.wait(key, "launch")
        app = create_app(
            home=self.root / "homes" / key, token=env["HARNESS_TOKEN"], adapter=self.adapter(env)
        )
        path = self.root / "run" / "conv" / key / "harness.sock"
        path.unlink(missing_ok=True)
        server = uvicorn.Server(
            uvicorn.Config(self.recording(app, key), uds=str(path), log_level="error")
        )
        task = asyncio.create_task(server.serve())
        async with asyncio.timeout(10):
            while not server.started:
                if task.done():
                    await task
                await asyncio.sleep(0.01)

        async def stop() -> None:
            self.held = {(held, path) for held, path in self.held if held != key}
            server.should_exit = True
            await asyncio.wait_for(task, timeout=10)

        return stop

    async def wait(self, key: str, path: str) -> None:
        while (key, path) in self.held:
            await asyncio.sleep(0.01)

    def recording(self, app: ASGIApp, key: str) -> ASGIApp:
        async def wrapped(scope: Scope, receive: Receive, send: Send) -> None:
            if scope["type"] == "http":
                headers = {k.decode(): v.decode() for k, v in scope["headers"]}
                self.seen.append(Seen(key, scope["path"], headers))
                await self.wait(key, scope["path"])
            await app(scope, receive, send)

        return wrapped


@dataclass
class Upstream:
    """The real providers, as the manager reaches them."""

    seen: list[httpx.Request] = field(default_factory=list[httpx.Request])
    answer: Callable[[httpx.Request], httpx.Response] = lambda _: httpx.Response(
        200, json=CHAT_REPLY
    )
    live: bool = False  # reach real servers (on loopback) instead

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.seen.append(request)
        return self.answer(request)

    def client(self) -> httpx.AsyncClient:
        if self.live:
            return httpx.AsyncClient()
        return httpx.AsyncClient(transport=httpx.MockTransport(self.handle))


class Clock:
    def __init__(self) -> None:
        self.now = time.time()

    def __call__(self) -> float:
        return self.now


@dataclass
class Setup:
    pool: Pool
    runtime: FakeRuntime
    containers: Containers
    clock: Clock
    client: httpx.AsyncClient
    conversations: httpx.AsyncClient
    upstream: Upstream
    registry: ProviderRegistry
    root: Path

    def nonce(self, key: str) -> str:
        return self.runtime.containers[key].nonce

    def token(self, key: str, purpose: Literal["pool", "harness"] = "harness") -> str:
        return derive(SECRET, purpose, key, self.nonce(key))


@pytest.fixture
def root() -> Iterator[Path]:
    # Short: a Unix socket path must fit in 108 bytes.
    path = Path(tempfile.mkdtemp(prefix="pool", dir="/tmp"))
    for name in ("run/shared", "run/conv", "run/named", "run/homes", "checkpoints/homes"):
        (path / name).mkdir(parents=True)
    (path / "providers.toml").write_text(PROVIDERS)
    yield path
    shutil.rmtree(path)


@pytest.fixture(autouse=True)
def no_secret_logged(caplog: pytest.LogCaptureFixture) -> Iterator[None]:
    caplog.set_level("DEBUG")
    yield
    stages = ("setup", "call", "teardown")
    text = "\n".join(r.getMessage() for stage in stages for r in caplog.get_records(stage))
    for secret in (HOST_TOKEN, OPERATOR_CREDENTIAL, SECRET.hex(), UPSTREAM_KEY, EXTRA_HEADER):
        assert secret not in text, "a secret reached a log line"
    assert not re.search(r"[0-9a-f]{64}", text), "a derived token reached a log line"


def refuse(request: httpx.Request) -> httpx.Response:
    raise AssertionError("the pool made a network call")


def make_pool(
    setup_root: Path, runtime: FakeRuntime, clock: Clock, upstream: Upstream, **config: Any
) -> Pool:
    keys = {"LOCAL_KEY": UPSTREAM_KEY, "PROOF_KEY": UPSTREAM_KEY}
    registry = load_registry({"HARNESS_PROVIDERS_FILE": str(setup_root / "providers.toml"), **keys})
    environ = {"HARNESS_MCP_CRED_GITHUB": OPERATOR_CREDENTIAL, "HARNESS_TOKEN": HOST_TOKEN}
    catalog = Catalog(
        registry,
        setup_root / "run" / "models-cache.json",
        httpx.AsyncClient(transport=httpx.MockTransport(refuse)),
        environ={},
    )
    return Pool(
        runtime,
        PoolConfig(
            run_root=setup_root / "run",
            checkpoint_root=setup_root / "checkpoints",
            start_timeout_s=10,
            poll_s=0.01,
            **config,
        ),
        SECRET,
        catalog,
        passed_environment(environ),
        clock,
        upstream.client(),
        provider_auth(registry, keys),
    )


@asynccontextmanager
async def serve_pool(
    pool: Pool, upstream: Upstream
) -> AsyncIterator[tuple[httpx.AsyncClient, httpx.AsyncClient]]:
    """Clients for the host app and the conversation app. The conversation app is also served
    on `shared/pool.sock`, where the containers reach it."""
    completions = pool.completions(pool.config.run_root.parent / "manager", upstream.client())
    host, conversations = create_pool_apps(pool, completions, Authenticator(HOST_TOKEN), "test")
    socket_path = pool.config.run_root / "shared" / "pool.sock"
    socket_path.unlink(missing_ok=True)
    server = uvicorn.Server(uvicorn.Config(conversations, uds=str(socket_path), log_level="error"))
    task = asyncio.create_task(server.serve())
    try:
        async with (
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=host),
                base_url="http://pool",
                headers={"Authorization": f"Bearer {HOST_TOKEN}"},
                timeout=30,
            ) as client,
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=conversations), base_url="http://pool"
            ) as direct,
        ):
            yield client, direct
    finally:
        server.should_exit = True
        await asyncio.wait_for(task, timeout=10)
        await completions.close()


@asynccontextmanager
async def running(
    root: Path, upstream: Upstream | None = None, **config: Any
) -> AsyncIterator[Setup]:
    containers = Containers(root)
    runtime = FakeRuntime(launcher=containers.launch)
    clock = Clock()
    upstream = upstream or Upstream()
    pool = make_pool(root, runtime, clock, upstream, **config)
    try:
        async with serve_pool(pool, upstream) as (client, direct):
            yield Setup(
                pool, runtime, containers, clock, client, direct, upstream, pool.registry, root
            )
    finally:
        await pool.stop()
        await pool.catalog.close()
        await pool.upstream.aclose()


@pytest.fixture
async def setup(root: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Setup]:
    monkeypatch.setenv("HARNESS_CONFIRM_TOOLS", "")
    async with running(root) as started:
        yield started


async def name_model(setup: Setup, model: str, n: int = 1) -> None:
    """A turn naming `model`: only then may the conversation's container ask for it."""
    turn_body = {**turn_for(n, "hello"), "model": model}
    await setup.client.post(f"/v0/turns?session_id=session-{n}", json=turn_body, headers=JSON)


async def until_state(setup: Setup, key: str, expected: str) -> None:
    async with asyncio.timeout(5):
        while await setup.pool.state(setup.pool.conversations[key]) != expected:
            await asyncio.sleep(0.01)


async def test_routes_need_the_harness_token_and_nothing_else(setup: Setup) -> None:
    await setup.client.get(events())
    derived = setup.token(KEY)
    for headers in ({"Authorization": ""}, {"Authorization": f"Bearer {derived}"}):
        for method, path in (("GET", "/v0/healthz"), ("GET", events()), ("GET", "/v0/models")):
            reply = await setup.client.request(method, path, headers=headers)
            assert reply.status_code == 401, f"{path} must refuse a caller without the host token"
            assert HOST_TOKEN not in reply.text and derived not in reply.text
    assert (await setup.client.get("/readiness", headers={"Authorization": ""})).json() == {
        "ready": True
    }
    assert (await setup.client.post("/invocations", json={})).status_code == 404


async def test_session_routes_need_one_session_id_that_matches_the_path(setup: Setup) -> None:
    cases = [
        ("GET", "/v0/sessions/session-1/events", "session_required"),
        ("GET", "/v0/sessions/session-1/events?session_id=session-2", "session_mismatch"),
        ("POST", "/v0/turns?session_id=session-1&session_id=session-2", "session_required"),
        ("POST", "/v0/turns/turn-1/cancel", "session_required"),
    ]
    for method, path, detail in cases:
        reply = await setup.client.request(method, path)
        assert (reply.status_code, reply.json()["detail"]) == (400, detail), path
    assert setup.containers.started == [], "a refused request must not start a container"


async def test_a_turn_runs_in_its_own_container_behind_a_derived_bearer(setup: Setup) -> None:
    reply = await setup.client.post(
        "/v0/turns?session_id=session-1",
        json=turn("hello"),
        headers={**SSE, "X-Daimon-MCP-Authorization": "Bearer mcp-grant"},
    )
    assert reply.status_code == 200 and reply.headers["content-type"].startswith(
        "text/event-stream"
    ), "the event stream passes through"
    assert "turn_ended" in reply.text
    assert setup.containers.started == [KEY], "the key is the manager's digest of the session"
    (seen,) = [s for s in setup.containers.seen if s.path == "/v0/turns"]
    assert seen.headers["authorization"] == f"Bearer {setup.token(KEY)}"
    assert seen.headers["x-daimon-mcp-authorization"] == "Bearer mcp-grant"
    assert not any(HOST_TOKEN in v for s in setup.containers.seen for v in s.headers.values())
    env = setup.runtime.containers[KEY].env
    assert env == container_env(
        SECRET,
        KEY,
        setup.nonce(KEY),
        {"HARNESS_MCP_CRED_GITHUB": OPERATOR_CREDENTIAL, "HARNESS_DISK_MB": "10240"},
    ) | {"HARNESS_PROVIDERS_FILE": f"{CONV_TARGET}/providers.json"}, (
        "the container environment is the fixed template"
    )
    assert not any(
        part in value for value in env.values() for part in (HOST_TOKEN, "session-1", "Help")
    ), "neither the host token nor a request field reaches the container"
    reply = await setup.client.get(events())
    assert [e["type"] for e in reply.json()["events"]][-1] == "turn_ended"
    assert setup.containers.started == [KEY], "a running conversation is reused"


@pytest.mark.parametrize(
    ("pin", "url", "status"),
    [
        (None, "https://mcp.example/mcp", 202),
        ("https://mcp.example/mcp", "https://mcp.example/mcp", 202),
        ("https://mcp.example/mcp", "https://other.example/mcp", 422),
    ],
)
async def test_a_turn_with_daimons_mcp_server_runs_on_what_the_pool_passes(
    setup: Setup, monkeypatch: pytest.MonkeyPatch, pin: str | None, url: str, status: int
) -> None:
    """A conversation takes Daimon's MCP address from the turn, or only the manager's pin."""
    name = "HARNESS_DAIMON_MCP_URL"
    setup.pool.passed = passed_environment({} if pin is None else {name: pin})

    def adapter(env: Mapping[str, str]) -> FakeModelAdapter:
        monkeypatch.delenv(name, raising=False)  # the container's environment, and nothing else
        for passed in {name} & set(env):
            monkeypatch.setenv(passed, env[passed])
        return FakeModelAdapter()

    setup.containers.adapter = adapter
    headers = {"Authorization": "DAIMON_MCP_AUTHORIZATION"}
    body = {
        **turn("hello"),
        "mcp_servers": [{"name": "daimon-mcp", "url": url, "headers_env": headers}],
    }
    reply = await setup.client.post(
        "/v0/turns?session_id=session-1",
        json=body,
        headers={**JSON, "X-Daimon-MCP-Authorization": "Bearer mcp-grant"},
    )
    assert reply.status_code == status, reply.text


async def test_healthz_answers_without_starting_and_forwards_when_running(setup: Setup) -> None:
    expected = sorted(capabilities("pi", setup.registry))
    assert {"providers", "effort", "complete"} <= set(expected)
    for path in ("/v0/healthz", "/v0/healthz?session_id=session-1"):
        assert (await setup.client.get(path)).json()["capabilities"] == expected
    assert setup.containers.started == []
    await setup.client.get(events())
    reply = await setup.client.get("/v0/healthz?session_id=session-1")
    assert reply.json()["capabilities"] == sorted(reply.json()["capabilities"])
    assert [s.path for s in setup.containers.seen].count("/v0/healthz") == 1


async def test_models_and_completions_run_in_the_manager_with_the_real_key(setup: Setup) -> None:
    models = (await setup.client.get("/v0/models")).json()["models"]
    assert [m["id"] for m in models] == ["local/tiny", "msgs/m", "resp/m"]
    body = {"request_id": "c1", "model": "local/tiny", "prompt": "hi", "max_tokens": 50}
    answer = (await setup.client.post("/v0/complete", json=body)).json()
    assert (answer["state"], answer["text"], answer["usage"]["input_tokens"]) == (
        "completed",
        "hi",
        7,
    )
    assert (await setup.client.get("/v0/complete/c1")).json() == answer, "the lookup route"
    (sent,) = setup.upstream.seen
    assert sent.headers["authorization"] == f"Bearer {UPSTREAM_KEY}"
    assert sent.headers["x-extra"] == EXTRA_HEADER
    assert setup.containers.started == []


def test_pool_side_calls_ask_each_model_for_its_quiet_effort(setup: Setup) -> None:
    """As the service's: a call that asks for no effort sends what the model's list named."""
    completions = setup.pool.completions(setup.root, setup.pool.upstream)
    assert completions.quiet_effort == setup.pool.catalog.quiet_effort


async def test_one_conversations_token_never_opens_another(setup: Setup) -> None:
    await setup.client.get(events(1))
    await setup.client.get(events(2))
    assert setup.token(key(1)) != setup.token(key(2))
    other = setup.root / "run" / "conv" / key(2) / "harness.sock"
    async with httpx.AsyncClient(
        transport=httpx.AsyncHTTPTransport(uds=str(other)), base_url="http://c"
    ) as direct:
        for token in (setup.token(key(1)), HOST_TOKEN):
            reply = await direct.get(events(2), headers={"Authorization": f"Bearer {token}"})
            assert reply.status_code == 401, "only the conversation's own token opens it"


async def test_a_container_gets_its_providers_with_no_key_and_loads_them(setup: Setup) -> None:
    conv = setup.root / "run" / "conv" / KEY
    conv.mkdir()
    (setup.root / "victim").write_text("kept")
    (conv / "providers.json").symlink_to(setup.root / "victim")
    await setup.client.get(events())
    path = conv / "providers.json"
    assert not path.is_symlink() and (setup.root / "victim").read_text() == "kept", (
        "the file is never written through a link the container left"
    )
    env = setup.runtime.containers[KEY].env
    text = path.read_text()
    for secret in (UPSTREAM_KEY, EXTRA_HEADER, "x-extra", HOST_TOKEN, SECRET.hex()):
        assert secret not in text and not any(secret in value for value in env.values())
    container = {"HARNESS_PROVIDERS_FILE": str(path), "HARNESS_POOL_TOKEN": "t"}
    registry = load_registry(container)
    local = registry.providers["local"]
    assert (local.base_url, local.key_env, local.auth, dict(local.headers)) == (
        f"http://pool/p/{KEY}/local/upstream.test/v1",
        "HARNESS_POOL_TOKEN",
        "bearer",
        {},
    ), "the pass-through, the conversation's pool token and no extra header"
    assert registry.default == setup.registry.default
    assert local.quiet_efforts == {"tiny": "none"}, "a container knows what can skip thinking"

    def dated_aside(entry: ModelEntry) -> dict[str, object]:
        return entry.model_dump(mode="json", exclude={"price": {"as_of"}})

    listed = [
        dated_aside(e)
        for p in registry.providers.values()
        for e in p.models
        if not isinstance(e, str)
    ]
    served = (await setup.client.get("/v0/models")).json()["models"]
    assert listed == [dated_aside(ModelEntry.model_validate(m)) for m in served], (
        "the manager's model list, discovery not repeated"
    )


async def test_the_pass_through_takes_only_the_conversations_token_and_route(setup: Setup) -> None:
    await setup.client.get(events(1))
    await setup.client.get(events(2))
    route = f"/p/{key(1)}/local/upstream.test/v1/chat/completions"
    body: dict[str, object] = {"model": "tiny", "messages": []}
    others = (
        None,
        setup.token(key(2), "pool"),  # another conversation's
        setup.token(key(1)),  # the container's harness token
        derive(SECRET, "pool", key(1), "an-earlier-start"),
        HOST_TOKEN,
    )
    for token in others:
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        reply = await setup.conversations.post(route, json=body, headers=headers)
        assert reply.status_code == 401, "only the conversation's own pool token opens it"
        assert (token or "-") not in reply.text
    own = {"Authorization": f"Bearer {setup.token(key(1), 'pool')}"}
    for path in (
        f"/p/{key(1)}/local/upstream.test/v1/models",
        f"/p/{key(1)}/local/upstream.test/v1/responses",
        f"/p/{key(1)}/local/upstream.test/v1/chat/completions/x",
        f"/p/{key(1)}/local/elsewhere.test/v1/chat/completions",
        f"/p/{key(1)}/msgs/upstream.test/v1/chat/completions",
        f"/p/{key(1)}/absent/upstream.test/v1/chat/completions",
    ):
        reply = await setup.conversations.post(path, json=body, headers=own)
        assert reply.status_code == 404, f"{path}: only the provider's own route"
    oversized = b"x" * (MAX_BODY_BYTES + VIDEO_BODY_BYTES + 1)
    reply = await setup.conversations.post(route, content=oversized, headers=own)
    assert reply.status_code == 413
    assert (await setup.conversations.get(route, headers=own)).status_code == 404, "no GET"
    assert setup.upstream.seen == [], "nothing refused reached a provider"
    with_clips = b"x" * (MAX_BODY_BYTES + 1)  # pi's body plus the clips the relay attached
    reply = await setup.conversations.post(route, content=with_clips, headers=own)
    assert reply.status_code != 413


async def test_the_usage_lookup_takes_only_the_conversations_token_path_and_one_id(
    setup: Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    await setup.client.get(events(1))
    await setup.client.get(events(2))
    local = setup.registry.providers["local"]
    monkeypatch.setitem(
        setup.registry.providers, "local", replace(local, usage_lookup="generation")
    )
    route = f"/p/{key(1)}/local/upstream.test/v1/generation"
    own = {"Authorization": f"Bearer {setup.token(key(1), 'pool')}"}
    other = {"Authorization": f"Bearer {setup.token(key(2), 'pool')}"}
    assert (await setup.conversations.get(f"{route}?id=g", headers=other)).status_code == 401
    for path in (
        route,
        f"{route}?id=",
        f"{route}?id=g&id=h",
        f"/p/{key(1)}/local/upstream.test/v1/models?id=g",
        f"/p/{key(1)}/msgs/upstream.test/generation?id=g",  # a provider without a lookup
    ):
        reply = await setup.conversations.get(path, headers=own)
        assert reply.status_code == 404, f"{path}: only one id on the provider's own lookup"
    assert setup.upstream.seen == [], "nothing refused reached a provider"
    await name_model(setup, "local/tiny")
    for generation in ("gen-1", "gen-2"):
        setup.upstream.answer = lambda _, g=generation: httpx.Response(
            200, json=CHAT_REPLY, headers={"x-generation-id": g}
        )
        chat = f"/p/{key(1)}/local/upstream.test/v1/chat/completions"
        await setup.conversations.post(chat, json={"model": "tiny"}, headers=own)
    setup.upstream.seen.clear()
    record = {"total_cost": 0.5, "native_tokens_prompt": 4, "app_id": "account-77"}
    setup.upstream.answer = lambda _: httpx.Response(200, json={"data": record})
    reply = await setup.conversations.get(f"{route}?id=gen-1", headers=own)
    assert reply.json() == {"data": {"total_cost": "0.5", "native_tokens_prompt": 4}}
    (sent,) = setup.upstream.seen
    assert str(sent.url) == "http://upstream.test/v1/generation?id=gen-1"
    assert sent.headers["authorization"] == f"Bearer {UPSTREAM_KEY}"
    setup.upstream.answer = lambda _: httpx.Response(404, json={"error": "account-77"})
    reply = await setup.conversations.get(f"{route}?id=gen-2", headers=own)
    assert reply.status_code == 404 and "account-77" not in reply.text


@pytest.mark.parametrize(
    ("provider", "rest", "auth"),
    [
        ("local", "upstream.test/v1/chat/completions", ("authorization", f"Bearer {UPSTREAM_KEY}")),
        ("msgs", "upstream.test/v1/messages", ("x-api-key", UPSTREAM_KEY)),
        ("resp", "upstream.test/openai/v1/responses", ("api-key", UPSTREAM_KEY)),
    ],
)
async def test_the_pass_through_adds_the_key_in_the_providers_style(
    setup: Setup, provider: str, rest: str, auth: tuple[str, str]
) -> None:
    await name_model(setup, f"{provider}/m")
    sent_headers = {
        "Authorization": f"Bearer {setup.token(KEY, 'pool')}",
        "anthropic-version": "2023-06-01",
        "anthropic-beta": "b1",
        "accept": "application/json",
        "cookie": "c=1",
        "x-forwarded-for": "10.0.0.1",
    }
    reply = await setup.conversations.post(
        f"/p/{KEY}/{provider}/{rest}?beta=true", json={"model": "m"}, headers=sent_headers
    )
    assert reply.status_code == 200
    (sent,) = setup.upstream.seen
    assert str(sent.url) == f"http://{rest}?beta=true", "the real base URL, the query kept"
    expected = {"anthropic-version", "anthropic-beta", "accept", "content-type", auth[0]}
    if provider == "local":
        expected.add("x-extra")
    plumbing = {"host", "accept-encoding", "connection", "user-agent", "content-length"}
    assert set(sent.headers) - plumbing == expected, "the fixed list, plus the provider's own"
    assert sent.headers[auth[0]] == auth[1]
    assert setup.token(KEY, "pool") not in str(sent.headers)


async def test_the_pass_through_keeps_a_conversation_on_one_host_by_its_own_hash(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HARNESS_CONFIRM_TOOLS", "")
    (root / "providers.toml").write_text(
        PROVIDERS + '[[provider]]\nid = "gw"\napi = "chat_completions"\n'
        'base_url = "http://upstream.test/v1"\nkey_env = "LOCAL_KEY"\nhost_choice = true\n'
        '[[provider.model]]\nid = "m"\n'
    )
    async with running(root) as setup:
        await name_model(setup, "gw/m")
        await name_model(setup, "local/tiny", 2)
        route = "upstream.test/v1/chat/completions"
        for n, provider, model in ((1, "gw", "m"), (2, "local", "tiny")):
            own = {
                "Authorization": f"Bearer {setup.token(key(n), 'pool')}",
                "x-session-id": "chosen-by-the-sandbox",
            }
            await setup.conversations.post(
                f"/p/{key(n)}/{provider}/{route}", json={"model": model}, headers=own
            )
        gateway, plain = setup.upstream.seen
        assert gateway.headers["x-session-id"] == hashlib.sha256(key(1).encode()).hexdigest()
        assert "x-session-id" not in plain.headers, "sent only where the provider picks hosts"


async def test_the_pass_through_streams_unchanged_and_logs_one_line_without_secrets(
    setup: Setup, caplog: pytest.LogCaptureFixture
) -> None:
    await name_model(setup, "local/tiny")
    route = f"/p/{KEY}/local/upstream.test/v1/chat/completions"
    own = {"Authorization": f"Bearer {setup.token(KEY, 'pool')}"}
    body = {"model": "tiny", "stream": True, "messages": [{"role": "user", "content": "private"}]}
    stream = (
        b'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n'
        b'data: {"choices":[],"usage":{"prompt_tokens":4,"completion_tokens":2}}\n\n'
        b"data: [DONE]\n\n"
    )
    sse = {"content-type": "text/event-stream"}
    setup.upstream.answer = lambda _: httpx.Response(200, content=stream, headers=sse)
    reply = await setup.conversations.post(route, json=body, headers=own)
    assert (reply.status_code, reply.content) == (200, stream), "streamed unchanged"
    refusal = {"error": {"message": "bad request"}, "user_id": "account-77"}
    setup.upstream.answer = lambda _: httpx.Response(400, json=refusal)
    reply = await setup.conversations.post(route, json=body, headers=own)
    assert (reply.status_code, reply.json()) == (400, {"error": {"message": "bad request"}})

    def unreachable(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(f"cannot reach {request.url}")

    setup.upstream.answer = unreachable
    reply = await setup.conversations.post(route, json=body, headers=own)
    assert (reply.status_code, reply.json()) == (502, {"detail": "upstream_unavailable"})
    cut = b'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n'  # ends without usage
    setup.upstream.answer = lambda _: httpx.Response(200, content=cut, headers=sse)
    assert (await setup.conversations.post(route, json=body, headers=own)).content == cut
    lines = [r.getMessage() for r in caplog.records if r.getMessage().startswith("pool.model_")]
    assert len(lines) == 4, "one audit line per request"
    assert re.search(r"status=200 input_tokens=[1-9].* estimated=True$", lines[3]), "its estimate"
    assert f"key={KEY} provider=local model='tiny' status=200 input_tokens=4" in lines[0]
    assert "output_tokens=2 cost_usd=0" in lines[0]
    assert "status=400 input_tokens=0" in lines[1] and "status=502" in lines[2]
    for line in lines:
        for secret in ("private", "account-77", "upstream.test", setup.token(KEY, "pool")):
            assert secret not in line


@pytest.mark.parametrize(
    ("error", "unknown"), [(httpx.ConnectError, False), (httpx.RemoteProtocolError, True)]
)
async def test_a_request_broken_after_it_was_sent_is_marked_unknown_not_refused(
    setup: Setup, error: type[httpx.TransportError], unknown: bool
) -> None:
    """The container bills a request the manager never sent at zero, and one sent before the
    connection broke at its estimate, as a direct relay does."""
    await name_model(setup, "local/tiny")
    route = f"/p/{KEY}/local/upstream.test/v1/chat/completions"
    own = {"Authorization": f"Bearer {setup.token(KEY, 'pool')}"}

    def broken(request: httpx.Request) -> httpx.Response:
        raise error("broken")

    setup.upstream.answer = broken
    reply = await setup.conversations.post(route, json={"model": "tiny"}, headers=own)
    assert reply.status_code == 502
    assert reply.headers.get(USAGE_UNKNOWN) == ("1" if unknown else None)


async def test_a_container_asks_only_for_what_its_conversations_requests_named(
    setup: Setup, root: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    local = setup.registry.providers["local"]
    monkeypatch.setitem(
        setup.registry.providers, "local", replace(local, usage_lookup="generation")
    )
    await name_model(setup, "local/tiny", 1)
    await name_model(setup, "local/other", 2)
    chat, lookup = "upstream.test/v1/chat/completions", "upstream.test/v1/generation"
    own = {"Authorization": f"Bearer {setup.token(key(1), 'pool')}"}
    for body in (
        {"model": "other"},  # another conversation's model
        {"model": "tiny", "models": ["other"]},  # as a fallback
        {"model": "tiny", "models": "other"},
        {"messages": []},
    ):
        reply = await setup.conversations.post(f"/p/{key(1)}/local/{chat}", json=body, headers=own)
        assert (reply.status_code, reply.json()) == (403, {"detail": "model_not_requested"})
    assert setup.upstream.seen == [], "nothing refused reached a provider"
    setup.upstream.answer = lambda _: httpx.Response(
        200,
        json={**CHAT_REPLY, "id": "gen-body"},
        headers={"x-generation-id": "gen-head", "retry-after": "2"},
    )
    reply = await setup.conversations.post(
        f"/p/{key(1)}/local/{chat}", json={"model": "tiny"}, headers=own
    )
    assert reply.status_code == 200 and reply.headers["x-generation-id"] == "gen-head"
    assert reply.headers["retry-after"] == "2", "the container waits as the provider asked"
    record = {"total_cost": 0.5}
    setup.upstream.answer = lambda _: httpx.Response(200, json={"data": record})
    other = {"Authorization": f"Bearer {setup.token(key(2), 'pool')}"}
    for generation in ("gen-head", "gen-body"):
        refused = await setup.conversations.get(
            f"/p/{key(2)}/local/{lookup}?id={generation}", headers=other
        )
        assert (refused.status_code, refused.json()) == (
            403,
            {"detail": "generation_not_requested"},
        ), "another conversation's generation"
        found = await setup.conversations.get(
            f"/p/{key(1)}/local/{lookup}?id={generation}", headers=own
        )
        assert found.json() == {"data": {"total_cost": "0.5"}}
    restarted = make_pool(root, setup.runtime, setup.clock, setup.upstream)
    named = restarted.named(restarted.conversation(key(1)))
    assert named.models == {"local/tiny"} and set(named.generations) == {"gen-head", "gen-body"}
    lines = [r.getMessage() for r in caplog.records]
    assert sum(line.startswith("pool.model_refused") for line in lines) == 4
    assert sum(line.startswith("pool.lookup_refused") for line in lines) == 2
    await restarted.upstream.aclose()
    await restarted.catalog.close()


async def test_a_generation_stays_askable_for_the_whole_settle_window(
    setup: Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The relay asks for a stopped request's record for up to a day: however many requests
    the conversation makes meanwhile, the lookup is allowed until the window is over."""
    local = setup.registry.providers["local"]
    monkeypatch.setitem(
        setup.registry.providers, "local", replace(local, usage_lookup="generation")
    )
    monkeypatch.setattr(pool_module, "GENERATIONS_KEPT", 3)
    await name_model(setup, "local/tiny")
    own = {"Authorization": f"Bearer {setup.token(KEY, 'pool')}"}
    setup.upstream.answer = lambda _: httpx.Response(200, json={"data": {"total_cost": 0.5}})
    conversation = setup.pool.conversation(KEY)

    async def asked() -> int:
        lookup = f"/p/{KEY}/local/upstream.test/v1/generation?id=gen-first"
        return (await setup.conversations.get(lookup, headers=own)).status_code

    setup.pool.name(conversation, generations=["gen-first"])
    setup.clock.now += GENERATION_KEEP_S - 60
    setup.pool.name(conversation, generations=["gen-a", "gen-b"])
    assert await asked() == 200, "more requests within the window keep it askable"
    setup.clock.now += 61
    setup.pool.name(conversation, generations=["gen-c"])
    assert await asked() == 403, "past the window it is refused"
    named = setup.pool.named(conversation)
    assert list(named.generations) == ["gen-a", "gen-b", "gen-c"], "and dropped"
    setup.pool.name(conversation, generations=["gen-d"])
    assert list(named.generations) == ["gen-b", "gen-c", "gen-d"], "a count bounds them too"


async def test_a_retried_turn_adds_no_busy_time(setup: Setup) -> None:
    """Only a new turn id extends how long the container may stay busy."""

    def post(turn_id: str) -> float:
        body = {"turn_id": turn_id, "model": "local/tiny", "limits": {"deadline_s": 30}}
        setup.pool.name_turn(KEY, json.dumps(body).encode())
        return setup.pool.named(setup.pool.conversation(KEY)).busy_until

    first = post("turn-1")
    assert first == setup.clock.now + 30 + BUSY_GRACE_S
    assert post("turn-1") == first, "a retry of the same turn"
    assert post("turn-2") == first + 30 + BUSY_GRACE_S, "a new turn queues after it"


async def test_a_turn_names_only_a_model_the_registry_resolves(setup: Setup) -> None:
    for body in ({"model": "local/tiny"}, {"model": "absent/x"}, "[]"):
        setup.pool.name_turn(KEY, json.dumps(body).encode())
    assert setup.pool.named(setup.pool.conversation(KEY)).models == {"local/tiny"}


async def test_a_conversation_holds_a_bounded_number_of_model_requests(setup: Setup) -> None:
    await name_model(setup, "local/tiny")
    route = f"/p/{KEY}/local/upstream.test/v1/chat/completions"
    own = {"Authorization": f"Bearer {setup.token(KEY, 'pool')}"}
    conversation = setup.pool.conversations[KEY]
    conversation.model_requests = MODEL_REQUESTS
    reply = await setup.conversations.post(route, json={"model": "tiny"}, headers=own)
    assert (reply.status_code, reply.json()) == (429, {"detail": "too_many_requests"})
    conversation.model_requests = MODEL_REQUESTS - 1
    reply = await setup.conversations.post(route, json={"model": "tiny"}, headers=own)
    assert reply.status_code == 200 and conversation.model_requests == MODEL_REQUESTS - 1

    def unreachable(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("unreachable")

    setup.upstream.answer = unreachable
    reply = await setup.conversations.post(route, json={"model": "tiny"}, headers=own)
    assert reply.status_code == 502 and conversation.model_requests == MODEL_REQUESTS - 1


async def test_a_whole_turn_reaches_the_model_only_through_the_pass_through(
    root: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """pi in a container, with the derived registry, posts to its relay; the relay posts over
    the manager's socket, which adds the key. The container's usage event is what the host
    bills, and the manager's audit line agrees with it."""
    monkeypatch.setenv("HARNESS_CONFIRM_TOOLS", "")
    fake = Fake(root / "bin")
    fake.script(
        [{"expect": "prompt"}, REQUEST, *pi_reply("Hello"), session("hi", "Hello"), SETTLED]
    )

    def pi(env: Mapping[str, str]) -> ModelAdapter:
        conv = str(root / "run" / "conv" / KEY)
        container = {
            "HARNESS_PROVIDERS_FILE": env["HARNESS_PROVIDERS_FILE"].replace(CONV_TARGET, conv),
            "HARNESS_POOL_TOKEN": env["HARNESS_POOL_TOKEN"],
        }
        socket_path = str(root / "run" / "shared" / "pool.sock")
        for name, value in {
            **container,
            "HARNESS_LOOP": "pi",
            "HARNESS_POOL_SOCKET": socket_path,
        }.items():
            monkeypatch.setenv(name, value)
        registry = load_registry(container)
        auth = provider_auth(registry, container)
        return PiModelAdapter(registry, auth, str(fake.binary), root / "pi", None)

    async with serve() as (url, server):
        server.script([say("Hello")])
        (root / "providers.toml").write_text(
            f'[[provider]]\nid = "proof"\napi = "chat_completions"\nbase_url = "{url}/v1"\n'
            'key_env = "PROOF_KEY"\nheaders = { x-extra = "operator-header-cdef" }\n'
            '[[provider.model]]\nid = "up-model"\nprice = { input = "1", output = "2" }\n'
        )
        async with running(root, Upstream(live=True)) as setup:
            setup.containers.adapter = pi
            answer = await setup.client.post(
                "/v0/turns?session_id=session-1",
                json={**turn("hi"), "model": "proof/up-model"},
                headers=SSE,
            )
            events = stream_events(answer)
            env = setup.runtime.containers[KEY].env
        (start,) = fake.records("start")
    assert of(events, "turn_ended") == [{"outcome": "completed"}]
    (usage,) = of(events, "usage")
    assert (usage["model"], usage["input_tokens"], usage["output_tokens"]) == (
        "proof/up-model",
        10,
        5,
    ), "the usage the host bills: the fake server's counts, metered in the container"
    (sent,) = server.requests
    assert sent.headers["x-extra"] == EXTRA_HEADER and "authorization" in sent.headers
    for secret in (UPSTREAM_KEY, EXTRA_HEADER, env["HARNESS_POOL_TOKEN"]):
        assert secret not in json.dumps(start), "pi sees neither key nor token"
    (line,) = [r.getMessage() for r in caplog.records if r.getMessage().startswith("pool.model_")]
    assert "provider=proof model='up-model' status=200 input_tokens=10" in line
    assert "output_tokens=5" in line


async def test_concurrent_requests_start_one_container(setup: Setup) -> None:
    replies = await asyncio.gather(*(setup.client.get(events()) for _ in range(3)))
    assert [r.status_code for r in replies] == [200, 200, 200]
    assert setup.containers.started == [KEY]


async def test_a_request_cut_during_its_upload_gives_its_slot_back(setup: Setup) -> None:
    """A slot held for good keeps the container from removal and eviction until a restart."""
    conversation = await setup.pool.acquire(KEY)
    assert conversation is not None
    messages = iter(
        [{"type": "http.request", "body": b"{", "more_body": True}, {"type": "http.disconnect"}]
    )

    async def receive() -> Message:
        return next(messages)

    scope: Scope = {
        "type": "http",
        "method": "POST",
        "path": "/v0/turns",
        "query_string": b"session_id=session-1",
        "headers": [],
    }
    with pytest.raises(ClientDisconnect):
        await setup.pool.forward(conversation, Request(scope, receive))
    assert conversation.in_flight == 0


async def test_a_container_that_never_gets_ready_is_removed(setup: Setup) -> None:
    config = setup.pool.config
    setup.pool.config = replace(config, start_timeout_s=0.3)
    setup.containers.broken = True
    reply = await setup.client.get(events())
    assert (reply.status_code, reply.json()["detail"]) == (503, "pool_start_failed")
    assert setup.runtime.containers == {} and setup.pool.running() == []
    setup.pool.config = config
    setup.containers.broken = False
    assert (await setup.client.get(events())).status_code == 200, "the next request retries"


async def test_an_idle_container_is_removed_and_the_conversation_resumes(setup: Setup) -> None:
    await setup.client.post("/v0/turns?session_id=session-1", json=turn("hello"), headers=SSE)
    first = setup.nonce(KEY)
    await until_state(setup, KEY, "idle")
    await setup.pool.reap()
    assert KEY in setup.runtime.containers, "recently used: kept"
    setup.clock.now += 901
    await setup.pool.reap()
    assert KEY not in setup.runtime.containers and KEY in setup.runtime.volume_keys
    reply = await setup.client.get(events())
    assert "turn_ended" in [e["type"] for e in reply.json()["events"]], "the home survived"
    assert setup.nonce(KEY) != first, "a fresh container, with fresh tokens"


async def test_a_busy_container_is_kept_and_a_crashed_one_removed(setup: Setup) -> None:
    long = {**turn("wait"), "limits": {"max_tool_calls": 3, "deadline_s": 20_000}}
    accepted = await setup.client.post("/v0/turns?session_id=session-1", json=long, headers=JSON)
    assert accepted.status_code == 202
    await until_state(setup, KEY, "busy")
    setup.clock.now += 10_000
    await setup.pool.reap()
    assert KEY in setup.runtime.containers, "a running turn is never idle"
    await setup.client.post("/v0/turns/turn-1/cancel?session_id=session-1")
    await setup.runtime.crash(KEY)
    await setup.pool.reap()
    assert KEY not in setup.runtime.containers and setup.pool.running() == []


async def test_a_container_that_died_is_started_again_for_the_next_message(setup: Setup) -> None:
    """The message that finds it gone runs, once, and requests beside it share the start."""
    url = "/v0/turns?session_id=session-1"
    await setup.client.post(url, json=turn("hello"), headers=SSE)
    await until_state(setup, KEY, "idle")
    await setup.runtime.crash(KEY)
    reply, listed = await asyncio.gather(
        setup.client.post(url, json=turn("hello", turn_id="turn-2", key="key-2"), headers=SSE),
        setup.client.get(events()),
    )
    assert (reply.status_code, listed.status_code) == (200, 200)
    assert "turn_ended" in reply.text
    assert setup.containers.started == [KEY, KEY], "started again once"
    after = (await setup.client.get(events())).json()["events"]
    ended = [e["turn_id"] for e in after if e["type"] == "turn_ended"]
    assert ended == ["turn-1", "turn-2"], "each message ran once, with the first still there"
    assert setup.pool.conversations[KEY].in_flight == 0


async def test_a_container_that_does_not_come_back_gives_the_slot_back(setup: Setup) -> None:
    await setup.client.get(events())
    await setup.runtime.crash(KEY)
    setup.pool.config = replace(setup.pool.config, start_timeout_s=0.3)
    setup.containers.broken = True
    reply = await setup.client.get(events())
    assert (reply.status_code, reply.json()["detail"]) == (503, "pool_start_failed")
    assert setup.containers.started == [KEY, KEY], "tried once"
    assert setup.pool.conversations[KEY].in_flight == 0


async def test_a_container_busy_past_every_deadline_is_reaped_and_evicted(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HARNESS_CONFIRM_TOOLS", "")
    async with running(root, max_running=1) as setup:
        for step in ("reap", "evict"):
            waiting = turn("wait", turn_id=f"turn-{step}", key=step)
            reply = await setup.client.post(
                "/v0/turns?session_id=session-1", json=waiting, headers=JSON
            )
            assert reply.status_code == 202
            await until_state(setup, KEY, "busy")
            setup.clock.now += 30 + BUSY_GRACE_S + 1  # the turn's deadline is 30 seconds
            if step == "reap":
                await setup.pool.reap()
            else:
                assert (await setup.client.get(events(2))).status_code == 200
            assert KEY not in setup.runtime.containers, f"{step}: stuck, so removed"


@pytest.mark.parametrize("body", [b"[]", b"not json", b"{}", b'"busy"'])
async def test_a_readiness_answer_that_is_not_the_harnesss_means_broken(
    setup: Setup, body: bytes
) -> None:
    await setup.client.get(events())
    conversation = setup.pool.conversations[KEY]
    assert conversation.client is not None
    await conversation.client.aclose()
    conversation.client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=body)),
        base_url="http://conversation",
    )
    assert await setup.pool.state(conversation) == "broken"
    await setup.pool.reap()
    assert KEY not in setup.runtime.containers


async def test_a_background_pass_that_fails_is_retried_at_the_next(
    caplog: pytest.LogCaptureFixture,
) -> None:
    passes: list[int] = []

    async def job() -> None:
        passes.append(len(passes))
        if len(passes) == 1:
            raise AttributeError("an unexpected failure")

    task = asyncio.create_task(_every(0, "reap", job))
    async with asyncio.timeout(5):
        while len(passes) < 2:
            await asyncio.sleep(0.01)
    task.cancel()
    assert "pool.reap_failed error=AttributeError" in caplog.text


async def test_the_cap_evicts_the_least_recently_used_idle_container(
    root: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("HARNESS_CONFIRM_TOOLS", "")
    async with running(root, max_running=2) as setup:
        await setup.client.get(events(1))
        setup.clock.now += 1
        await setup.client.get(events(2))
        setup.clock.now += 1
        await setup.client.get(events(3))
        assert set(setup.runtime.containers) == {key(2), key(3)}
        for n in (2, 3):
            body = turn_for(n, "wait")
            await setup.client.post(f"/v0/turns?session_id=session-{n}", json=body, headers=JSON)
            await until_state(setup, key(n), "busy")
        reply = await setup.client.get(events(4))
        assert (reply.status_code, reply.json()["detail"]) == (503, "pool_full")
        assert reply.headers["retry-after"] == "3"
        assert f"pool.start_refused key={key(4)} error=pool_full" in caplog.text
        assert set(setup.runtime.containers) == {key(2), key(3)}
        for n in (2, 3):
            await setup.client.post(f"/v0/turns/turn-1/cancel?session_id=session-{n}")


def background(n: int) -> str:
    """The events read nobody waits for."""
    return f"{events(n)}&{IF_ROOM}=true"


async def test_a_read_nobody_waits_for_leaves_the_last_free_slot(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HARNESS_CONFIRM_TOOLS", "")
    async with running(root, max_running=3) as setup:
        for n in (1, 2):
            assert (await setup.client.get(background(n))).json()["events"] == []
        reply = await setup.client.get(background(3))
        assert (reply.status_code, reply.json()["detail"]) == (503, "pool_full")
        assert set(setup.runtime.containers) == {key(1), key(2)}, "no idle one makes room"
        assert (await setup.client.get(background(1))).status_code == 200, "a running one answers"
        assert (await setup.client.get(events(3))).status_code == 200, "a person takes the last"
        await setup.runtime.crash(key(1))
        reply = await setup.client.get(background(1))
        assert reply.json()["detail"] == "pool_full", "starting one again follows the same rule"
        for n in (1, 4):
            assert (await setup.client.get(events(n))).status_code == 200, "a person's makes room"


@pytest.mark.parametrize("slots", [1, 2, 3])
@pytest.mark.parametrize("phase", ["launch", "/readiness", "/v0/sessions/session-9/events"])
async def test_a_persons_start_takes_the_slot_of_a_read_nobody_waits_for(
    root: Path, monkeypatch: pytest.MonkeyPatch, slots: int, phase: str
) -> None:
    """While that read's container starts or answers, the other slots mid-reply."""
    monkeypatch.setenv("HARNESS_CONFIRM_TOOLS", "")
    async with running(root, max_running=slots) as setup:
        busy = range(1, slots)

        async def send(n: int) -> int:
            path, body = f"/v0/turns?session_id=session-{n}", turn_for(n, "wait")
            return (await setup.client.post(path, json=body, headers=JSON)).status_code

        held = setup.containers.held = {(key(9), phase)}
        reread = asyncio.create_task(setup.client.get(background(9)))
        async with asyncio.timeout(5):
            while key(9) not in setup.containers.started or (
                phase != "launch" and phase not in [s.path for s in setup.containers.seen]
            ):
                await asyncio.sleep(0.01)
        reply = await setup.client.get(background(8))
        assert reply.json()["detail"] == "pool_full", "one at a time"
        for n in busy:
            assert await send(n) == 202

        person = asyncio.create_task(send(slots))
        if phase == "launch":  # a start already sent to Docker ends before its container goes
            await asyncio.sleep(0.05)
            assert not person.done()
            held.clear()
        async with asyncio.timeout(5):
            assert await person == 202
            reply = await reread
        assert (reply.status_code, reply.json()["detail"]) == (503, "pool_full")
        assert set(setup.runtime.containers) == {key(n) for n in (*busy, slots)}
        assert setup.pool.conversations[key(9)].in_flight == 0
        for n in (*busy, slots):
            await setup.client.post(f"/v0/turns/turn-1/cancel?session_id=session-{n}")


@pytest.mark.parametrize("path", [events(2), background(2)])
async def test_a_container_that_only_asks_what_a_request_cost_makes_room_for_a_reply(
    root: Path, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    """Two slots: a read of late usage left one container, still asking the gateway; the other
    is mid-reply when a third conversation's message comes."""
    monkeypatch.setenv("HARNESS_CONFIRM_TOOLS", "")
    async with running(root, max_running=2) as setup:
        await name_model(setup, "gpt-6-luna", 2)  # a turn moments ago, so not overdue
        await until_state(setup, key(2), "idle")
        await setup.pool.remove(key(2))
        assert (await setup.client.get(path)).status_code == 200
        lookups["cut"] = asking = asyncio.create_task(asyncio.Event().wait())
        for n in (1, 3):
            body = turn_for(n, "wait")
            reply = await setup.client.post(
                f"/v0/turns?session_id=session-{n}", json=body, headers=JSON
            )
            assert reply.status_code == 202, reply.text
            await until_state(setup, key(n), "busy")
        assert set(setup.runtime.containers) == {key(1), key(3)}
        assert asking.cancelled(), "its next start asks again"
        for n in (1, 3):
            await setup.client.post(f"/v0/turns/turn-1/cancel?session_id=session-{n}")
    lookups.pop("cut", None)


async def test_a_container_being_started_takes_one_slot(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HARNESS_CONFIRM_TOOLS", "")
    async with running(root, max_running=2) as setup:
        setup.containers.held = {(key(1), "/readiness")}
        first = asyncio.create_task(setup.client.get(events(1)))
        async with asyncio.timeout(5):
            while not setup.containers.seen:
                await asyncio.sleep(0.01)
            assert (await setup.client.get(events(2))).status_code == 200
            setup.containers.held.clear()
            assert (await first).status_code == 200


async def test_eviction_passes_over_a_conversation_locked_while_it_probes(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A start that takes a key's lock and then waits for the capacity lock held by the eviction
    must not leave the eviction waiting for that key's lock: every start would hang."""
    monkeypatch.setenv("HARNESS_CONFIRM_TOOLS", "")
    async with running(root, max_running=2) as setup:
        await setup.client.get(events(1))
        setup.clock.now += 1
        await setup.client.get(events(2))
        pool, later = setup.pool, setup.pool.conversations[key(2)]
        for n in (1, 2):  # within their turns' deadlines
            pool.name(pool.conversations[key(n)], busy_until=setup.clock.now + 60)

        async def probe(conversation: Any) -> str:
            await later.lock.acquire()  # a request for key 2 arrives while key 1 is probed
            return "busy"

        monkeypatch.setattr(pool, "state", probe)
        try:
            async with asyncio.timeout(5), pool.capacity:
                with pytest.raises(HTTPException) as refused:
                    await pool.evict(key(3))
        finally:
            later.lock.release()
        assert refused.value.detail == "pool_full"


async def test_the_manager_never_follows_a_link_at_a_containers_socket(setup: Setup) -> None:
    """A container can replace its socket's path, say with a link to the Docker socket."""
    await setup.client.get(events())
    reached: list[bool] = []

    async def decoy(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        reached.append(True)
        writer.close()

    server = await asyncio.start_unix_server(decoy, setup.root / "decoy.sock")
    path = setup.root / "run" / "conv" / KEY / "harness.sock"
    path.unlink()
    path.symlink_to(setup.root / "decoy.sock")
    conversation = setup.pool.conversations[KEY]
    assert conversation.client is not None
    await conversation.client.aclose()
    setup.pool.connect(conversation, setup.nonce(KEY))  # no connection kept from before
    async with server:
        assert await setup.pool.state(conversation) == "broken"
    assert not reached


async def test_a_restarted_manager_adopts_running_containers(setup: Setup) -> None:
    await setup.client.get(events(1))
    await setup.client.get(events(2))
    await setup.runtime.crash(key(2))
    successor = make_pool(setup.root, setup.runtime, setup.clock, setup.upstream)
    await successor.adopt()
    assert set(setup.runtime.containers) == {key(1)}, "a stopped container is removed"
    async with serve_pool(successor, setup.upstream) as (client, _):
        assert (await client.get(events(1))).status_code == 200
    assert setup.containers.started == [key(1), key(2)], "adopted, not restarted"
    setup.pool.conversations.clear()
    await successor.stop()


async def test_an_upgraded_manager_replaces_containers_of_another_image(setup: Setup) -> None:
    await setup.client.get(events(1))
    setup.runtime.info = replace(setup.runtime.info, image="sha256:upgraded")
    successor = make_pool(setup.root, setup.runtime, setup.clock, setup.upstream)
    await successor.adopt()
    assert setup.runtime.containers == {}, "the old image is not adopted"
    setup.pool.conversations.clear()
    await successor.catalog.close()
    await successor.upstream.aclose()


def test_a_second_manager_on_the_same_run_volume_is_refused(root: Path) -> None:
    claim_run_root(root / "run")
    with pytest.raises(RuntimeError, match="another pool manager"):
        claim_run_root(root / "run")


async def test_a_failed_removal_blocks_neither_the_next_start_nor_a_restart(
    setup: Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    await setup.client.get(events(1))
    await setup.client.get(events(2))
    remove = setup.runtime.remove
    failing = {key(1), key(2)}

    async def flaky(name: str) -> None:
        if name in failing:
            failing.discard(name)
            raise PoolRuntimeError("removal already in progress")
        await remove(name)

    monkeypatch.setattr(setup.runtime, "remove", flaky)
    with pytest.raises(PoolRuntimeError):
        await setup.pool.remove(key(1))
    assert key(1) in setup.runtime.containers, "the old container still holds the name"
    assert (await setup.client.get(events(1))).status_code == 200, "the next start removes it"

    await setup.runtime.crash(key(2))
    successor = make_pool(setup.root, setup.runtime, setup.clock, setup.upstream)
    await successor.adopt()
    assert key(1) in successor.conversations, "one failed removal stops no adoption"
    setup.pool.conversations.clear()
    await successor.stop()


async def test_stop_removes_every_container_and_keeps_volumes(setup: Setup) -> None:
    await setup.client.get(events(1))
    await setup.client.get(events(2))
    await setup.pool.stop()
    assert setup.runtime.containers == {}
    assert setup.runtime.volume_keys == {key(1), key(2)}


async def test_the_sweep_removes_what_no_conversation_owns(setup: Setup) -> None:
    await setup.client.get(events(1))
    conv = setup.root / "run" / "conv"
    os.utime(conv / key(1), (0, 0))
    setup.containers.broken = True
    await setup.runtime.start(key(2), "n1", {}, Limits(1, 1.0, 1))
    setup.runtime.volume_keys.add(key(3))
    (conv / key(4)).mkdir()
    await setup.pool.sweep()
    assert set(setup.runtime.containers) == {key(1)}, "an untracked container is removed"
    assert setup.runtime.volume_keys == {key(1), key(2), key(3)}, "every volume is kept"
    assert (conv / key(3)).is_dir(), "and one without a run directory gets one back"
    assert not (conv / key(4)).exists(), "a run directory without a volume is removed"
    assert (conv / key(1)).stat().st_mtime > 0, "a running conversation is touched"


@pytest.mark.timeout(10)
async def test_the_sweep_never_removes_a_container_started_while_it_runs(
    setup: Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    loop = asyncio.get_running_loop()
    replacements: list[str] = []

    async def replace_leftover() -> None:
        # The sweep has already listed both old containers.
        assert setup.nonce(key(2)) == "n2"
        assert (await setup.client.get(events(2))).status_code == 200
        replacements.append(setup.nonce(key(2)))

    async def launch(name: str, env: Mapping[str, str]) -> Callable[[], Awaitable[None]]:
        if name == key(5):
            return replace_leftover
        stop = await setup.containers.launch(name, env)
        if env:
            # The replacement is listening. Do not charge OS scheduling
            # time against the readiness probe in this ownership test.
            now = loop.time()
            clock.setattr(loop, "time", lambda: now)
        return stop

    with monkeypatch.context() as clock:
        setup.runtime.launcher = launch
        setup.containers.broken = True
        await setup.runtime.start(key(5), "n5", {}, Limits(1, 1.0, 1))
        await setup.runtime.start(key(2), "n2", {}, Limits(1, 1.0, 1))
        setup.containers.broken = False
        await setup.pool.sweep()

    assert set(setup.runtime.containers) == {key(2)}
    assert replacements == [setup.nonce(key(2))]
    assert replacements[0] != "n2"
    assert setup.nonce(key(2)) == setup.pool.conversations[key(2)].nonce


async def test_retention_deletes_conversations_unused_for_keep_days(setup: Setup) -> None:
    await setup.client.get(events(1))
    day = 86400
    for n, age in ((1, 40 * day), (2, 31 * day), (3, 29 * day)):
        setup.runtime.volume_keys.add(key(n))
        for directory in (setup.root / "run" / "conv", setup.root / "checkpoints"):
            (directory / key(n)).mkdir(exist_ok=True)
            os.utime(directory / key(n), (setup.clock.now - age, setup.clock.now - age))
        setup.pool.name(setup.pool.conversation(key(n)), {"local/tiny"}, [])
        named = setup.root / "run" / "named" / key(n)
        os.utime(named, (setup.clock.now - age, setup.clock.now - age))
    await setup.pool.retain()
    assert setup.runtime.volume_keys == {key(1), key(3)}, "running and recent ones stay"
    for directory in ("run/conv", "checkpoints", "run/named"):
        assert {p.name for p in (setup.root / directory).glob("sh-*")} == {key(1), key(3)}


async def test_new_conversations_take_the_spare_for_good(root: Path) -> None:
    """The spare serves one conversation, still does after a manager restart that lost either
    volume, and an earlier conversation keeps its own container."""
    async with running(root, spare=1) as setup:
        await setup.client.get(events(1))
        await setup.pool.refill()
        spare = setup.containers.started[-1]
        assert setup.containers.started == [KEY, spare]
        await setup.pool.remove(KEY)
        await setup.client.get(events(1))
        replies = await asyncio.gather(
            setup.client.post("/v0/turns?session_id=session-2", json=turn_for(2, "hello")),
            setup.client.get(events(3)),
            setup.client.get(events(2)),
        )
        assert [reply.status_code for reply in replies] == [200, 200, 200]
        assert setup.containers.started == [KEY, spare, KEY, key(3)], "one start each, none for 2"
        assert {s.key for s in setup.containers.seen if "session-2" in s.path} == {spare}
        assert not setup.pool.spares

        await setup.pool.stop()
        shutil.rmtree(root / "run" / "homes")
        (root / "run" / "homes").mkdir()
        successor = make_pool(root, setup.runtime, setup.clock, setup.upstream, spare=1)
        await successor.adopt()
        assert successor.home(key(2), claim=True) == spare
        assert successor.home(KEY, claim=True) == KEY


async def test_a_failed_write_of_the_spare_record_leaves_no_half_record(root: Path) -> None:
    async with running(root, spare=1) as setup:
        await setup.pool.refill()
        (spare,) = setup.pool.spares
        first, second = setup.pool.config.homes
        shutil.rmtree(second)
        second.write_text("not a directory")
        with pytest.raises(OSError):
            setup.pool.home(key(2), claim=True)
        assert not (first / key(2)).exists() and key(2) not in setup.pool.homes
        assert setup.pool.spares == {spare}, "nobody holds it, so it stays on offer"
        second.unlink()
        second.mkdir()
        assert setup.pool.home(key(3), claim=True) == spare
        assert setup.pool.home(key(2), claim=True) == key(2), "the earlier failure took nothing"


async def test_a_spare_gives_way_and_leaves_nothing(root: Path) -> None:
    """A known conversation gets the slot of a spare, started or still starting, before any
    conversation loses its container; a spare is never the only slot."""
    async with running(root, spare=1, max_running=2) as setup:
        await setup.client.get(events(1))
        await setup.client.get(events(2))
        await setup.pool.remove(KEY)
        await setup.pool.refill()
        await setup.client.get(events(1))
        assert set(setup.runtime.containers) == {KEY, key(2)}, "the spare made room"

        await setup.pool.remove(KEY)

        async def spare_never_ready(
            started: str, env: Mapping[str, str]
        ) -> Callable[[], Awaitable[None]]:
            setup.containers.broken = started != KEY
            return await setup.containers.launch(started, env)

        setup.runtime.launcher = spare_never_ready
        refill = asyncio.create_task(setup.pool.refill())

        async def starting() -> bool:
            return len(setup.runtime.containers) == 2

        assert await eventually(starting)
        assert (await setup.client.get(events(1))).status_code == 200
        await refill
        assert set(setup.runtime.containers) == {KEY, key(2)}
        assert setup.runtime.volume_keys == {KEY, key(2)}, "a spare nobody took leaves no volume"
        assert {p.name for p in (root / "run" / "conv").iterdir()} == {KEY, key(2)}
        assert not setup.pool.spares
    async with running(root, spare=1, max_running=1) as setup:
        await setup.pool.refill()
        assert setup.containers.started == []


async def test_a_full_pool_frees_a_slot_for_a_spare_sooner(root: Path) -> None:
    async with running(root, spare=1, max_running=2) as setup:
        await setup.client.get(events(1))
        await setup.client.get(events(2))
        setup.clock.now += setup.pool.config.idle_s / 3 + 1
        await setup.pool.reap()
        assert set(setup.runtime.containers) == {key(2)}, "only the longest idle one"
        await setup.pool.refill()
        (spare,) = setup.pool.spares
        setup.clock.now += SPARE_KEEP_S + 1
        await setup.pool.reap()
        assert setup.runtime.volume_keys == {KEY, key(2)}, "an old spare is replaced"
        assert spare not in setup.pool.conversations


def test_the_pool_secret_is_made_once_and_tokens_are_scoped(root: Path) -> None:
    path = root / "pool" / "secret"
    secret = load_secret(path)
    assert len(secret) == 32 and load_secret(path) == secret
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    tokens = {
        derive(secret, "harness", KEY, "n1"),
        derive(secret, "pool", KEY, "n1"),
        derive(secret, "harness", key(2), "n1"),
        derive(secret, "harness", KEY, "n2"),
    }
    assert len(tokens) == 4, "purpose, key and nonce each change the token"


class _Socket(type(Path())):  # pyright: ignore[reportUntypedBaseClass]
    """A Docker socket path whose group is `gid`."""

    gid = 0

    def stat(self, **_: bool) -> os.stat_result:  # pyright: ignore[reportIncompatibleMethodOverride]
        return os.stat_result((0o140660, 1, 1, 1, 0, self.gid, 0, 0, 0, 0))


def test_the_manager_keeps_the_docker_sockets_group_unless_it_is_root() -> None:
    socket = _Socket("/var/run/docker.sock")
    socket.gid = 998
    assert socket_groups(socket) == [998] and socket_groups(None) == []
    socket.gid = 0
    with pytest.raises(RuntimeError, match="group 0"):
        socket_groups(socket)


def test_pool_settings_come_from_the_environment() -> None:
    config = PoolConfig.from_env(
        {
            "HARNESS_POOL_MAX_RUNNING": "8",
            "HARNESS_POOL_CPUS": "0.5",
            "HARNESS_POOL_EGRESS_ALLOW": "models.internal:8443",
        }
    )
    assert (config.max_running, config.cpus, config.idle_s, config.spare) == (8, 0.5, 900, 1)
    assert PoolConfig.from_env({"HARNESS_POOL_SPARE": "0"}).spare == 0, "0 turns spares off"
    assert config.egress_allow == {("models.internal", 8443)}
    bad_settings = (
        {"HARNESS_POOL_PIDS": "1.5"},
        {"HARNESS_POOL_IDLE_S": "-1"},
        {"HARNESS_POOL_EGRESS_ALLOW": "no-port"},
    )
    for bad in bad_settings:
        with pytest.raises(RuntimeError):
            PoolConfig.from_env(bad)


async def test_working_files_are_read_and_written_in_each_conversations_container(
    setup: Setup,
) -> None:
    source = "/v0/sessions/session-1/workspace?session_id=session-1"
    exported = await setup.client.get(source)
    assert exported.status_code == 200, exported.text
    body = {k: exported.json()[k] for k in ("content_b64", "sha256")}
    target = "/v0/sessions/session-2/workspace?session_id=session-2"
    assert (await setup.client.post(target, json=body)).json() == {"restored": True}
    seen = [(s.key, s.path) for s in setup.containers.seen if s.path.endswith("/workspace")]
    assert seen == [
        (key(1), "/v0/sessions/session-1/workspace"),
        (key(2), "/v0/sessions/session-2/workspace"),
    ]
