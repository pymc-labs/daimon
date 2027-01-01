"""MA transport fakes for mux and host test suites.

Provides transport-level fake helpers (handler functions, MARouter, combine_handlers)
and shared constants for building AsyncAnthropic instances backed by httpx.MockTransport.

Usage pattern:
    from mux.testing.drivers.anthropic.ma import build_fake_anthropic, make_fake_ma_handler
    client = build_fake_anthropic(make_fake_ma_handler())

Custom handler composition:
    from mux.testing.drivers.anthropic.ma import combine_handlers, NotHandled

    def my_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/custom":
            return httpx.Response(200, json={...})
        raise NotHandled

    client = build_fake_anthropic(combine_handlers(my_handler, make_fake_ma_handler()))
"""

from __future__ import annotations

import hashlib
import json
import re
import secrets
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, cast

import httpx
import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta import (
    BetaEnvironment,
    BetaManagedAgentsAgent,
    BetaManagedAgentsSession,
    SkillRetrieveResponse,
)
from anthropic.types.beta.beta_managed_agents_model_config import BetaManagedAgentsModelConfig

from mux.testing.drivers.anthropic.ma_models import (
    DEFAULT_MODEL_ID,
    SessionStatus,
    ma_agent,
    ma_environment,
    ma_session,
)

# ---------------------------------------------------------------------------
# Sentinel
# ---------------------------------------------------------------------------


class NotHandled(Exception):
    """Raise from a handler passed to combine_handlers to indicate this handler
    does not match the request. Routers/combine_handlers try the next handler."""


# ---------------------------------------------------------------------------
# Handler type + MARouter
# ---------------------------------------------------------------------------

Handler = Callable[[httpx.Request, re.Match[str]], httpx.Response]


def read_tool_enabled(tools: list[dict[str, Any]]) -> bool:
    """Whether a built-in toolset leaves the provider's read tool usable."""
    for entry in tools:
        if entry.get("type") != "agent_toolset_20260401":
            continue
        default = cast(dict[str, Any], entry.get("default_config") or {})
        enabled = default.get("enabled") is not False
        for config in cast(list[dict[str, Any]], entry.get("configs") or []):
            if config.get("name") == "read" and config.get("enabled") is not None:
                enabled = bool(config["enabled"])
        if enabled:
            return True
    return False


def _skills_without_read(body: dict[str, Any]) -> bool:
    return bool(body.get("skills")) and not read_tool_enabled(body.get("tools") or [])


@dataclass
class MARouter:
    """Minimal path-regex router for an httpx.MockTransport handler.

    Build routes with .add(), then pass .dispatch as the handler to
    build_fake_anthropic or httpx.MockTransport directly.
    """

    routes: list[tuple[str, re.Pattern[str], Handler]] = field(
        default_factory=list[tuple[str, re.Pattern[str], Handler]]
    )

    def add(self, method: str, path_re: str, handler: Handler) -> None:
        self.routes.append((method.upper(), re.compile(path_re), handler))

    def add_agent(self, agent: BetaManagedAgentsAgent) -> None:
        """Serve `GET /v1/agents/{agent.id}` (the exact id only)."""
        body = agent.model_dump(mode="json")
        self.add("GET", rf"/v1/agents/{re.escape(agent.id)}", lambda _r, _m: _json_200(body))

    def add_environment(self, environment: BetaEnvironment) -> None:
        """Serve `GET /v1/environments/{environment.id}` (the exact id only)."""
        body = environment.model_dump(mode="json")
        self.add(
            "GET",
            rf"/v1/environments/{re.escape(environment.id)}",
            lambda _r, _m: _json_200(body),
        )

    def add_session(self, session: BetaManagedAgentsSession, *, with_archive: bool = False) -> None:
        """Serve the exact session's retrieve and, optionally, archive endpoints."""
        body = session.model_dump(mode="json")
        self.add("GET", rf"/v1/sessions/{re.escape(session.id)}", lambda _r, _m: _json_200(body))
        if with_archive:

            def archive(_request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
                now = datetime.now(UTC).isoformat()
                body.update(archived_at=now, updated_at=now)
                return _json_200(body)

            self.add("POST", rf"/v1/sessions/{re.escape(session.id)}/archive", archive)

    def add_agent_list(self, *agents: BetaManagedAgentsAgent) -> None:
        """Serve `GET /v1/agents` with exactly these agents (the resolver's tag lookup)."""
        items = [agent.model_dump(mode="json") for agent in agents]
        self.add("GET", r"/v1/agents", lambda _r, _m: list_response(items))

    def add_environment_list(self, *environments: BetaEnvironment) -> None:
        """Serve `GET /v1/environments` with exactly these environments."""
        items = [environment.model_dump(mode="json") for environment in environments]
        self.add("GET", r"/v1/environments", lambda _r, _m: environment_list_response(items))

    def dispatch(self, request: httpx.Request) -> httpx.Response:
        for method, pattern, handler in self.routes:
            if request.method != method:
                continue
            match = pattern.fullmatch(request.url.path)
            if match is None:
                continue
            try:
                return handler(request, match)
            except NotHandled:
                # A path match can still decline a query it does not script.
                # Keep looking; exhausted routes still fail closed below.
                continue
        raise AssertionError(
            f"MARouter: no route for {request.method} {request.url.path} "
            f"(registered: {[(m, p.pattern) for m, p, _ in self.routes]})"
        )


def _json_200(body: dict[str, Any]) -> httpx.Response:
    return httpx.Response(200, json=body)


# ---------------------------------------------------------------------------
# Utility functions
# ---------------------------------------------------------------------------


def json_body(request: httpx.Request) -> dict[str, Any]:
    """Decode the JSON body of an httpx.Request for inline assertions."""
    return json.loads(request.content.decode("utf-8")) if request.content else {}  # type: ignore[return-value]


def list_response(data: list[dict[str, Any]]) -> httpx.Response:
    """MA LIST shape on its last page: {data: [...]}, with no `next_page`.

    Live fact (observed 2026-12-26) for agents, sessions and vaults.
    """
    return httpx.Response(200, json={"data": data})


def environment_list_response(data: list[dict[str, Any]]) -> httpx.Response:
    """The environment list's last page: the one list that sends `next_page: null` (observed
    2026-12-26)."""
    return httpx.Response(200, json={"data": data, "next_page": None})


def not_found_response(message: str) -> httpx.Response:
    """MA 404 error shape."""
    return httpx.Response(
        404,
        json={"type": "error", "error": {"type": "not_found_error", "message": message}},
    )


def skill_response(skill_id: str, display_title: str | None = None) -> dict[str, Any]:
    """A validated `GET /v1/skills/{id}` body for a custom skill."""
    return SkillRetrieveResponse(
        id=skill_id,
        type="skill",
        source="custom",
        display_title=display_title or skill_id,
        latest_version="1",
        created_at="2026-01-01T00:00:00Z",
        updated_at="2026-01-01T00:00:00Z",
    ).model_dump(mode="json")


def sse_response(events: list[dict[str, Any]]) -> httpx.Response:
    """Build an httpx.Response that emits SSE events for the SDK's stream parser.

    Each event dict must have a 'type' key (used as the SSE event name)
    and is serialized as the SSE data line.
    """
    chunks: list[str] = []
    for event in events:
        event_type = event["type"]
        data = json.dumps(event)
        chunks.append(f"event: {event_type}\ndata: {data}\n\n")
    body = "".join(chunks)
    return httpx.Response(
        200,
        headers={"content-type": "text/event-stream"},
        content=body.encode(),
    )


def send_events_response(data: list[dict[str, Any]] | None = None) -> httpx.Response:
    """Response for POST /v1/sessions/{id}/events."""
    return httpx.Response(200, json={"data": data})


def session_response(
    *,
    session_id: str,
    status: SessionStatus = "idle",
    agent_id: str | None = None,
    environment_id: str = "env_test",
    metadata: dict[str, str] | None = None,
) -> httpx.Response:
    """Response for GET /v1/sessions/{id} (the SDK's `beta.sessions.retrieve`).

    After plan 19-02, a driver-driven SSE script that ends without a terminal
    event makes the driver check session status, so every transport-level
    test that drives the driver needs this route registered.

    Built on `ma_session`; a fresh `agent_...` id is minted when `agent_id`
    is omitted, as a live create would.
    """
    session = ma_session(
        id=session_id,
        status=status,
        agent_id=agent_id or ma_id("agent"),
        environment_id=environment_id,
        metadata=metadata,
        created_at=datetime.now(UTC),
    )
    return httpx.Response(200, json=session.model_dump(mode="json"))


# ---------------------------------------------------------------------------
# combine_handlers
# ---------------------------------------------------------------------------


def combine_handlers(
    *handlers: Callable[[httpx.Request], httpx.Response],
) -> Callable[[httpx.Request], httpx.Response]:
    """Combine multiple handlers into one.

    Each handler either returns an httpx.Response or raises NotHandled.
    Handlers are tried in order; the first matching handler wins.
    If no handler matches, raises AssertionError with a descriptive message.
    """

    def combined(request: httpx.Request) -> httpx.Response:
        for handler in handlers:
            try:
                return handler(request)
            except NotHandled:
                continue
        raise AssertionError(f"No handler matched {request.method} {request.url.path}")

    return combined


# ---------------------------------------------------------------------------
# AsyncAnthropic builders
# ---------------------------------------------------------------------------


def build_fake_anthropic(
    handler: Callable[[httpx.Request], httpx.Response],
) -> AsyncAnthropic:
    """Return a real AsyncAnthropic whose HTTP transport is a MockTransport.

    `handler` is required. Tests compose their own handler (or use MARouter /
    combine_handlers / make_fake_ma_handler) and pass it here. The real SDK
    code path runs in full (parameter validation, response parsing).
    """
    from anthropic import DEFAULT_TIMEOUT

    from mux.testing.isolated_sdk import build_async_anthropic

    # Preserve this builder's SDK defaults while refusing ambient credentials,
    # signing keys, headers and routes before constructing its HTTP client.
    return build_async_anthropic(
        transport=httpx.MockTransport(handler),
        api_key="test",
        base_url="https://api.anthropic.com",
        headers={},
        max_retries=2,
        timeout=DEFAULT_TIMEOUT,
    )


def build_stub_anthropic(
    handler: Callable[[httpx.Request], httpx.Response] | None = None,
) -> AsyncAnthropic:
    """Return a real AsyncAnthropic with an optional handler.

    Default handler returns 200 with an empty JSON body — enough for tests
    that only need `client` to type-check as `AsyncAnthropic` and never
    actually invoke a `beta.*` method. Pass a real handler for tests that
    need specific responses.
    """

    def _noop(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={})

    return build_fake_anthropic(handler or _noop)


def build_no_retry_anthropic(
    handler: Callable[[httpx.Request], httpx.Response] | MARouter,
) -> AsyncAnthropic:
    """`build_fake_anthropic` with the SDK's own retries disabled.

    The SDK auto-retries 409/429/5xx (max_retries=2), which would consume a
    scripted conflict before the code under test can see it. A `MARouter`
    is accepted directly so callers need not spell `.dispatch`.
    """
    from anthropic import DEFAULT_TIMEOUT

    from mux.testing.isolated_sdk import build_async_anthropic

    dispatch = handler.dispatch if isinstance(handler, MARouter) else handler
    return build_async_anthropic(
        transport=httpx.MockTransport(dispatch),
        api_key="test",
        base_url="https://api.anthropic.com",
        headers={},
        max_retries=0,
        timeout=DEFAULT_TIMEOUT,
    )


@pytest.fixture
def stub_anthropic() -> AsyncAnthropic:
    """AsyncAnthropic with a no-op 200 handler. Decorative; for tests that
    never call through to `beta.*`.

    Import into a package's `conftest.py` (`from mux.testing.drivers.anthropic.ma import
    stub_anthropic  # noqa: F401`) to make it discoverable by pytest.
    """
    return build_stub_anthropic()


@pytest.fixture
def make_stub_anthropic() -> Callable[
    [Callable[[httpx.Request], httpx.Response] | None], AsyncAnthropic
]:
    """Factory fixture: tests that need a custom handler call
    `make_stub_anthropic(handler)` to build an AsyncAnthropic that routes
    to it. Returned type matches `build_stub_anthropic`'s signature.

    Import into a package's `conftest.py` (`from mux.testing.drivers.anthropic.ma import
    make_stub_anthropic  # noqa: F401`) to make it discoverable by pytest.
    """
    return build_stub_anthropic


# ---------------------------------------------------------------------------
# Stateful agent CRUD handler
# ---------------------------------------------------------------------------


def ma_id(prefix: str) -> str:
    """Mimic MA's prefixed-ID shape: e.g. ``agent_017vXaNG5P7Fu1g4orggSwEY``."""
    return f"{prefix}_{secrets.token_urlsafe(18).replace('-', '').replace('_', '')[:24]}"


def _agent_response(
    *,
    agent_id: str | None = None,
    name: str = "uat-agent",
    model: str = DEFAULT_MODEL_ID,
    system: str | None = None,
    metadata: dict[str, str] | None = None,
    mcp_servers: list[dict[str, object]] | None = None,
    tools: list[dict[str, object]] | None = None,
    skills: list[dict[str, object]] | None = None,
    version: int = 1,
) -> dict[str, object]:
    """Build a payload shaped like MA's BetaManagedAgentsAgent.

    The frame (ids, timestamps, model, metadata) comes from `ma_agent`. The
    `tools` / `mcp_servers` / `skills` lists are echoed back verbatim, the
    way `make_fake_ma_handler` returns whatever a create/update sent: those
    arrive in the SDK's *request* shape (`default_config` optional, no
    resolved `enabled` flags), which the response models would reject.
    """
    now = datetime.now(UTC)
    payload: dict[str, object] = ma_agent(
        id=agent_id or ma_id("agent"),
        name=name,
        model=BetaManagedAgentsModelConfig(id=model, speed="standard"),
        system=system,
        metadata=metadata,
        version=version,
        created_at=now,
    ).model_dump(mode="json")
    payload["mcp_servers"] = mcp_servers or []
    payload["tools"] = tools or []
    payload["skills"] = skills or []
    return payload


def _environment_response(
    *,
    environment_id: str,
    name: str = "test-env",
    description: str = "",
    metadata: dict[str, str] | None = None,
) -> BetaEnvironment:
    """A validated BetaEnvironment with fresh timestamps (see `ma_environment`)."""
    now = datetime.now(UTC).isoformat()
    return ma_environment(
        id=environment_id,
        name=name,
        description=description,
        metadata=metadata,
        created_at=now,
    )


def make_archive_agent_handler(
    *, name: str = "doomed", model: str = DEFAULT_MODEL_ID
) -> Callable[[httpx.Request], httpx.Response]:
    """Handle `POST /v1/agents/{id}/archive`, which `make_fake_ma_handler`
    does not implement. Raises `NotHandled` otherwise, so it composes via
    `combine_handlers` in front of the agent fake."""

    def handler(request: httpx.Request) -> httpx.Response:
        m = re.fullmatch(r"/v1/agents/(?P<id>[^/]+)/archive", request.url.path)
        if request.method != "POST" or not m:
            raise NotHandled
        now = datetime.now(UTC)
        archived = ma_agent(
            id=m.group("id"),
            name=name,
            model=BetaManagedAgentsModelConfig(id=model, speed="standard"),
            version=2,
            created_at=now,
            archived_at=now,
        )
        return httpx.Response(200, json=archived.model_dump(mode="json"))

    return handler


def _validate_mcp_toolset_crossref(payload: dict[str, Any]) -> str | None:
    """Real MA rule: every name in mcp_servers must be referenced by a
    mcp_toolset entry in tools. Return error message if violated, else None.

    Payload is raw parsed JSON from an httpx request body, so its values are
    genuinely `Any` (per guideline:typing — explicit `Any` for SDK payloads).
    """
    servers: list[dict[str, Any]] = payload.get("mcp_servers") or []
    tools: list[dict[str, Any]] = payload.get("tools") or []
    server_names = {s.get("name") for s in servers}
    referenced = {t.get("mcp_server_name") for t in tools if t.get("type") == "mcp_toolset"}
    missing = sorted(n for n in server_names if n not in referenced and isinstance(n, str))
    if missing:
        return (
            f"Agent has invalid configuration: failed to update agent: "
            f"mcp_servers {missing} declared but no mcp_toolset in tools "
            f"references them"
        )
    return None


@dataclass
class FakeMAState:
    """In-memory agent store shared between the MA agent-CRUD fake and other
    fakes that need to read agent specs (e.g. the sessions fake freezing an
    agent snapshot at session-create time).

    Extracted from `make_fake_ma_handler`'s local closure so it can be
    injected and shared — `make_fake_ma_handler(state=None)` keeps today's
    behaviour (a private, handler-local store) unchanged.

    `agent_versions` is a full history keyed by (agent_id, version number):
    `agents` alone only ever holds the LATEST version (each `agents.update`
    overwrites it in place), so a caller pinning an explicit prior version
    (e.g. `make_fake_sessions_handler`'s session-create, which accepts
    `{"type": "agent", "id": ..., "version": N}`) needs the historical
    snapshot, not whatever is current.
    """

    agents: dict[str, dict[str, object]] = field(default_factory=dict[str, dict[str, object]])
    agent_versions: dict[str, dict[int, dict[str, object]]] = field(
        default_factory=dict[str, dict[int, dict[str, object]]]
    )


METADATA_NULL = (
    'Failed to parse request: field "metadata": null is not a valid value for a map field; '
    "omit the field to preserve, or set individual keys to null to delete them"
)


def patch_agent_metadata(held: Mapping[str, str], sent: Mapping[str, str | None]) -> dict[str, str]:
    """The metadata an agent that holds `held` has after an update that sends `sent`.

    Observed live 2026-12-31 UTC: a key the update leaves out is kept, and a null deletes its key.
    """
    metadata = dict(held)
    for key, value in sent.items():
        if value is None:
            metadata.pop(key, None)
        else:
            metadata[key] = value
    return metadata


def make_fake_ma_handler(
    state: FakeMAState | None = None,
) -> Callable[[httpx.Request], httpx.Response]:
    """Stateful fake handler for MA agent CRUD.

    Tracks created agents in memory so PATCH can update them. Validates the
    mcp_servers <-> mcp_toolset cross-reference on POST and PATCH.

    Pass a `FakeMAState` to share the agent store with another fake (e.g.
    `make_fake_sessions_handler`, which reads agent specs at session-create
    time to freeze a session's agent snapshot). Omit it for today's
    behaviour: a private store scoped to this handler.

    Returns a plain callable (not decorated) — wrap with build_fake_anthropic
    to get an AsyncAnthropic client.
    """
    st = state if state is not None else FakeMAState()
    store = st.agents

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        method = request.method

        # GET /v1/agents — list
        if method == "GET" and path == "/v1/agents":
            return httpx.Response(200, json={"data": list(store.values()), "has_more": False})

        # GET /v1/skills — empty list (the mount-name guards list skills before
        # create/attach; tests that need real rows layer their own handler on top)
        if method == "GET" and path == "/v1/skills":
            return httpx.Response(200, json={"data": [], "next_page": None})

        # GET /v1/skills/{id}/versions — a delete lists versions first
        if method == "GET" and re.fullmatch(r"/v1/skills/[^/]+/versions", path):
            return httpx.Response(200, json={"data": [], "has_more": False})

        # POST /v1/agents — create
        if method == "POST" and path == "/v1/agents":
            body: dict[str, Any] = json.loads(request.content)
            err = _validate_mcp_toolset_crossref(body)
            if err is None and _skills_without_read(body):
                err = "agent.tools: skills require the read tool; keep read enabled."
            if err:
                return httpx.Response(
                    400,
                    json={
                        "type": "error",
                        "error": {"type": "invalid_request_error", "message": err},
                    },
                )
            # A create may spell `model` as the config dict form
            # (`{"id": ..., "speed": ...}`, what a fork copies off a live
            # agent) or as the bare id string; the response carries the id.
            match body.get("model", DEFAULT_MODEL_ID):
                case {"id": str(model_id)} | str(model_id):
                    pass
                case other:
                    raise AssertionError(f"make_fake_ma_handler: unexpected model {other!r}")
            agent = _agent_response(
                name=body.get("name", "unnamed"),
                model=model_id,
                system=body.get("system"),
                metadata=body.get("metadata", {}),
                mcp_servers=body.get("mcp_servers", []),
                tools=body.get("tools", []),
                skills=body.get("skills", []),
                version=1,
            )
            store[agent["id"]] = agent  # pyright: ignore[reportArgumentType]
            st.agent_versions.setdefault(str(agent["id"]), {})[1] = dict(agent)
            return httpx.Response(200, json=agent)

        # GET /v1/environments/{id} — retrieve single environment
        m = re.match(r"^/v1/environments/(?P<id>[^/]+)$", path)
        if m and method == "GET":
            environment_id = m.group("id")
            env = _environment_response(environment_id=environment_id)
            return httpx.Response(200, json=env.model_dump(mode="json"))

        # GET /v1/agents/{id} — retrieve single agent
        m = re.match(r"^/v1/agents/(?P<id>[^/]+)$", path)
        if m and method == "GET":
            agent_id = m.group("id")
            if agent_id not in store:
                return httpx.Response(
                    404,
                    json={
                        "type": "error",
                        "error": {"type": "not_found_error", "message": "no such agent"},
                    },
                )
            if (version := request.url.params.get("version")) is not None:
                stored = st.agent_versions.get(agent_id, {}).get(int(version))
                if stored is None:
                    return httpx.Response(
                        404,
                        json={
                            "type": "error",
                            "error": {"type": "not_found_error", "message": "no such version"},
                        },
                    )
                return httpx.Response(200, json=stored)
            return httpx.Response(200, json=store[agent_id])

        # PATCH/POST /v1/agents/{id} — update (MA uses POST for updates)
        m = re.match(r"^/v1/agents/(?P<id>[^/]+)$", path)
        if m and method in {"PATCH", "POST"}:
            agent_id = m.group("id")
            if agent_id not in store:
                return httpx.Response(
                    404,
                    json={
                        "type": "error",
                        "error": {"type": "not_found_error", "message": "no such agent"},
                    },
                )
            body = json.loads(request.content)
            existing = store[agent_id]
            merged: dict[str, object] = {**existing, **body}
            if "metadata" in body:
                if body["metadata"] is None:
                    # Observed live 2027-01-01 UTC: a null in place of the map is refused.
                    return httpx.Response(
                        400,
                        json={
                            "type": "error",
                            "error": {"type": "invalid_request_error", "message": METADATA_NULL},
                        },
                    )
                held = cast("dict[str, str]", existing["metadata"])
                merged["metadata"] = patch_agent_metadata(held, body["metadata"])
            if isinstance(body.get("model"), str):
                # The response carries the model config form, as a create's does.
                merged["model"] = {"id": body["model"], "speed": "standard"}
            err = _validate_mcp_toolset_crossref(merged)
            if err is None and _skills_without_read(merged):
                err = "agent.tools: skills require the read tool; keep read enabled."
            if err:
                return httpx.Response(
                    400,
                    json={
                        "type": "error",
                        "error": {"type": "invalid_request_error", "message": err},
                    },
                )
            merged["version"] = existing.get("version", 1) + 1  # pyright: ignore[reportOperatorIssue]
            store[agent_id] = merged
            st.agent_versions.setdefault(agent_id, {})[merged["version"]] = dict(merged)  # pyright: ignore[reportArgumentType]
            return httpx.Response(200, json=merged)

        return httpx.Response(404, json={"error": f"unhandled {method} {path}"})

    return handler


# ---------------------------------------------------------------------------
# Stateful memory-store fake (agent memory feature)
# ---------------------------------------------------------------------------


def _prefix_match(path: str, prefix: str) -> bool:
    """Match path against a segment-aware prefix.

    Matches whole path segments: /notes/ matches /notes/todo.md but NOT /notes-archive/todo.md.
    """
    if prefix == "/":
        return True
    norm = prefix.rstrip("/") + "/"
    return path == prefix or path.startswith(norm)


@dataclass
class FakeMemoryStoreState:
    """In-memory state shared between a memory-store fake and test assertions."""

    stores: dict[str, dict[str, Any]] = field(default_factory=dict[str, dict[str, Any]])
    memories: dict[str, list[dict[str, Any]]] = field(
        default_factory=dict[str, list[dict[str, Any]]]
    )
    delete_failures: set[str] = field(default_factory=set[str])
    fetch_failures: set[str] = field(default_factory=set[str])
    delete_in_use: set[str] = field(default_factory=set[str])
    delete_ambiguous_deleted: set[str] = field(default_factory=set[str])
    delete_ambiguous_kept: set[str] = field(default_factory=set[str])
    delete_interruptions: set[str] = field(default_factory=set[str])
    delete_calls: list[str] = field(default_factory=list[str])


class FakeProviderInterrupted(BaseException):
    """Synthetic process stop after a provider mutation, before the HTTP reply."""


def _memory_store_response(
    *,
    store_id: str,
    name: str,
    description: str | None,
    metadata: dict[str, str] | None,
    archived_at: str | None = None,
) -> dict[str, Any]:
    """Payload shaped like BetaManagedAgentsMemoryStore."""
    now = datetime.now(UTC).isoformat()
    return {
        "id": store_id,
        "type": "memory_store",
        "name": name,
        "description": description,
        "metadata": metadata or {},
        "created_at": now,
        "updated_at": now,
        "archived_at": archived_at,
    }


def _memory_response(*, store_id: str, path: str, content: str) -> dict[str, Any]:
    """Payload shaped like BetaManagedAgentsMemory (memory_stores/ namespace)."""
    now = datetime.now(UTC).isoformat()
    return {
        "id": ma_id("mem"),
        "type": "memory",
        "memory_store_id": store_id,
        "memory_version_id": ma_id("memver"),
        "path": path,
        "content": content,
        "content_sha256": hashlib.sha256(content.encode()).hexdigest(),
        "content_size_bytes": len(content.encode()),
        "created_at": now,
        "updated_at": now,
    }


def _memory_view(mem: dict[str, Any], view: str) -> dict[str, Any]:
    """Apply the API's view semantics: `content` is populated only for
    `view=full`; the default `basic` view nulls it (sha/size stay populated)."""
    if view == "full":
        return mem
    redacted = dict(mem)
    redacted["content"] = None
    return redacted


def make_fake_memory_store_handler(
    state: FakeMemoryStoreState | None = None,
) -> Callable[[httpx.Request], httpx.Response]:
    """Stateful fake for /v1/memory_stores endpoints.

    Raises NotHandled for non-memory paths — compose with other handlers via
    combine_handlers. Covers: store create/retrieve/update/archive/delete
    (an update's metadata is a patch: a null value removes the key), memory
    create/list/retrieve/update/delete (update honours a content_sha256
    precondition). Versions endpoints are out of scope.

    When combining with make_fake_ma_handler (which returns a 404 catch-all),
    pass this handler first to combine_handlers() so requests are tried here before fallthrough.
    """
    st = state if state is not None else FakeMemoryStoreState()

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        method = request.method

        if method == "GET" and path == "/v1/memory_stores":
            # Observed in the staging shape probe: the final page omits next_page.
            include_archived = request.url.params.get("include_archived") == "true"
            stores = [
                store
                for store in st.stores.values()
                if include_archived or store.get("archived_at") is None
            ]
            page = int(request.url.params.get("page", "0"))
            limit = int(request.url.params.get("limit", "100"))
            segment = stores[page : page + limit]
            if page + limit < len(stores):
                return httpx.Response(200, json={"data": segment, "next_page": str(page + limit)})
            return list_response(segment)

        if method == "POST" and path == "/v1/memory_stores":
            body = json_body(request)
            store_id = ma_id("memstore")
            store = _memory_store_response(
                store_id=store_id,
                name=str(body.get("name", "")),
                description=body.get("description"),
                metadata=body.get("metadata"),
            )
            st.stores[store_id] = store
            st.memories.setdefault(store_id, [])
            return httpx.Response(200, json=store)

        m = re.fullmatch(r"/v1/memory_stores/(?P<sid>[^/]+)/memories", path)
        if m and method == "POST":
            sid = m.group("sid")
            if sid not in st.stores:
                return not_found_response("no such store")
            body = json_body(request)
            mem = _memory_response(
                store_id=sid, path=str(body["path"]), content=str(body.get("content", ""))
            )
            st.memories[sid].append(mem)
            return httpx.Response(200, json=mem)

        if m and method == "GET":
            sid = m.group("sid")
            if sid not in st.stores:
                return not_found_response("no such store")
            prefix = request.url.params.get("path_prefix", "/")
            view = request.url.params.get("view", "basic")
            data = [
                _memory_view(x, view)
                for x in st.memories.get(sid, [])
                if _prefix_match(x["path"], prefix)
            ]
            return list_response(data)

        m = re.fullmatch(r"/v1/memory_stores/(?P<sid>[^/]+)/memories/(?P<mid>[^/]+)", path)
        if m and method == "DELETE":
            sid, mid = m.group("sid"), m.group("mid")
            expected = request.url.params.get("expected_content_sha256")
            current = next((x for x in st.memories.get(sid, []) if x["id"] == mid), None)
            if (
                expected is not None
                and current is not None
                and current.get("content_sha256") != expected
            ):
                return httpx.Response(
                    409, json={"type": "error", "error": {"type": "conflict_error"}}
                )
            kept = [x for x in st.memories.get(sid, []) if x["id"] != mid]
            if len(kept) == len(st.memories.get(sid, [])):
                return not_found_response("no such memory")
            st.memories[sid] = kept
            return httpx.Response(200, json={"id": mid, "type": "memory_deleted"})
        if m and method == "POST":
            sid, mid = m.group("sid"), m.group("mid")
            body = json_body(request)
            current = next((x for x in st.memories.get(sid, []) if x["id"] == mid), None)
            if current is None:
                return not_found_response("no such memory")
            precondition: dict[str, Any] = body.get("precondition") or {}
            if precondition.get("content_sha256") not in (None, current["content_sha256"]):
                return httpx.Response(
                    409, json={"type": "error", "error": {"type": "conflict_error"}}
                )
            content = str(body.get("content", current["content"]))
            current.update(
                content=content,
                content_sha256=hashlib.sha256(content.encode()).hexdigest(),
                content_size_bytes=len(content.encode()),
                memory_version_id=ma_id("memver"),
                updated_at=datetime.now(UTC).isoformat(),
            )
            return httpx.Response(200, json=_memory_view(current, "full"))
        if m and method == "GET":
            sid, mid = m.group("sid"), m.group("mid")
            view = request.url.params.get("view", "basic")
            for x in st.memories.get(sid, []):
                if x["id"] == mid:
                    return httpx.Response(200, json=_memory_view(x, view))
            return not_found_response("no such memory")

        m = re.fullmatch(r"/v1/memory_stores/(?P<sid>[^/]+)/archive", path)
        if m and method == "POST":
            sid = m.group("sid")
            store = st.stores.get(sid)
            if store is None:
                return not_found_response("no such store")
            store["archived_at"] = datetime.now(UTC).isoformat()
            return httpx.Response(200, json=store)

        m = re.fullmatch(r"/v1/memory_stores/(?P<sid>[^/]+)", path)
        if m and method == "DELETE":
            sid = m.group("sid")
            st.delete_calls.append(sid)
            if sid in st.delete_ambiguous_deleted or sid in st.delete_ambiguous_kept:
                deleted = sid in st.delete_ambiguous_deleted
                st.delete_ambiguous_deleted.discard(sid)
                st.delete_ambiguous_kept.discard(sid)
                if deleted:
                    st.stores.pop(sid, None)
                    st.memories.pop(sid, None)
                # Synthetic ambiguous reply: the caller cannot infer the mutation.
                return httpx.Response(
                    503,
                    json={
                        "type": "error",
                        "error": {"type": "api_error", "message": "unavailable"},
                    },
                )
            if sid in st.delete_in_use:
                # Synthetic contingency: staging accepted deletion while attached.
                return httpx.Response(
                    409,
                    json={
                        "type": "error",
                        "error": {
                            "type": "conflict_error",
                            "message": "store is in use by a conversation",
                        },
                    },
                )
            if sid in st.delete_failures:
                st.delete_failures.remove(sid)
                return httpx.Response(
                    400,
                    json={
                        "type": "error",
                        "error": {"type": "invalid_request_error", "message": "simulated refusal"},
                    },
                )
            if sid not in st.stores:
                return not_found_response("no such store")
            del st.stores[sid]
            st.memories.pop(sid, None)
            if sid in st.delete_interruptions:
                # Synthetic process interruption after the provider mutation.
                st.delete_interruptions.remove(sid)
                raise FakeProviderInterrupted("interrupted after provider delete")
            return httpx.Response(200, json={"id": sid, "type": "memory_store_deleted"})

        if m and method == "GET":
            sid = m.group("sid")
            if sid in st.fetch_failures:
                st.fetch_failures.remove(sid)
                return httpx.Response(
                    503,
                    json={
                        "type": "error",
                        "error": {
                            "type": "api_error",
                            "message": "simulated transient fetch failure",
                        },
                    },
                )
            store = st.stores.get(sid)
            if store is None:
                return not_found_response("no such store")
            return httpx.Response(200, json=store)

        if m and method == "POST":
            sid = m.group("sid")
            store = st.stores.get(sid)
            if store is None:
                return not_found_response("no such store")
            body = json_body(request)
            # Metadata is a patch: a key sent as null is removed.
            metadata: dict[str, Any] = {
                **(store.get("metadata") or {}),
                **(body.pop("metadata", None) or {}),
            }
            store["metadata"] = {key: value for key, value in metadata.items() if value is not None}
            store.update(
                {key: body[key] for key in ("name", "description") if key in body},
                updated_at=datetime.now(UTC).isoformat(),
            )
            return httpx.Response(200, json=store)

        raise NotHandled

    return handler
