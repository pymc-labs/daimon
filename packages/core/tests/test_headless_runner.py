"""Tests for daimon.core.headless_runner.run_turn.

Non-interactive turn driver — opens an MA session, sends a single trigger
message, drains SSE through the turn-state reducers until terminal `status_idle`,
returns the complete final message.

Tests use transport-level fakes via build_fake_anthropic and MARouter from
daimon.testing.ma. SDK event and session objects are constructed inline at
each call site per guideline:testing — no factories, no model_construct.

All tests include a terminal status_idle event that triggers `break` in
`run_turn` before the stream closes. With transport-level SSE (where the HTTP
response body ends after all events), the SDK's stream parser closes the
iterator naturally. Since `run_turn` breaks on `status_idle` before reaching
the end, the closed-stream behavior is equivalent. The old _FakeAsyncIter
blocking behavior is not needed.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import io
import json
import uuid
from collections.abc import Awaitable, Callable, Collection
from dataclasses import replace
from types import SimpleNamespace
from typing import Any, Literal
from unittest.mock import AsyncMock

import anthropic
import httpx
import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta import (
    BetaManagedAgentsAgent,
    FileMetadata,
)
from anthropic.types.beta.sessions import (
    BetaManagedAgentsAgentMCPToolUseEvent,
    BetaManagedAgentsSessionEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_agent_message_event import (
    BetaManagedAgentsAgentMessageEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_retry_status_terminal import (
    BetaManagedAgentsRetryStatusTerminal,
)
from anthropic.types.beta.sessions.beta_managed_agents_session_end_turn import (
    BetaManagedAgentsSessionEndTurn,
)
from anthropic.types.beta.sessions.beta_managed_agents_session_error_event import (
    BetaManagedAgentsSessionErrorEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_session_requires_action import (
    BetaManagedAgentsSessionRequiresAction,
)
from anthropic.types.beta.sessions.beta_managed_agents_session_status_idle_event import (
    BetaManagedAgentsSessionStatusIdleEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_span_model_request_end_event import (
    BetaManagedAgentsSpanModelRequestEndEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_text_block import (
    BetaManagedAgentsTextBlock,
)
from anthropic.types.beta.sessions.beta_managed_agents_unknown_error import (
    BetaManagedAgentsUnknownError,
)
from daimon.core import headless_runner, usage_sweep
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    McpSettings,
    RepoMemorySettings,
    Settings,
)
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_BILLING_EXEMPT,
    MA_METADATA_KEY_WORKFLOW_RUN,
    MA_METADATA_KEY_WORKFLOW_STEP,
)
from daimon.core.errors import TurnError
from daimon.core.execution_grant import current_execution
from daimon.core.github_app_session import AppSessionAccess, AppToken
from daimon.core.lead_intake_execution import DECIDE_STEP_TOOLS, DECIDE_TOOL
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.rule_views import RoutineOrigin
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.tenants import get_tenant
from daimon.core.tool_safety import OPEN_TOOL_SAFETY, ToolCall
from daimon.core.turn.posture import PolicyApproval
from daimon.core.turn.unattended_capabilities import StepSessionRefused, StepTools
from daimon.core.workflows.agent_step import step_session_tools, tools_of
from daimon.core.workflows.spec import AgentNode
from daimon.core.workflows.step_session_terms import for_step
from daimon.testing.builders import new_agent_file
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from daimon.testing.workflows import make_settings
from mux.errors import ScopeViolation
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    MARouter,
    build_fake_anthropic,
    combine_handlers,
    list_response,
    make_fake_ma_handler,
    session_response,
    sse_response,
)
from mux.testing.drivers.anthropic.ma_models import ma_model_usage, ma_session, ma_session_agent
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .turn_io_support import HeadlessIdentity, TurnIOSpy

_NOW = dt.datetime(2026, 4, 1, 12, 0, 0, tzinfo=dt.UTC)
_SESSION_ID = "ses_test"
_MODEL_ID = "claude-sonnet-4-5"

RunTurn = Callable[..., Awaitable[str]]


@pytest.fixture
def run_turn(headless_identity: HeadlessIdentity, turn_io_used: TurnIOSpy) -> RunTurn:
    """`headless_runner.run_turn` for a real tenant and account.

    A test overrides any of the three by passing it. Every turn it drives must
    have used mux turn I/O: a turn that never reached the driver (a refusal, a
    deadline breach during assembly) is held only to not having used any other.
    """

    async def bound(**kwargs: Any) -> str:
        kwargs.setdefault("tenant_id", headless_identity.tenant_id)
        kwargs.setdefault("account_id", headless_identity.account_id)
        kwargs.setdefault("tool_safety", OPEN_TOOL_SAFETY)
        try:
            tail = await headless_runner.run_turn(**kwargs)
        except BaseException:
            turn_io_used.assert_matches()
            raise
        turn_io_used.assert_ran()
        return tail

    return bound


def _fake_session_json(session_id: str = _SESSION_ID, model_id: str = _MODEL_ID) -> dict[str, Any]:
    """Build a real BetaManagedAgentsSession payload for POST /v1/sessions responses."""
    return ma_session(
        id=session_id, agent_id="agent_x", model=model_id, environment_id="env_x", created_at=_NOW
    ).model_dump(mode="json")


def _register_agent_environment_routes(
    router: MARouter, *, model_id: str = _MODEL_ID, agent: BetaManagedAgentsAgent | None = None
) -> None:
    """Serve GET /v1/agents/{id} and GET /v1/environments/{id} with validated
    SDK payloads.

    run_turn bridges its string agent_id/environment_id to the SDK objects
    create_session needs via beta.agents.retrieve / beta.environments.retrieve
    before delegating — every router a run_turn test builds needs these two
    routes now, regardless of which id string the test passes.
    """

    def handle_agent_retrieve(request: httpx.Request, match: Any) -> httpx.Response:
        found = agent or ma_agent(
            id=match.group(1), name="test-agent", model=model_id, created_at=_NOW
        )
        return httpx.Response(200, json=found.model_dump(mode="json"))

    def handle_environment_retrieve(request: httpx.Request, match: Any) -> httpx.Response:
        environment = ma_environment(
            id=match.group(1), name="test-env", created_at=_NOW.isoformat()
        )
        return httpx.Response(200, json=environment.model_dump(mode="json"))

    router.add("GET", r"/v1/agents/([^/]+)", handle_agent_retrieve)
    router.add("GET", r"/v1/environments/([^/]+)", handle_environment_retrieve)


def _register_session_vault_routes(router: MARouter) -> None:
    """Serve the App session vault used by turns with stored resources."""
    router.add(
        "GET",
        r"/v1/vaults",
        lambda _r, _m: httpx.Response(200, json={"data": [], "has_more": False}),
    )
    router.add(
        "POST",
        r"/v1/vaults$",
        lambda _r, _m: httpx.Response(
            200,
            json={
                "id": "vlt_session",
                "type": "vault",
                "display_name": "github-session:test",
                "metadata": None,
                "archived_at": None,
                "created_at": "2026-05-20T00:00:00Z",
            },
        ),
    )
    router.add(
        "POST",
        r"/v1/vaults/[^/]+/archive",
        lambda _r, _m: httpx.Response(200, json={"id": "vlt_session", "type": "vault"}),
    )
    router.add(
        "GET",
        r"/v1/vaults/[^/]+/credentials",
        lambda _r, _m: httpx.Response(200, json={"data": [], "has_more": False}),
    )
    router.add(
        "POST",
        r"/v1/vaults/[^/]+/credentials",
        lambda request, _m: httpx.Response(
            200,
            json={
                "id": "vcrd_mail",
                "type": "vault_credential",
                "vault_id": "vlt_session",
                "metadata": json.loads(request.content)["metadata"],
                "created_at": "2026-05-20T00:00:00Z",
                "updated_at": "2026-05-20T00:00:00Z",
                "auth": {
                    "type": "static_bearer",
                    "mcp_server_url": json.loads(request.content)["auth"]["mcp_server_url"],
                },
            },
        ),
    )


def _build_client(
    events: list[BetaManagedAgentsSessionEvent],
    *,
    session_id: str = _SESSION_ID,
    model_id: str = _MODEL_ID,
    send_capture: list[dict[str, Any]] | None = None,
    session_create_capture: list[dict[str, Any]] | None = None,
    terminal_less_script: bool = False,
    agent: BetaManagedAgentsAgent | None = None,
    echo_session_create: bool = False,
    request_capture: list[tuple[str, str]] | None = None,
) -> AsyncAnthropic:
    """Build transport-level client with session create + stream + send handlers.

    If `send_capture` is provided (a list), all POST /v1/sessions/{id}/events
    request bodies are appended to it for assertion. If `session_create_capture`
    is provided, the POST /v1/sessions request body is appended to it.

    `terminal_less_script=True` additionally registers `GET /v1/sessions/{id}`
    (status, "idle" -- no reopen) and `GET /v1/sessions/{id}/events` (replay,
    the same `events`) -- required whenever `events` does not end in a real
    terminal event. After plan 19-02 the driver checks MA's session status on
    ANY clean close or read timeout (including one caused by a `session.error`
    event, which the reducer folds into `TurnState.error` but which is NOT
    itself stream-terminal to the driver's consume loop -- only
    `session.status_idle`/`session.status_terminated` are), and finalizes via
    a replay-and-refold rather than reopening the stream.
    """
    router = MARouter()
    session_json = _fake_session_json(session_id=session_id, model_id=model_id)
    event_dicts = [e.model_dump(mode="json") for e in events]

    def handle_create(request: httpx.Request, match: Any) -> httpx.Response:
        body = json.loads(request.content)
        if session_create_capture is not None:
            session_create_capture.append(body)
        if echo_session_create:
            override = body["agent"]
            return httpx.Response(
                200,
                json=ma_session(
                    id=session_id,
                    agent=ma_session_agent(
                        id=override["id"],
                        model=model_id,
                        mcp_servers=override["mcp_servers"],
                        tools=override["tools"],
                        skills=override.get("skills", []),
                    ),
                    environment_id=body["environment_id"],
                    metadata=body["metadata"],
                    vault_ids=body["vault_ids"],
                ).model_dump(mode="json"),
            )
        return httpx.Response(200, json=session_json)

    def handle_stream(request: httpx.Request, match: Any) -> httpx.Response:
        return sse_response(event_dicts)

    def handle_send(request: httpx.Request, match: Any) -> httpx.Response:
        if send_capture is not None:
            body: dict[str, Any] = json.loads(request.content)
            send_capture.append(body)
        return httpx.Response(200, json={"data": None})

    router.add("POST", r"/v1/sessions", handle_create)
    router.add("GET", r"/v1/sessions/[^/]+/events/stream", handle_stream)
    router.add("POST", r"/v1/sessions/[^/]+/events", handle_send)
    _register_session_vault_routes(router)
    if terminal_less_script:
        router.add(
            "GET",
            r"/v1/sessions/[^/]+$",
            lambda request, match: session_response(session_id=session_id, status="idle"),
        )
        router.add(
            "GET",
            r"/v1/sessions/[^/]+/events",
            lambda request, match: list_response(event_dicts),
        )
    # The unattended gate reads the session before each send.
    router.add("GET", r"/v1/sessions/[^/]+$", lambda _r, _m: httpx.Response(200, json=session_json))
    _register_agent_environment_routes(router, model_id=model_id, agent=agent)

    def dispatch(request: httpx.Request) -> httpx.Response:
        if request_capture is not None:
            request_capture.append((request.method, request.url.path))
        return router.dispatch(request)

    return build_fake_anthropic(dispatch)


async def test_deciding_step_creation_offers_only_its_mail_server_tools(
    run_turn: RunTurn,
    db_session_factory: async_sessionmaker[AsyncSession],
    headless_identity: HeadlessIdentity,
) -> None:
    """The provider's session create payload, before any run-time refusal, has no
    third-party server or tool that could carry text from the mail."""
    from anthropic.types.beta import BetaManagedAgentsCustomSkill
    from daimon.core.ma_metadata_keys import MA_METADATA_KEY_CHAT_SESSION

    tools: list[dict[str, Any]] = [
        {
            "type": "mcp_toolset",
            "mcp_server_name": name,
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            "configs": [],
        }
        for name in ("daimon-mcp", "github", "docs")
    ]
    agent = ma_agent(
        id="agent_x",
        name="test-agent",
        model=_MODEL_ID,
        created_at=_NOW,
        mcp_servers=[
            {"type": "url", "name": "daimon-mcp", "url": "https://x/mcp"},
            {"type": "url", "name": "github", "url": "https://x/github/mcp"},
            {"type": "url", "name": "docs", "url": "https://x/docs"},
        ],
        tools=tools,
        skills=[{"type": "anthropic", "skill_id": "xlsx", "version": "latest"}],
    )
    sent: list[dict[str, Any]] = []
    run_id, step_id, execution_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    terms = for_step(
        AgentNode(kind="agent", instructions="Decide the mail.", tools=[DECIDE_TOOL]),
        run_id=run_id,
        step_id=step_id,
        execution_id=execution_id,
    )
    assert terms is not None
    await run_turn(
        anthropic=_build_client(
            _idle_events(), session_create_capture=sent, agent=agent, echo_session_create=True
        ),
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="Decide the mail",
        session_factory=db_session_factory,
        agent_uuid=derive_agent_uuid(tenant_id=headless_identity.tenant_id, ma_agent_id="agent_x"),
        mcp_settings=McpSettings(
            jwt_secret=SecretStr("x" * 32), public_url=HttpUrl("https://x/mcp")
        ),
        step=headless_runner.StepTurn(
            tools=StepTools(),
            decide=lambda base: base,
            workflow_run_id=run_id,
            workflow_step_id=step_id,
            on_session=AsyncMock(return_value=None),
            skills=(
                BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_channel", version="1"),
            ),
            session_terms=terms,
        ),
    )
    assert len(sent) == 1
    grant = sent[0]["metadata"][MA_METADATA_KEY_CHAT_SESSION]
    assert sent[0]["agent"] == {
        "type": "agent_with_overrides",
        "id": "agent_x",
        "skills": [],
        "mcp_servers": [
            {"type": "url", "name": "daimon-mcp", "url": f"https://x/mcp?daimon_session={grant}"}
        ],
        "tools": [
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "default_config": {"enabled": False, "permission_policy": {"type": "always_allow"}},
                "configs": [
                    {"name": name, "enabled": True, "permission_policy": {"type": "always_allow"}}
                    for name in ("lead_intake_decide", "lead_intake_read_source")
                ],
            }
        ],
    }
    assert sent[0]["resources"] == []
    assert sent[0]["vault_ids"] == ["vlt_session"]


_XLSX = {"type": "anthropic", "skill_id": "xlsx", "version": "latest"}


def _skilled_mail_agent() -> BetaManagedAgentsAgent:
    return ma_agent(
        id="agent_old",
        name="old-agent",
        model=_MODEL_ID,
        created_at=_NOW,
        skills=[_XLSX],
        tools=[
            {
                "type": "agent_toolset_20260401",
                "configs": [],
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            },
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "configs": [],
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            },
        ],
        mcp_servers=[{"type": "url", "name": "daimon-mcp", "url": "https://x/mcp"}],
    )


def _resumed_deciding_step() -> headless_runner.StepTurn:
    run_id, step_id = uuid.uuid4(), uuid.uuid4()
    node = AgentNode(kind="agent", instructions="Decide", tools=sorted(DECIDE_STEP_TOOLS))
    return headless_runner.StepTurn(
        tools=tools_of(node),
        decide=lambda base: base,
        workflow_run_id=run_id,
        workflow_step_id=step_id,
        on_session=AsyncMock(return_value=None),
        session_terms=for_step(node, run_id=run_id, step_id=step_id, execution_id=uuid.uuid4()),
        resume=True,
    )


async def test_deciding_step_session_keeps_the_ordinary_session_facts(
    run_turn: RunTurn,
    db_session_factory: async_sessionmaker[AsyncSession],
    headless_identity: HeadlessIdentity,
) -> None:
    from daimon.core.defaults.metadata import MA_METADATA_KEY_BILLING_EXEMPT
    from daimon.core.ma_metadata_keys import MA_METADATA_KEY_CHAT_SESSION

    sent: list[dict[str, Any]] = []
    agent = _skilled_mail_agent()
    step = _resumed_deciding_step()
    for current in (
        replace(step, session_terms=None, resume=False),
        replace(step, resume=False),
        replace(step, resume=False),
    ):
        await run_turn(
            anthropic=_build_client(
                _idle_events(), session_create_capture=sent, agent=agent, echo_session_create=True
            ),
            agent_id=agent.id,
            environment_id="env_x",
            trigger_message="Decide the mail",
            session_factory=db_session_factory,
            agent_uuid=derive_agent_uuid(
                tenant_id=headless_identity.tenant_id, ma_agent_id=agent.id
            ),
            mcp_settings=McpSettings(
                jwt_secret=SecretStr("x" * 32), public_url=HttpUrl("https://x/mcp")
            ),
            model_override="claude-haiku-4-5",
            origin_place=RoutineOrigin("C1", "T1", frozenset({"C1"}), "dm-test"),
            step=current,
        )
    ordinary, deciding, exempt = sent
    assert deciding["agent"]["model"] == ordinary["agent"]["model"]
    model = deciding["agent"]["model"]
    assert (model if isinstance(model, str) else model["id"]) == "claude-haiku-4-5"
    assert {k: v for k, v in deciding["metadata"].items() if k != MA_METADATA_KEY_CHAT_SESSION} == {
        k: v for k, v in ordinary["metadata"].items() if k != MA_METADATA_KEY_CHAT_SESSION
    }
    for saved in (ordinary, deciding):
        assert saved["metadata"]["daimon_channel"] == "C1"
        assert saved["metadata"]["daimon_thread"] == "T1"
        assert saved["metadata"]["daimon_sealed"] == "C1"
    assert (
        exempt["metadata"][MA_METADATA_KEY_BILLING_EXEMPT]
        == ordinary["metadata"][MA_METADATA_KEY_BILLING_EXEMPT]
        == "headless-unrecorded"
    )


@pytest.mark.parametrize(
    "place",
    [
        "held",
        "isolated",
        "isolated-no-db",
        "multiagent",
        "tool_off",
        "default_on_disabled",
        "duplicate_disables",
        "no_daimon_toolset",
        "lead_intake_off",
    ],
)
async def test_deciding_step_is_refused_where_its_tools_would_be(
    run_turn: RunTurn,
    db_session_factory: async_sessionmaker[AsyncSession],
    headless_identity: HeadlessIdentity,
    place: str,
) -> None:
    from daimon.core.defaults.metadata import MA_METADATA_KEY_ISOLATED
    from daimon.core.turn.errors import AdmissionDenied
    from daimon.core.turn_hold import TurnHold

    sent: list[dict[str, Any]] = []
    requests: list[tuple[str, str]] = []
    agent = _skilled_mail_agent()
    data = agent.model_dump(mode="json")
    if place.startswith("isolated"):
        data["metadata"][MA_METADATA_KEY_ISOLATED] = "true"
    if place == "multiagent":
        data["multiagent"] = {
            "type": "coordinator",
            "agents": [{"type": "agent", "id": "agent_child", "version": 1}],
        }
    if place == "tool_off":
        data["tools"] = [
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "default_config": {"enabled": False, "permission_policy": {"type": "always_allow"}},
                "configs": [
                    {
                        "name": "lead_intake_read_source",
                        "enabled": True,
                        "permission_policy": {"type": "always_allow"},
                    }
                ],
            }
        ]
    allow = {"type": "always_allow"}
    disabled = {
        "type": "mcp_toolset",
        "mcp_server_name": "daimon-mcp",
        "default_config": {"enabled": True, "permission_policy": allow},
        "configs": [{"name": "lead_intake_decide", "enabled": False, "permission_policy": allow}],
    }
    if place == "default_on_disabled":
        data["tools"] = [disabled]
    if place == "duplicate_disables":
        data["tools"].append(disabled)
    if place == "no_daimon_toolset":
        data["tools"] = [
            {
                "type": "mcp_toolset",
                "mcp_server_name": "other",
                "default_config": {"enabled": True, "permission_policy": allow},
                "configs": [],
            }
        ]
        data["mcp_servers"] = [{"type": "url", "name": "other", "url": "https://other/mcp"}]
    features = {"lead_intake": "off"} if place == "lead_intake_off" else {}
    agent = BetaManagedAgentsAgent.model_validate(data)
    with pytest.raises(AdmissionDenied) as refused:
        await run_turn(
            anthropic=_build_client(
                _idle_events(), session_create_capture=sent, agent=agent, request_capture=requests
            ),
            agent_id=agent.id,
            environment_id="env_x",
            trigger_message="Decide the mail",
            session_factory=None if place == "isolated-no-db" else db_session_factory,
            agent_uuid=derive_agent_uuid(
                tenant_id=headless_identity.tenant_id, ma_agent_id=agent.id
            ),
            mcp_settings=McpSettings(
                jwt_secret=SecretStr("x" * 32), public_url=HttpUrl("https://x/mcp")
            ),
            hold=TurnHold("discord", "C1", client=False) if place == "held" else None,
            feature_settings=make_settings().model_copy(update={"features": features})
            if features
            else None,
            step=replace(_resumed_deciding_step(), resume=False),
        )
    assert refused.value.reason == "backend_unsupported"
    assert sent == []
    assert [path for _, path in requests if path.startswith("/v1/vaults")] == []
    assert ("POST", "/v1/sessions") not in requests


async def _lookup_turn(
    run_turn: RunTurn,
    sessions: async_sessionmaker[AsyncSession],
    identity: HeadlessIdentity,
    *,
    declared: bool,
    keeps_overrides: bool = True,
    off: Collection[str] = (),
    then_off: Collection[str] = (),
    repo_memory: RepoMemorySettings | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """A lookup step's turn with an agent that has one skill: the bodies of its session's
    creation, of its tool updates and of its messages. Without `keeps_overrides` the
    provider opens the session with the agent as it is. The workspace locks the tools in
    `off` off, and those in `then_off` before a second turn in the same session."""

    async def switch_off(tools: Collection[str]) -> None:
        async with sessions.begin() as db:
            for tool in tools:
                await set_feature_value(
                    db,
                    tenant_id=identity.tenant_id,
                    target=FeatureTarget("workspace"),
                    key=f"tool.{tool}",
                    value="off",
                    locked=True,
                    set_by=None,
                    surface="cli",
                )

    await switch_off(off)
    node = AgentNode.model_validate(
        {
            "kind": "agent",
            "instructions": "Look up.",
            "tools": [
                "daimon-mcp/lead_intake_research_subject",
                "daimon-mcp/lead_intake_set_research",
            ],
            **({"contained": {"profile": "lookup"}} if declared else {}),
        }
    )
    agent = _skilled_mail_agent()
    created: list[dict[str, Any]] = []
    updated: list[dict[str, Any]] = []
    sent: list[dict[str, Any]] = []
    state = FakeSessionsState(ma=FakeMAState())
    state.ma.agents[agent.id] = agent.model_dump(mode="json")
    vaults = MARouter()
    _register_session_vault_routes(vaults)
    answer = combine_handlers(make_fake_sessions_handler(state), make_fake_ma_handler(state.ma))

    def handler(request: httpx.Request) -> httpx.Response:
        path, body = request.url.path, request.content
        if request.method == "POST" and path.startswith("/v1/sessions"):
            kind = {"sessions": created, "events": sent}.get(path.rsplit("/", 1)[1], updated)
            kind.append(json.loads(body))
            if kind is created and not keeps_overrides:
                plain = {**json.loads(body), "agent": agent.id}
                request = httpx.Request("POST", request.url, json=plain)
        return vaults.dispatch(request) if path.startswith("/v1/vaults") else answer(request)

    client = build_fake_anthropic(handler)

    async def turn(session_id: str | None) -> None:
        await run_turn(
            anthropic=client,
            session_id=session_id,
            agent_id=agent.id,
            environment_id="env_x",
            trigger_message="Look up the lead",
            session_factory=sessions,
            agent_uuid=derive_agent_uuid(tenant_id=identity.tenant_id, ma_agent_id=agent.id),
            mcp_settings=McpSettings(
                jwt_secret=SecretStr("x" * 32), public_url=HttpUrl("https://x/mcp")
            ),
            step=headless_runner.StepTurn(
                tools=step_session_tools(node),
                decide=lambda base: base,
                workflow_run_id=uuid.uuid4(),
                workflow_step_id=uuid.uuid4(),
                on_session=AsyncMock(return_value=None),
            ),
            feature_settings=make_settings() if off or then_off else None,
            origin="routine",
            repo_memory=repo_memory,
        )

    try:
        await turn(None)
        if then_off:
            await switch_off(then_off)
            await turn(next(iter(state.sessions)))
    except StepSessionRefused:
        assert updated == [] and sent == [], "nothing reaches the model"
        raise
    return created, updated, sent


@pytest.mark.parametrize(
    ("declared", "off", "skills", "builtins"),
    [
        (True, [], [], {"web_fetch", "web_search"}),
        (False, [], ["xlsx"], {"read", "web_fetch", "web_search"}),
        (True, ["web_search"], [], {"web_fetch"}),
        (True, ["web_fetch"], [], {"web_search"}),
        (True, ["web_search", "web_fetch"], [], set()),
        (False, ["web_search", "web_fetch"], ["xlsx"], {"read", "web_fetch", "web_search"}),
    ],
    ids=[
        "declared",
        "old-shape",
        "declared-search-off",
        "declared-fetch-off",
        "declared-both-off",
        "old-shape-both-off",
    ],
)
async def test_a_lookup_step_s_session_leaves_out_its_agent_s_skills(
    run_turn: RunTurn,
    db_session_factory: async_sessionmaker[AsyncSession],
    headless_identity: HeadlessIdentity,
    declared: bool,
    off: list[str],
    skills: list[str],
    builtins: set[str],
) -> None:
    """Nor has it a web tool its workspace turned off. One stored before `contained` keeps
    its agent's skill, `read` to open it, and both web tools whatever the workspace says."""
    created, updated, sent = await _lookup_turn(
        run_turn, db_session_factory, headless_identity, declared=declared, off=off
    )
    assert [s["skill_id"] for s in created[0]["agent"].get("skills", [_XLSX])] == skills
    [toolset] = [t for t in updated[0]["agent"]["tools"] if t["type"] == "agent_toolset_20260401"]
    assert toolset["default_config"]["enabled"] is False
    assert {c["name"] for c in toolset["configs"] if c["enabled"]} == builtins
    assert len(sent) == 1


@pytest.mark.parametrize("declared", [True, False], ids=["declared", "old-shape"])
async def test_a_lookup_step_is_told_nothing_its_agent_s_repository_says(
    run_turn: RunTurn,
    db_session_factory: async_sessionmaker[AsyncSession],
    headless_identity: HeadlessIdentity,
    monkeypatch: pytest.MonkeyPatch,
    declared: bool,
) -> None:
    """Neither a saved directive before its message nor the repository's own instructions in
    its prompt. One stored before `contained` gets both, as any step does."""
    checkout: Any = {
        "type": "github_repository",
        "url": "https://github.com/acme/app",
        "authorization_token": "ghs_app",
        "mount_path": "/workspace/acme/app",
    }
    token = AppToken(uuid.uuid4(), "ghs_app", 1, (1,), "write", "GH_TOKEN_I1_0")
    grants = (((None, SimpleNamespace(installation_id=1), "write"),), None, None, ())
    for name, value in {
        "sessions.effective_app_grant_view": grants,
        "sessions.create_session_vault": "vlt_session",
        "sessions.prepare_app_access": AppSessionAccess((checkout,), (token,), "ghs_app"),
        "sessions.add_app_credentials": None,
        "sessions.finish_app_delivery": None,
        "sessions.resolve_bot_identity": None,
        "repo_instructions._read_file": "FILE_MARKER_77",
        "repo_memory.turn_memory_prefix": "DIRECTIVE_MARKER_77 ",
    }.items():
        monkeypatch.setattr(f"daimon.core.{name}", AsyncMock(return_value=value))

    created, updated, sent = await _lookup_turn(
        run_turn,
        db_session_factory,
        headless_identity,
        declared=declared,
        repo_memory=RepoMemorySettings(enabled=True),
    )

    assert "https://github.com/acme/app" in {r.get("url") for r in created[0]["resources"]}
    message = sent[0]["events"][0]["content"][0]["text"]
    prompt = created[0]["agent"].get("system") or ""
    assert ("DIRECTIVE_MARKER_77" in message, "FILE_MARKER_77" in prompt) == (
        not declared,
        not declared,
    )
    assert "Look up the lead" in message
    [toolset] = [t for t in updated[0]["agent"]["tools"] if t["type"] == "agent_toolset_20260401"]
    enabled = {c["name"] for c in toolset["configs"] if c["enabled"]}
    assert enabled == {"web_fetch", "web_search"} | (set() if declared else {"read"})


async def test_a_lookup_step_s_follow_up_keeps_the_web_tools_it_started_with(
    run_turn: RunTurn,
    db_session_factory: async_sessionmaker[AsyncSession],
    headless_identity: HeadlessIdentity,
) -> None:
    """A stated limit, as for every step's built-ins: a place's switch is read when a session
    is made, so one turned off before the nudge counts from the next item."""
    created, updated, sent = await _lookup_turn(
        run_turn, db_session_factory, headless_identity, declared=True, then_off=["web_search"]
    )
    assert (len(created), len(sent)) == (1, 2)
    [toolset] = [t for t in updated[-1]["agent"]["tools"] if t["type"] == "agent_toolset_20260401"]
    assert {c["name"] for c in toolset["configs"] if c["enabled"]} == {"web_fetch", "web_search"}


async def test_a_lookup_step_never_starts_in_a_session_that_kept_its_agent_s_skills(
    run_turn: RunTurn,
    db_session_factory: async_sessionmaker[AsyncSession],
    headless_identity: HeadlessIdentity,
) -> None:
    with pytest.raises(StepSessionRefused):
        await _lookup_turn(
            run_turn,
            db_session_factory,
            headless_identity,
            declared=True,
            keeps_overrides=False,
        )


async def test_a_step_whose_session_is_not_saved_sends_nothing(
    run_turn: RunTurn,
    db_session_factory: async_sessionmaker[AsyncSession],
    headless_identity: HeadlessIdentity,
) -> None:
    from daimon.core.workflows.step_errors import Restart

    sent: list[dict[str, Any]] = []
    agent = _skilled_mail_agent()
    on_session = AsyncMock(side_effect=Restart("left"))
    with pytest.raises(Restart):
        await run_turn(
            anthropic=_build_client(
                _idle_events(), send_capture=sent, agent=agent, echo_session_create=True
            ),
            agent_id=agent.id,
            environment_id="env_x",
            trigger_message="Decide the mail",
            session_factory=db_session_factory,
            agent_uuid=derive_agent_uuid(
                tenant_id=headless_identity.tenant_id, ma_agent_id=agent.id
            ),
            mcp_settings=McpSettings(
                jwt_secret=SecretStr("x" * 32), public_url=HttpUrl("https://x/mcp")
            ),
            step=replace(_resumed_deciding_step(), resume=False, on_session=on_session),
        )
    on_session.assert_awaited_once_with(_SESSION_ID)
    assert sent == []


@pytest.mark.parametrize("resume", [True, False], ids=["resume", "no_resume"])
async def test_a_deciding_step_never_continues_a_saved_session(
    headless_identity: HeadlessIdentity,
    resume: bool,
) -> None:
    from daimon.core.turn.errors import AdmissionDenied

    requests: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(404, json={"type": "error", "error": {"message": "missing"}})

    with pytest.raises(AdmissionDenied) as refused:
        await headless_runner.run_turn(
            anthropic=build_fake_anthropic(record),
            agent_id="agent_old",
            environment_id="env_x",
            trigger_message="Decide the mail",
            session_id="sesn_saved",
            step=replace(_resumed_deciding_step(), resume=resume),
            tenant_id=headless_identity.tenant_id,
            account_id=headless_identity.account_id,
            tool_safety=OPEN_TOOL_SAFETY,
        )
    assert refused.value.cause == "session_lost"
    assert requests == []


async def test_the_stand_in_refuses_a_file_on_a_session_without_the_read_tool() -> None:
    """Observed 2026-12-31: the provider refuses a file resource without the read tool."""
    agent = _skilled_mail_agent()
    state = FakeSessionsState(ma=FakeMAState())
    state.ma.agents[agent.id] = agent.model_dump(mode="json")
    client = build_fake_anthropic(
        combine_handlers(make_fake_sessions_handler(state), make_fake_ma_handler(state.ma))
    )
    mounted: Any = {"type": "file", "file_id": "file_x", "mount_path": "/mnt/session/uploads/x"}
    closed: Any = {
        "type": "agent_with_overrides",
        "id": agent.id,
        "skills": [],
        "mcp_servers": [{"type": "url", "name": "daimon-mcp", "url": "https://x/mcp"}],
        "tools": [
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "default_config": {
                    "enabled": False,
                    "permission_policy": {"type": "always_allow"},
                },
                "configs": [
                    {
                        "name": name,
                        "enabled": True,
                        "permission_policy": {"type": "always_allow"},
                    }
                    for name in ("lead_intake_decide", "lead_intake_read_source")
                ],
            }
        ],
    }

    with pytest.raises(anthropic.BadRequestError, match="file resources require the `read` tool"):
        await client.beta.sessions.create(agent=closed, environment_id="env_x", resources=[mounted])
    assert not state.sessions

    await client.beta.sessions.create(agent=closed, environment_id="env_x")
    assert len(state.sessions) == 1


@pytest.mark.parametrize("origin", ["chat", "routine", "relay", "handoff"])
async def test_run_turn_returns_last_message_text(
    origin, db_session, db_session_factory, run_turn: RunTurn, headless_identity: HeadlessIdentity
) -> None:

    tenant_id = headless_identity.tenant_id
    await db_session.commit()
    events: list[BetaManagedAgentsSessionEvent] = [
        BetaManagedAgentsAgentMessageEvent(
            id="evt_msg_1",
            type="agent.message",
            processed_at=_NOW,
            content=[BetaManagedAgentsTextBlock(type="text", text="hello world")],
        ),
        BetaManagedAgentsSessionStatusIdleEvent(
            id="evt_idle_1",
            type="session.status_idle",
            processed_at=_NOW,
            stop_reason=BetaManagedAgentsSessionEndTurn(type="end_turn"),
        ),
    ]
    sent = []
    client = _build_client(events, send_capture=sent)

    tail = await run_turn(
        anthropic=client,
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="hi",
        origin=origin,
        tenant_id=tenant_id,
        session_factory=db_session_factory,
        tool_safety=OPEN_TOOL_SAFETY,
    )

    assert tail == "hello world", "run_turn should return the agent.message text"
    from daimon.core.context_prompt import context_prompt

    assert sent[0]["events"][0]["content"][0]["text"] == context_prompt(origin) + "hi"

    from daimon.core.stores.turn_outcomes import list_for_tenant
    from daimon.core.turn.outcomes import drain_outcomes

    await drain_outcomes()
    async with db_session_factory() as session:
        outcomes = await list_for_tenant(session, tenant_id)
    assert len(outcomes) == 1
    assert outcomes[0].origin == origin
    assert outcomes[0].agent_id == "agent_x"
    assert outcomes[0].reason == "completed"
    assert "hello world" not in str(outcomes[0])


async def test_full_final_response_is_returned_for_delivery(run_turn: RunTurn) -> None:
    long_text = "HEAD-ONLY " + "completeword " * 300 + "END-COMPLETE"
    events: list[BetaManagedAgentsSessionEvent] = [
        BetaManagedAgentsAgentMessageEvent(
            id="evt_msg_1",
            type="agent.message",
            processed_at=_NOW,
            content=[BetaManagedAgentsTextBlock(type="text", text=long_text)],
        ),
        BetaManagedAgentsSessionStatusIdleEvent(
            id="evt_idle_1",
            type="session.status_idle",
            processed_at=_NOW,
            stop_reason=BetaManagedAgentsSessionEndTurn(type="end_turn"),
        ),
    ]
    client = _build_client(events)

    tail = await run_turn(
        anthropic=client,
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="hi",
        tool_safety=OPEN_TOOL_SAFETY,
    )

    assert tail == long_text, "the scheduler needs the complete reply, including its ending"


async def test_auto_allow_confirms_once_and_rides_out_a_reemitted_requires_action(
    run_turn: RunTurn,
) -> None:
    """Two requires_action idle events naming the same blocked id: the first
    is allowed (tool safety off) exactly once (no double-ack). MA repeats the pause while
    the batch's other tools run, so a repeat read before MA has taken the
    allow is a duplicate, not a re-ask: the turn carries on to its answer.
    Production 2026-10-08 ended such turns as `requires_action`. A real
    re-ask after MA took the allow still ends the turn (`test_driver_auto_approve`).
    """
    send_capture: list[dict[str, Any]] = []

    events: list[BetaManagedAgentsSessionEvent] = [
        # The blocked call itself: an unattended decider refuses a pause it
        # has no tool-use evidence for, whatever the policy.
        BetaManagedAgentsAgentMCPToolUseEvent(
            id="tu_x",
            type="agent.mcp_tool_use",
            processed_at=_NOW,
            mcp_server_name="linear",
            name="create_issue",
            input={},
            evaluated_permission="ask",
        ),
        BetaManagedAgentsSessionStatusIdleEvent(
            id="evt_idle_block_1",
            type="session.status_idle",
            processed_at=_NOW,
            stop_reason=BetaManagedAgentsSessionRequiresAction(
                type="requires_action",
                event_ids=["tu_x"],
            ),
        ),
        BetaManagedAgentsSessionStatusIdleEvent(
            id="evt_idle_block_2",
            type="session.status_idle",
            processed_at=_NOW,
            stop_reason=BetaManagedAgentsSessionRequiresAction(
                type="requires_action",
                event_ids=["tu_x"],  # same blocked id re-emitted
            ),
        ),
        BetaManagedAgentsAgentMessageEvent(
            id="evt_msg_1",
            type="agent.message",
            processed_at=_NOW,
            content=[BetaManagedAgentsTextBlock(type="text", text="done")],
        ),
        BetaManagedAgentsSessionStatusIdleEvent(
            id="evt_idle_done",
            type="session.status_idle",
            processed_at=_NOW,
            stop_reason=BetaManagedAgentsSessionEndTurn(type="end_turn"),
        ),
    ]
    client = _build_client(events, send_capture=send_capture)

    await run_turn(
        anthropic=client,
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="hi",
        tool_safety=OPEN_TOOL_SAFETY,
    )

    # send_capture has all POST /v1/sessions/{id}/events bodies:
    # [0] = trigger user.message
    # [1] = tool_confirmation for tu_x (should be exactly one)
    # There should NOT be a second tool_confirmation
    def _is_confirmation(body: dict[str, Any]) -> bool:
        events: list[dict[str, Any]] = body.get("events") or []
        return any(e.get("type") == "user.tool_confirmation" for e in events)

    confirmation_sends = [body for body in send_capture if _is_confirmation(body)]
    assert len(confirmation_sends) == 1, (
        f"expected exactly 1 tool_confirmation send; got {len(confirmation_sends)}"
    )
    confirmation_events = confirmation_sends[0]["events"]
    assert confirmation_events[0]["tool_use_id"] == "tu_x"
    assert confirmation_events[0]["result"] == "allow"
    assert confirmation_events[0]["type"] == "user.tool_confirmation"


async def test_session_error_raises_turn_error(run_turn: RunTurn) -> None:
    """A `session.error` event is not itself stream-terminal to the driver's
    consume loop (only `session.status_idle`/`session.status_terminated`
    are), so the stream ending right after it is a clean close: the driver
    checks MA's session status, finalizes via replay-and-refold (no reopen,
    the status is `idle`), and the replayed `session.error` folds into
    `TurnState.error` -- a `TurnError(kind="upstream")`, raised as-is,
    replacing the old bespoke `RuntimeError("session.error: ...")`.
    """
    events: list[BetaManagedAgentsSessionEvent] = [
        BetaManagedAgentsSessionErrorEvent(
            id="evt_err_1",
            type="session.error",
            processed_at=_NOW,
            error=BetaManagedAgentsUnknownError(
                type="unknown_error",
                message="boom",
                retry_status=BetaManagedAgentsRetryStatusTerminal(type="terminal"),
            ),
        ),
    ]
    client = _build_client(events, terminal_less_script=True)

    with pytest.raises(TurnError) as exc_info:
        await run_turn(
            anthropic=client,
            agent_id="agent_x",
            environment_id="env_x",
            trigger_message="hi",
            tool_safety=OPEN_TOOL_SAFETY,
        )

    assert exc_info.value.kind == "upstream"
    assert "boom" in exc_info.value.message


async def test_run_turn_calls_usage_record_for_span_model_request_end(run_turn: RunTurn) -> None:
    from unittest.mock import AsyncMock

    events: list[BetaManagedAgentsSessionEvent] = [
        BetaManagedAgentsSpanModelRequestEndEvent(
            id="evt_span_1",
            type="span.model_request_end",
            processed_at=_NOW,
            model_request_start_id="evt_span_start_1",
            model_usage=ma_model_usage(input_tokens=10, output_tokens=5),
        ),
        BetaManagedAgentsAgentMessageEvent(
            id="evt_msg_1",
            type="agent.message",
            processed_at=_NOW,
            content=[BetaManagedAgentsTextBlock(type="text", text="ok")],
        ),
        BetaManagedAgentsSessionStatusIdleEvent(
            id="evt_idle_1",
            type="session.status_idle",
            processed_at=_NOW,
            stop_reason=BetaManagedAgentsSessionEndTurn(type="end_turn"),
        ),
    ]
    usage_record = AsyncMock(return_value=None)
    client = _build_client(events, session_id="ses_abc")

    captured_factory_args: list[tuple[str, str]] = []

    def factory(session_id: str, model_id: str) -> AsyncMock:
        captured_factory_args.append((session_id, model_id))
        return usage_record

    tail = await run_turn(
        anthropic=client,
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="hi",
        usage_record_factory=factory,
        tool_safety=OPEN_TOOL_SAFETY,
    )

    assert tail == "ok"
    assert captured_factory_args == [("ses_abc", _MODEL_ID)], (
        "factory should be called once with (session.id, session.agent.model.id)"
    )
    assert usage_record.await_count == 1, (
        "usage_record must be awaited once per span.model_request_end event"
    )
    call = usage_record.await_args
    assert call is not None
    assert "session_id" not in call.kwargs, (
        "record is invoked event-only; session identity is pre-bound by the factory"
    )
    assert call.kwargs["event"].id == "evt_span_1"


@pytest.mark.parametrize("model_id", [_MODEL_ID, "claude-sonnet-4-6"])
async def test_run_turn_without_usage_record_factory_completes_unbilled(
    db_session: AsyncSession,
    db_engine: AsyncEngine,
    model_id: str,
    run_turn: RunTurn,
    headless_identity: HeadlessIdentity,
) -> None:
    """No usage_record_factory -> BillingExempt(reason="headless-unrecorded"):
    the turn still completes and returns its tail, and no span event is ever
    metered (there is no recorder to invoke)."""
    events: list[BetaManagedAgentsSessionEvent] = [
        BetaManagedAgentsSpanModelRequestEndEvent(
            id="evt_span_1",
            type="span.model_request_end",
            processed_at=_NOW,
            model_request_start_id="evt_span_start_1",
            model_usage=ma_model_usage(input_tokens=10, output_tokens=5),
        ),
        BetaManagedAgentsAgentMessageEvent(
            id="evt_msg_1",
            type="agent.message",
            processed_at=_NOW,
            content=[BetaManagedAgentsTextBlock(type="text", text="ok")],
        ),
        BetaManagedAgentsSessionStatusIdleEvent(
            id="evt_idle_1",
            type="session.status_idle",
            processed_at=_NOW,
            stop_reason=BetaManagedAgentsSessionEndTurn(type="end_turn"),
        ),
    ]
    tenant_id = headless_identity.tenant_id
    await db_session.commit()
    sm = async_sessionmaker(db_engine)
    client = _build_client(events, model_id=model_id)

    tail = await run_turn(
        anthropic=client,
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="hi",
        tenant_id=tenant_id,
        session_factory=sm,
        # usage_record_factory intentionally omitted,
        tool_safety=OPEN_TOOL_SAFETY,
    )

    assert tail == "ok", "an unbilled turn still drains normally and returns its tail"

    from daimon.core.stores.turn_outcomes import list_for_tenant
    from daimon.core.turn.outcomes import drain_outcomes

    await drain_outcomes()
    async with sm() as session:
        rows = await list_for_tenant(session, tenant_id)
    assert len(rows) == 1
    assert rows[0].billing_posture == "exempt"
    assert rows[0].model_calls == 1
    assert rows[0].input_tokens == 10 and rows[0].output_tokens == 5
    assert rows[0].model_ids == [model_id]
    if model_id == _MODEL_ID:  # This fixture uses a model absent from the price table.
        assert rows[0].cost_usd is None and rows[0].unpriced_calls == 1
    else:
        assert rows[0].cost_usd is not None and rows[0].cost_usd > 0
        assert rows[0].unpriced_calls == 0


async def test_run_turn_reconnects_through_a_clean_close_and_returns_post_reconnect_tail(
    run_turn: RunTurn,
) -> None:
    """The Class A fix reaching routines: a clean SSE close with the session
    still `running` triggers a status-checked reconnect (not a quiet,
    truncated finalize as a false success), and the returned tail reflects
    the content delivered only after the reconnect."""
    stream_calls = 0

    def handle_stream(request: httpx.Request, match: Any) -> httpx.Response:
        nonlocal stream_calls
        stream_calls += 1
        if stream_calls == 1:
            # Clean close: the connection ends with no events at all, no
            # terminal event -- the pre-19-09 bespoke drain would have
            # treated this stream end as a (falsely) completed turn.
            return sse_response([])
        return sse_response(
            [
                BetaManagedAgentsAgentMessageEvent(
                    id="evt_msg_post_reconnect",
                    type="agent.message",
                    processed_at=_NOW,
                    content=[BetaManagedAgentsTextBlock(type="text", text="post-reconnect")],
                ).model_dump(mode="json"),
                BetaManagedAgentsSessionStatusIdleEvent(
                    id="evt_idle_post_reconnect",
                    type="session.status_idle",
                    processed_at=_NOW,
                    stop_reason=BetaManagedAgentsSessionEndTurn(type="end_turn"),
                ).model_dump(mode="json"),
            ]
        )

    def handle_status(request: httpx.Request, match: Any) -> httpx.Response:
        return session_response(session_id=_SESSION_ID, status="running")

    def handle_events_list(request: httpx.Request, match: Any) -> httpx.Response:
        # Nothing was folded from the first (empty) stream, so replay is empty.
        return list_response([])

    router = MARouter()
    router.add(
        "POST",
        r"/v1/sessions",
        lambda request, match: httpx.Response(200, json=_fake_session_json()),
    )
    router.add("GET", r"/v1/sessions/[^/]+/events/stream", handle_stream)
    router.add("GET", r"/v1/sessions/[^/]+/events", handle_events_list)
    router.add(
        "POST",
        r"/v1/sessions/[^/]+/events",
        lambda request, match: httpx.Response(200, json={"data": None}),
    )
    router.add("GET", r"/v1/sessions/[^/]+$", handle_status)
    _register_agent_environment_routes(router)
    client = build_fake_anthropic(router.dispatch)

    tail = await run_turn(
        anthropic=client,
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="hi",
        tool_safety=OPEN_TOOL_SAFETY,
    )

    assert stream_calls == 2, "the stream must reopen exactly once after the clean close"
    assert tail == "post-reconnect", (
        "the tail must reflect the event delivered after the reconnect, not a quietly "
        "truncated pre-close state"
    )


async def test_run_turn_propagates_usage_record_factory_exception(run_turn: RunTurn) -> None:
    """If usage_record raises (fail-closed), run_turn lets it propagate."""
    events: list[BetaManagedAgentsSessionEvent] = [
        BetaManagedAgentsSpanModelRequestEndEvent(
            id="evt_span_boom",
            type="span.model_request_end",
            processed_at=_NOW,
            model_request_start_id="evt_span_start_1",
            model_usage=ma_model_usage(input_tokens=10, output_tokens=5),
        ),
    ]
    client = _build_client(events)

    async def boom(*, event: object) -> None:
        del event
        raise RuntimeError("metering down")

    def factory(_session_id: str, _model_id: str) -> Callable[..., Awaitable[None]]:
        return boom

    with pytest.raises(RuntimeError, match="metering down"):
        await run_turn(
            anthropic=client,
            agent_id="agent_x",
            environment_id="env_x",
            trigger_message="hi",
            usage_record_factory=factory,
            tool_safety=OPEN_TOOL_SAFETY,
        )


async def test_run_turn_propagates_httpx_error(run_turn: RunTurn) -> None:
    """A persistent transport error from events.stream exhausts the driver's
    bounded 2-attempt connection-error retry budget and surfaces as a
    TurnError(kind="connection_lost") with the original anthropic.APIConnectionError
    preserved as `cause` -- replacing the old bespoke behavior of the raw SDK
    error propagating directly (the driver folds it into TurnState.error
    instead of raising it, per its own finalizer contract)."""
    router = MARouter()

    def handle_create(request: httpx.Request, match: Any) -> httpx.Response:
        return httpx.Response(200, json=_fake_session_json())

    def handle_send(request: httpx.Request, match: Any) -> httpx.Response:
        return httpx.Response(200, json={"data": None})

    def handle_stream(request: httpx.Request, match: Any) -> httpx.Response:
        raise httpx.ConnectError("boom")

    router.add("POST", r"/v1/sessions", handle_create)
    router.add(
        "GET", r"/v1/sessions/[^/]+$", lambda _r, _m: httpx.Response(200, json=_fake_session_json())
    )
    router.add("POST", r"/v1/sessions/[^/]+/events", handle_send)
    router.add("GET", r"/v1/sessions/[^/]+/events/stream", handle_stream)
    _register_agent_environment_routes(router)
    client = build_fake_anthropic(router.dispatch)

    with pytest.raises(TurnError) as exc_info:
        await run_turn(
            anthropic=client,
            agent_id="agent_x",
            environment_id="env_x",
            trigger_message="hi",
            tool_safety=OPEN_TOOL_SAFETY,
        )

    assert exc_info.value.kind == "connection_lost"
    assert isinstance(exc_info.value.cause, anthropic.APIConnectionError), (
        "the original SDK connection error must be preserved as the TurnError's cause"
    )


async def test_run_turn_attaches_vault_when_mcp_settings(
    db_session_factory: async_sessionmaker[AsyncSession],
    run_turn: RunTurn,
    headless_identity: HeadlessIdentity,
) -> None:
    """Cold-path: ensure_agent_mcp_vault performs vaults.list → vaults.create, then
    run_turn passes the new per-agent vault id into beta.sessions.create as vault_ids.
    """
    account_id = headless_identity.account_id
    agent_uuid = uuid.uuid4()
    public_url = "https://mcp.example.local/mcp"
    visited_paths: list[tuple[str, str]] = []
    session_request_bodies: list[dict[str, Any]] = []

    events: list[BetaManagedAgentsSessionEvent] = [
        BetaManagedAgentsAgentMessageEvent(
            id="evt_msg_1",
            type="agent.message",
            processed_at=_NOW,
            content=[BetaManagedAgentsTextBlock(type="text", text="ok")],
        ),
        BetaManagedAgentsSessionStatusIdleEvent(
            id="evt_idle_1",
            type="session.status_idle",
            processed_at=_NOW,
            stop_reason=BetaManagedAgentsSessionEndTurn(type="end_turn"),
        ),
    ]
    event_dicts = [e.model_dump(mode="json") for e in events]
    session_json = _fake_session_json()

    router = MARouter()

    def handle_vaults_list(request: httpx.Request, match: Any) -> httpx.Response:
        visited_paths.append((request.method, request.url.path))
        # Cold path: no existing vaults.
        return httpx.Response(200, json={"data": [], "has_more": False})

    def handle_vaults_create(request: httpx.Request, match: Any) -> httpx.Response:
        visited_paths.append((request.method, request.url.path))
        return httpx.Response(
            200,
            json={
                "id": "vlt_new",
                "type": "vault",
                "display_name": f"daimon-mcp:{account_id}:{agent_uuid}",
                "metadata": None,
                "archived_at": None,
                "created_at": "2026-05-20T00:00:00Z",
            },
        )

    def handle_credentials_create(request: httpx.Request, match: Any) -> httpx.Response:
        visited_paths.append((request.method, request.url.path))
        return httpx.Response(
            200,
            json={
                "id": "vcrd_new",
                "type": "vault_credential",
                "vault_id": "vlt_new",
                "metadata": {},
                "created_at": "2026-05-20T00:00:00Z",
                "updated_at": "2026-05-20T00:00:00Z",
                "auth": {"type": "static_bearer", "mcp_server_url": public_url},
            },
        )

    def handle_session_create(request: httpx.Request, match: Any) -> httpx.Response:
        visited_paths.append((request.method, request.url.path))
        session_request_bodies.append(json.loads(request.content))
        return httpx.Response(200, json=session_json)

    def handle_stream(request: httpx.Request, match: Any) -> httpx.Response:
        return sse_response(event_dicts)

    def handle_send(request: httpx.Request, match: Any) -> httpx.Response:
        return httpx.Response(200, json={"data": None})

    router.add("GET", r"/v1/vaults", handle_vaults_list)
    router.add("POST", r"/v1/vaults", handle_vaults_create)
    router.add(
        "GET",
        r"/v1/vaults/[^/]+/credentials",
        lambda _r, _m: httpx.Response(200, json={"data": [], "has_more": False}),
    )
    router.add("POST", r"/v1/vaults/[^/]+/credentials", handle_credentials_create)
    router.add(
        "POST",
        r"/v1/vaults/[^/]+/archive",
        lambda _r, _m: httpx.Response(200, json={"id": "vlt_new", "type": "vault"}),
    )
    router.add("POST", r"/v1/sessions", handle_session_create)
    router.add(
        "GET", r"/v1/sessions/[^/]+$", lambda _r, _m: httpx.Response(200, json=_fake_session_json())
    )
    router.add("GET", r"/v1/sessions/[^/]+/events/stream", handle_stream)
    router.add("POST", r"/v1/sessions/[^/]+/events", handle_send)
    _register_agent_environment_routes(router)
    client = build_fake_anthropic(router.dispatch)

    tail = await run_turn(
        anthropic=client,
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="hi",
        mcp_settings=McpSettings(
            jwt_secret=SecretStr("x" * 32),
            public_url=HttpUrl(public_url),
        ),
        account_id=account_id,
        agent_uuid=agent_uuid,
        session_factory=db_session_factory,
        tool_safety=OPEN_TOOL_SAFETY,
    )

    assert tail == "ok"
    # Cold-path sequence: list → create → credentials.create, then sessions.create.
    assert ("GET", "/v1/vaults") in visited_paths, (
        "ensure_agent_mcp_vault must list vaults to check for an existing one"
    )
    assert ("POST", "/v1/vaults") in visited_paths, (
        "ensure_agent_mcp_vault must POST to create a new vault on the cold path"
    )
    # Order matters: GET must precede POST on /v1/vaults.
    list_idx = visited_paths.index(("GET", "/v1/vaults"))
    create_idx = visited_paths.index(("POST", "/v1/vaults"))
    assert list_idx < create_idx, "vaults.list must precede vaults.create"

    assert len(session_request_bodies) == 1
    assert session_request_bodies[0].get("vault_ids") == ["vlt_new"], (
        "beta.sessions.create must carry the per-agent ensured vault id"
    )


@pytest.mark.parametrize(
    ("origin", "signed", "daimon_mcp"),
    [
        pytest.param(
            RoutineOrigin("c1", None, frozenset({"c1"}), "routine:r1", reads_inside=True),
            ["c1"],
            True,
            id="channel-destination",
        ),
        pytest.param(
            RoutineOrigin("c1", "t1", frozenset({"c1", "t1"}), "routine:r1", reads_inside=True),
            ["c1", "t1"],
            True,
            id="thread-destination",
        ),
        pytest.param(
            RoutineOrigin("c1", None, frozenset({"c1"}), "routine:r1"),
            None,
            True,
            id="no-destination-dm-or-other-platform",
        ),
        pytest.param(
            RoutineOrigin("c2", None, frozenset(), "routine:r1", reads_inside=True),
            None,
            True,
            id="open-destination",
        ),
        pytest.param(
            RoutineOrigin("c1", None, frozenset({"c1"}), "routine:r1", reads_inside=True),
            None,
            False,
            id="agent-without-daimon-mcp",
        ),
    ],
)
async def test_a_routine_into_a_limited_room_signs_that_room_into_its_session_credential(
    db_session_factory: async_sessionmaker[AsyncSession],
    run_turn: RunTurn,
    headless_identity: HeadlessIdentity,
    origin: RoutineOrigin,
    signed: list[str] | None,
    daimon_mcp: bool,
) -> None:
    """The unattended run names no turn origin, so the credential its `daimon-mcp` server
    uses (the session-specific one) is what places it in its room: it signs the seals of a
    channel or thread destination and no others. The ordinary vault, which holds personal
    connections, stays the same vault and signs none, and both are mounted. An agent
    without `daimon-mcp` has no Daimon read tools, so no credential is made for it."""
    import jwt as pyjwt
    from daimon.core.mcp_server_url import session_mcp_url

    account_id, agent_uuid = headless_identity.account_id, uuid.uuid4()
    public_url = "https://mcp.example.local/mcp"
    vault_names: dict[str, str] = {}
    credentials: list[tuple[str, dict[str, Any]]] = []
    session_bodies: list[dict[str, Any]] = []
    router = MARouter()

    def create_vault(request: httpx.Request, match: Any) -> httpx.Response:
        name = json.loads(request.content)["display_name"]
        vault_id = f"vlt_{len(vault_names) + 1}"
        vault_names[vault_id] = name
        return httpx.Response(
            200,
            json={
                "id": vault_id,
                "type": "vault",
                "display_name": name,
                "metadata": None,
                "archived_at": None,
                "created_at": "2026-05-20T00:00:00Z",
            },
        )

    def create_credential(request: httpx.Request, match: Any) -> httpx.Response:
        body = json.loads(request.content)
        credentials.append((match.group(1), body))
        return httpx.Response(
            200,
            json={
                "id": "vcrd_new",
                "type": "vault_credential",
                "vault_id": match.group(1),
                "metadata": {},
                "created_at": "2026-05-20T00:00:00Z",
                "updated_at": "2026-05-20T00:00:00Z",
                "auth": {"type": "static_bearer", "mcp_server_url": body["auth"]["mcp_server_url"]},
            },
        )

    def create_session(request: httpx.Request, match: Any) -> httpx.Response:
        session_bodies.append(json.loads(request.content))
        return httpx.Response(200, json=_fake_session_json())

    router.add_agent(
        ma_agent(
            id="agent_x",
            name="test-agent",
            model=_MODEL_ID,
            created_at=_NOW,
            mcp_servers=[{"type": "url", "name": "daimon-mcp", "url": public_url}]
            if daimon_mcp
            else [],
            tools=[
                {
                    "type": "mcp_toolset",
                    "mcp_server_name": "daimon-mcp",
                    "default_config": {
                        "enabled": True,
                        "permission_policy": {"type": "always_allow"},
                    },
                    "configs": [],
                }
            ]
            if daimon_mcp
            else [],
        )
    )
    router.add(
        "GET",
        r"/v1/vaults",
        lambda _r, _m: httpx.Response(200, json={"data": [], "has_more": False}),
    )
    router.add("POST", r"/v1/vaults$", create_vault)
    router.add(
        "GET",
        r"/v1/vaults/[^/]+/credentials",
        lambda _r, _m: httpx.Response(200, json={"data": [], "has_more": False}),
    )
    router.add("POST", r"/v1/vaults/([^/]+)/credentials", create_credential)
    router.add("POST", r"/v1/sessions$", create_session)
    router.add(
        "GET", r"/v1/sessions/[^/]+$", lambda _r, _m: httpx.Response(200, json=_fake_session_json())
    )
    router.add(
        "GET",
        r"/v1/sessions/[^/]+/events/stream",
        lambda _r, _m: sse_response([e.model_dump(mode="json") for e in _idle_events()]),
    )
    router.add(
        "POST",
        r"/v1/sessions/[^/]+/events",
        lambda _r, _m: httpx.Response(200, json={"data": None}),
    )
    router.add(
        "GET",
        r"/v1/environments/([^/]+)",
        lambda r, m: httpx.Response(
            200,
            json=ma_environment(
                id=m.group(1), name="test-env", created_at=_NOW.isoformat()
            ).model_dump(mode="json"),
        ),
    )

    await run_turn(
        anthropic=build_fake_anthropic(router.dispatch),
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="hi",
        mcp_settings=McpSettings(jwt_secret=SecretStr("x" * 32), public_url=HttpUrl(public_url)),
        account_id=account_id,
        agent_uuid=agent_uuid,
        session_factory=db_session_factory,
        origin_place=origin,
        tool_safety=OPEN_TOOL_SAFETY,
    )

    def claims(body: dict[str, Any]) -> dict[str, Any]:
        return pyjwt.decode(
            body["auth"]["token"], "x" * 32, algorithms=["HS256"], options={"verify_exp": False}
        )

    ordinary = [(v, b) for v, b in credentials if b["auth"]["mcp_server_url"] == public_url]
    session_url = [
        (v, b)
        for v, b in credentials
        if b["auth"]["mcp_server_url"].startswith(public_url + "?daimon_session=")
    ]
    assert len(ordinary) == 1, "the ordinary vault is the same one, with its own credential"
    assert ":session:" not in vault_names[ordinary[0][0]]
    assert "seal_ids" not in claims(ordinary[0][1]), "personal connections' vault signs no seals"
    if not daimon_mcp:
        assert session_url == [], "no session credential and so no seals for an agent without it"
        assert session_bodies[0]["vault_ids"] == [ordinary[0][0]]
        return
    assert len(session_url) == 1
    vault_id, body = session_url[0]
    assert ":session:" in vault_names[vault_id]
    assert body["auth"]["mcp_server_url"] == session_mcp_url(
        public_url, vault_names[vault_id].rsplit(":session:", 1)[1]
    ), "the URL the agent's daimon-mcp server is pointed at"
    assert claims(body).get("seal_ids") == signed, "only a room destination signs its seals"
    assert set(session_bodies[0]["vault_ids"]) == {ordinary[0][0], vault_id}, (
        "both the ordinary and the session-specific vault are mounted"
    )


@pytest.mark.parametrize(
    "identity",
    ["no tenant", "no account", "neither"],
)
async def test_a_headless_turn_without_its_identity_is_refused(
    identity: str, run_turn: RunTurn, turn_io_used: TurnIOSpy
) -> None:
    """No tenant or no account means no session is opened and no turn I/O is built."""
    session_create_capture: list[dict[str, Any]] = []
    client = _build_client(_idle_events(), session_create_capture=session_create_capture)
    missing = {
        "no tenant": {"tenant_id": None},
        "no account": {"account_id": None},
        "neither": {"tenant_id": None, "account_id": None},
    }[identity]

    async def attempt() -> str:
        return await run_turn(
            anthropic=client,
            agent_id="agent_x",
            environment_id="env_x",
            trigger_message="hi",
            **missing,
        )

    with pytest.raises(ScopeViolation, match="require the authorized tenant/account"):
        await attempt()
    assert session_create_capture == [], "a refused turn must not open a session"
    assert turn_io_used.classes == [], "a refused turn must not build turn I/O"


async def test_run_turn_raises_when_mcp_active_and_agent_uuid_none(run_turn: RunTurn) -> None:
    """SC-2c: run_turn must raise ValueError when mcp_settings is mcp-active
    (public_url + jwt_secret both set) and agent_uuid is None.

    The agent/environment retrieve bridge runs before create_session's
    ValueError guard, so those two routes must exist even though no
    session-create/events call is expected.
    """
    router = MARouter()
    _register_agent_environment_routes(router)
    client = build_fake_anthropic(router.dispatch)
    account_id = uuid.uuid4()

    with pytest.raises(
        ValueError,
        match=r"^agent_uuid is required when mcp_settings has public_url and jwt_secret$",
    ):
        await run_turn(
            anthropic=client,
            agent_id="agent_x",
            environment_id="env_x",
            trigger_message="hi",
            mcp_settings=McpSettings(
                jwt_secret=SecretStr("x" * 32),
                public_url=HttpUrl("https://mcp.example.local/mcp"),
            ),
            account_id=account_id,
            agent_uuid=None,
            tool_safety=OPEN_TOOL_SAFETY,
        )


async def test_run_turn_stamps_session_metadata_with_tenant_and_account(run_turn: RunTurn) -> None:
    """A scheduler-fired (headless) session must carry
    daimon_tenant + daimon_account metadata, mirroring create_session's stamp
    (test_sessions.py::test_create_session_tags_metadata_with_account_and_tenant_when_both_provided),
    so usage_sweep.session_billing does not skip it and routine sessions get
    billed.
    """
    tenant_id = uuid.uuid4()
    account_id = uuid.uuid4()
    events: list[BetaManagedAgentsSessionEvent] = [
        BetaManagedAgentsAgentMessageEvent(
            id="evt_msg_1",
            type="agent.message",
            processed_at=_NOW,
            content=[BetaManagedAgentsTextBlock(type="text", text="ok")],
        ),
        BetaManagedAgentsSessionStatusIdleEvent(
            id="evt_idle_1",
            type="session.status_idle",
            processed_at=_NOW,
            stop_reason=BetaManagedAgentsSessionEndTurn(type="end_turn"),
        ),
    ]
    session_create_capture: list[dict[str, Any]] = []
    client = _build_client(events, session_create_capture=session_create_capture)
    from unittest.mock import AsyncMock

    def factory(session_id: str, model_id: str) -> AsyncMock:
        return AsyncMock(return_value=None)

    tail = await run_turn(
        anthropic=client,
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="hi",
        tenant_id=tenant_id,
        account_id=account_id,
        usage_record_factory=factory,  # the scheduler always passes one,
        tool_safety=OPEN_TOOL_SAFETY,
    )

    assert tail == "ok"
    assert len(session_create_capture) == 1, "exactly one session-create call"
    metadata = session_create_capture[0].get("metadata")
    assert metadata is not None, (
        "session-create body must carry metadata when tenant_id/account_id are given"
    )
    assert metadata["daimon_tenant"] == str(tenant_id), (
        "metadata must tag daimon_tenant with the tenant UUID string"
    )
    assert metadata["daimon_account"] == str(account_id), (
        "metadata must tag daimon_account with the account UUID string"
    )
    assert MA_METADATA_KEY_BILLING_EXEMPT not in metadata, (
        "a recorded (Billed) routine session must stay sweepable"
    )


async def test_run_turn_without_usage_record_factory_stamps_session_billing_exempt(
    run_turn: RunTurn,
) -> None:
    """An unrecorded headless run is BillingExempt("headless-unrecorded"); its
    session carries daimon_billing_exempt so sweep_headless_usage skips it
    instead of debiting the tenant."""
    session_create_capture: list[dict[str, Any]] = []
    client = _build_client(_idle_events(), session_create_capture=session_create_capture)

    await run_turn(
        anthropic=client,
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="hi",
        tenant_id=uuid.uuid4(),
        tool_safety=OPEN_TOOL_SAFETY,
    )

    assert len(session_create_capture) == 1, "exactly one session-create call"
    metadata = session_create_capture[0]["metadata"]
    assert metadata[MA_METADATA_KEY_BILLING_EXEMPT] == "headless-unrecorded", (
        f"an unrecorded headless session must be stamped exempt; got {metadata!r}"
    )


@pytest.mark.parametrize("observed", [False, True], ids=["unobserved", "observed"])
async def test_run_turn_stamps_a_routine_session_with_where_it_fires(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    observed: bool,
    run_turn: RunTurn,
    headless_identity: HeadlessIdentity,
) -> None:
    """A routine session carries its destination's channel, thread and seal, so
    its transcript reads only where a turn there would, whether or not the run is
    observed (the scheduler's runs are: they pass a session factory)."""

    tenant_id = headless_identity.tenant_id
    await db_session.commit()
    session_create_capture: list[dict[str, Any]] = []
    client = _build_client(_idle_events(), session_create_capture=session_create_capture)

    await run_turn(
        anthropic=client,
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="hi",
        tenant_id=tenant_id,
        session_factory=db_session_factory if observed else None,
        origin_place=RoutineOrigin(
            channel_id="c1", thread_id="t1", seal_ids=frozenset({"c1"}), private_dm_id="routine:r1"
        ),
        tool_safety=OPEN_TOOL_SAFETY,
    )

    metadata = session_create_capture[0]["metadata"]
    assert (metadata.get("daimon_channel"), metadata.get("daimon_thread")) == ("c1", "t1"), (
        f"the routine session must be stamped with its destination; got {metadata!r}"
    )
    assert metadata.get("daimon_sealed") == "c1", "and with the seal over it"
    assert metadata.get("daimon_private_dm") == "routine:r1", "and kept private to its owner"


# --- .env resource mount threading ---


def _idle_events() -> list[BetaManagedAgentsSessionEvent]:
    """Minimal happy-path event stream: one message then terminal idle."""
    return [
        BetaManagedAgentsAgentMessageEvent(
            id="evt_msg_1",
            type="agent.message",
            processed_at=_NOW,
            content=[BetaManagedAgentsTextBlock(type="text", text="ok")],
        ),
        BetaManagedAgentsSessionStatusIdleEvent(
            id="evt_idle_1",
            type="session.status_idle",
            processed_at=_NOW,
            stop_reason=BetaManagedAgentsSessionEndTurn(type="end_turn"),
        ),
    ]


def _build_client_with_files(
    events: list[BetaManagedAgentsSessionEvent],
    *,
    file_id: str,
    session_create_bodies: list[dict[str, Any]],
) -> AsyncAnthropic:
    """Transport client serving Files upload + session create/stream/send.

    Captures POST /v1/sessions request bodies for resources/vault assertion.
    """
    router = MARouter()
    session_json = _fake_session_json()
    event_dicts = [e.model_dump(mode="json") for e in events]

    def handle_files(request: httpx.Request, match: Any) -> httpx.Response:
        return httpx.Response(
            200,
            json=FileMetadata(
                id=file_id,
                created_at=_NOW,
                filename=".env",
                mime_type="text/plain",
                size_bytes=len(request.content),
                type="file",
            ).model_dump(mode="json"),
        )

    def handle_create(request: httpx.Request, match: Any) -> httpx.Response:
        session_create_bodies.append(json.loads(request.content))
        return httpx.Response(200, json=session_json)

    def handle_stream(request: httpx.Request, match: Any) -> httpx.Response:
        return sse_response(event_dicts)

    def handle_send(request: httpx.Request, match: Any) -> httpx.Response:
        return httpx.Response(200, json={"data": None})

    router.add("POST", r"/v1/files", handle_files)
    router.add("POST", r"/v1/sessions", handle_create)
    router.add("GET", r"/v1/sessions/[^/]+/events/stream", handle_stream)
    router.add("POST", r"/v1/sessions/[^/]+/events", handle_send)
    router.add("GET", r"/v1/sessions/[^/]+$", lambda _r, _m: httpx.Response(200, json=session_json))
    _register_session_vault_routes(router)
    _register_agent_environment_routes(router)
    return build_fake_anthropic(router.dispatch)


async def test_run_turn_mounts_env_resource_when_agent_has_secrets(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    run_turn: RunTurn,
    headless_identity: HeadlessIdentity,
) -> None:
    tenant_id = headless_identity.tenant_id
    agent_uuid = uuid.uuid4()
    await new_agent_file(
        db_session, tenant_id, agent_id=agent_uuid, key="API_KEY", content="secret"
    )
    await db_session.commit()

    bodies: list[dict[str, Any]] = []
    client = _build_client_with_files(
        _idle_events(), file_id="file_env_hr", session_create_bodies=bodies
    )

    tail = await run_turn(
        anthropic=client,
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="hi",
        tenant_id=tenant_id,
        agent_uuid=agent_uuid,
        session_factory=db_session_factory,
        tool_safety=OPEN_TOOL_SAFETY,
    )

    assert tail == "ok", "turn still drains to idle and returns its tail"
    assert len(bodies) == 1, "exactly one session-create call"
    assert bodies[0].get("resources") == [
        {"type": "file", "file_id": "file_env_hr", "mount_path": ".env"}
    ], "session-create must carry the .env resource when the agent has secrets"


async def test_run_turn_omits_resources_when_phase51_params_absent(run_turn: RunTurn) -> None:
    """Backward compat: without tenant/agent/factory, no resources, turn returns tail."""
    bodies: list[dict[str, Any]] = []
    client = _build_client_with_files(
        _idle_events(), file_id="file_unused", session_create_bodies=bodies
    )

    tail = await run_turn(
        anthropic=client,
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="hi",
        tool_safety=OPEN_TOOL_SAFETY,
    )

    assert tail == "ok", "turn drains normally without resource-mount params"
    assert len(bodies) == 1, "exactly one session-create call"
    assert "resources" not in bodies[0], "no resources when resource-mount params are absent"


async def test_run_turn_composes_resources_alongside_vault_ids(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    run_turn: RunTurn,
    headless_identity: HeadlessIdentity,
) -> None:
    """resources must compose with the vault_ids branch, not replace it."""
    tenant_id = headless_identity.tenant_id
    agent_uuid = uuid.uuid4()
    account_id = headless_identity.account_id
    public_url = "https://mcp.example.local/mcp"
    await new_agent_file(
        db_session, tenant_id, agent_id=agent_uuid, key="API_KEY", content="secret"
    )
    await db_session.commit()

    bodies: list[dict[str, Any]] = []
    session_json = _fake_session_json()
    event_dicts = [e.model_dump(mode="json") for e in _idle_events()]
    router = MARouter()

    def handle_vaults_list(request: httpx.Request, match: Any) -> httpx.Response:
        return httpx.Response(200, json={"data": [], "has_more": False})

    def handle_vaults_create(request: httpx.Request, match: Any) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "id": "vlt_new",
                "type": "vault",
                "display_name": f"daimon-mcp:{account_id}:{agent_uuid}",
                "metadata": None,
                "archived_at": None,
                "created_at": "2026-05-20T00:00:00Z",
            },
        )

    def handle_credentials_create(request: httpx.Request, match: Any) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "id": "vcrd_new",
                "type": "vault_credential",
                "vault_id": "vlt_new",
                "metadata": {},
                "created_at": "2026-05-20T00:00:00Z",
                "updated_at": "2026-05-20T00:00:00Z",
                "auth": {"type": "static_bearer", "mcp_server_url": public_url},
            },
        )

    def handle_files(request: httpx.Request, match: Any) -> httpx.Response:
        return httpx.Response(
            200,
            json=FileMetadata(
                id="file_both_hr",
                created_at=_NOW,
                filename=".env",
                mime_type="text/plain",
                size_bytes=len(request.content),
                type="file",
            ).model_dump(mode="json"),
        )

    def handle_create(request: httpx.Request, match: Any) -> httpx.Response:
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json=session_json)

    def handle_stream(request: httpx.Request, match: Any) -> httpx.Response:
        return sse_response(event_dicts)

    def handle_send(request: httpx.Request, match: Any) -> httpx.Response:
        return httpx.Response(200, json={"data": None})

    router.add("GET", r"/v1/vaults", handle_vaults_list)
    router.add("POST", r"/v1/vaults", handle_vaults_create)
    router.add(
        "GET",
        r"/v1/vaults/[^/]+/credentials",
        lambda _r, _m: httpx.Response(200, json={"data": [], "has_more": False}),
    )
    router.add("POST", r"/v1/vaults/[^/]+/credentials", handle_credentials_create)
    router.add(
        "POST",
        r"/v1/vaults/[^/]+/archive",
        lambda _r, _m: httpx.Response(200, json={"id": "vlt_new", "type": "vault"}),
    )
    router.add("POST", r"/v1/files", handle_files)
    router.add("POST", r"/v1/sessions", handle_create)
    router.add(
        "GET", r"/v1/sessions/[^/]+$", lambda _r, _m: httpx.Response(200, json=_fake_session_json())
    )
    router.add("GET", r"/v1/sessions/[^/]+/events/stream", handle_stream)
    router.add("POST", r"/v1/sessions/[^/]+/events", handle_send)
    _register_agent_environment_routes(router)
    client = build_fake_anthropic(router.dispatch)

    tail = await run_turn(
        anthropic=client,
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="hi",
        mcp_settings=McpSettings(
            jwt_secret=SecretStr("x" * 32),
            public_url=HttpUrl(public_url),
        ),
        account_id=account_id,
        tenant_id=tenant_id,
        agent_uuid=agent_uuid,
        session_factory=db_session_factory,
        tool_safety=OPEN_TOOL_SAFETY,
    )

    assert tail == "ok"
    assert len(bodies) == 1, "exactly one session-create call"
    assert bodies[0].get("vault_ids") == ["vlt_new"], (
        "the MCP caller vault must be mounted alongside resources without an App grant"
    )
    assert bodies[0].get("resources") == [
        {"type": "file", "file_id": "file_both_hr", "mount_path": ".env"}
    ], "resources must compose alongside vault_ids, not replace it"


# --- Ceiling coverage (19-12) ---


async def test_run_turn_past_deadline_raises_a_ceiling_turn_error_from_session_assembly(
    run_turn: RunTurn,
) -> None:
    """A deadline already in the past must breach during session assembly
    (agent/environment retrieve + create_session), before the drain ever
    starts -- proven by an empty session_create_capture.

    `remaining_s` clamps an already-past deadline to a 0.001s floor, but a
    fast in-process fake transport can complete the two retrieve calls
    within that floor before the real wall clock advances 1ms (observed:
    the breach lands in the drain instead). To make the assembly-phase
    breach deterministic, the agent-retrieve leg -- which runs BEFORE
    create_session in the code -- is slowed with a real `asyncio.sleep`,
    the same technique `test_run_prepared_turn.py`'s
    `_slow_stream_for_recovered_session` uses to breach a specific leg.
    """
    session_create_capture: list[dict[str, Any]] = []
    router = MARouter()
    session_json = _fake_session_json()

    def handle_create(request: httpx.Request, match: Any) -> httpx.Response:
        session_create_capture.append(json.loads(request.content))
        return httpx.Response(200, json=session_json)

    router.add("POST", r"/v1/sessions", handle_create)
    router.add(
        "GET", r"/v1/sessions/[^/]+$", lambda _r, _m: httpx.Response(200, json=_fake_session_json())
    )
    _register_agent_environment_routes(router)

    async def _slow_agent_retrieve(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path.startswith("/v1/agents/"):
            await asyncio.sleep(1.0)
        return router.dispatch(request)

    transport = httpx.MockTransport(_slow_agent_retrieve)
    http_client = httpx.AsyncClient(transport=transport, base_url="https://api.anthropic.com")
    client = anthropic.AsyncAnthropic(api_key="test", http_client=http_client)

    with pytest.raises(TurnError) as exc_info:
        await run_turn(
            anthropic=client,
            agent_id="agent_x",
            environment_id="env_x",
            trigger_message="hi",
            deadline=dt.datetime.now(dt.UTC) - dt.timedelta(seconds=5),
            tool_safety=OPEN_TOOL_SAFETY,
        )

    assert exc_info.value.kind == "ceiling", "a past deadline must breach as kind='ceiling'"
    assert session_create_capture == [], "a breach during assembly must never reach create_session"


async def test_run_turn_ceiling_breach_during_the_drain_raises_a_ceiling_turn_error(
    run_turn: RunTurn,
) -> None:
    """Assembly completes normally (proven by a captured session-create body);
    the breach happens once the drain's stream-open is deliberately slowed
    past a tight future deadline."""
    session_create_capture: list[dict[str, Any]] = []
    router = MARouter()
    session_json = _fake_session_json()

    def handle_create(request: httpx.Request, match: Any) -> httpx.Response:
        session_create_capture.append(json.loads(request.content))
        return httpx.Response(200, json=session_json)

    def handle_send(request: httpx.Request, match: Any) -> httpx.Response:
        return httpx.Response(200, json={"data": None})

    router.add("POST", r"/v1/sessions", handle_create)
    router.add(
        "GET", r"/v1/sessions/[^/]+$", lambda _r, _m: httpx.Response(200, json=_fake_session_json())
    )
    router.add("POST", r"/v1/sessions/[^/]+/events", handle_send)
    _register_agent_environment_routes(router)

    async def _slow_stream(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path.endswith("/events/stream"):
            await asyncio.sleep(2.0)
        return router.dispatch(request)

    transport = httpx.MockTransport(_slow_stream)
    http_client = httpx.AsyncClient(transport=transport, base_url="https://api.anthropic.com")
    client = anthropic.AsyncAnthropic(api_key="test", http_client=http_client)

    with pytest.raises(TurnError) as exc_info:
        await run_turn(
            anthropic=client,
            agent_id="agent_x",
            environment_id="env_x",
            trigger_message="hi",
            deadline=dt.datetime.now(dt.UTC) + dt.timedelta(seconds=0.3),
            tool_safety=OPEN_TOOL_SAFETY,
        )

    assert exc_info.value.kind == "ceiling", "a slow drain past the deadline must breach as ceiling"
    assert len(session_create_capture) == 1, (
        "assembly must have completed (session-create captured) before the drain breached"
    )


async def test_run_turn_omitting_the_deadline_still_completes_a_normal_turn(
    run_turn: RunTurn,
) -> None:
    """The fail-safe default (a full 45-minute window) must not interfere
    with an ordinary routine that never passes a deadline."""
    client = _build_client(_idle_events())

    tail = await run_turn(
        anthropic=client,
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="hi",
        # deadline intentionally omitted,
        tool_safety=OPEN_TOOL_SAFETY,
    )

    assert tail == "ok", "omitting deadline must not prevent a normal routine from completing"


async def test_run_turn_deadline_feeds_remaining_s_rather_than_being_ignored(
    run_turn: RunTurn,
) -> None:
    """Cheap pin that `deadline` is actually plumbed into `remaining_s`,
    without waiting 45 minutes for the real default: a deadline of exactly
    `now` (ceiling_s=0.0) must breach the same way a past deadline does --
    whether the breach lands during assembly or the drain, the parameter is
    proven to be live rather than silently ignored."""
    from daimon.core.turn.ceiling import turn_deadline

    client = _build_client(_idle_events())

    with pytest.raises(TurnError) as exc_info:
        await run_turn(
            anthropic=client,
            agent_id="agent_x",
            environment_id="env_x",
            trigger_message="hi",
            deadline=turn_deadline(now=dt.datetime.now(dt.UTC), ceiling_s=0.0),
            tool_safety=OPEN_TOOL_SAFETY,
        )

    assert exc_info.value.kind == "ceiling", (
        "a deadline of exactly now must breach, proving the param feeds remaining_s"
    )


async def test_run_turn_creates_a_fresh_session_per_fire_and_never_reuses_one(
    run_turn: RunTurn,
) -> None:
    """Invariant pin: every routine fire gets its OWN MA session.

    `driver._events_since_last_turn_boundary` exempts a `requires_action` idle
    from the turn-boundary scan under `AutoApprove` — which is this path's
    posture — on the strength of this invariant. A `requires_action` idle CAN
    still end an AutoApprove turn (the already-confirmed / no-fresh-ids branch
    of `_finalize_success_or_error`), so if a routine ever ran two turns on one
    session, that ended turn's events would fold into the next fire's state.
    The exemption is only safe because the replay can never span two turns.

    `run_turn` takes no `session_id` and no caller supplies one; this pins the
    consequence rather than the wording, so it fails if that ever changes.
    """
    events: list[BetaManagedAgentsSessionEvent] = [
        BetaManagedAgentsAgentMessageEvent(
            id="evt_msg_1",
            type="agent.message",
            processed_at=_NOW,
            content=[BetaManagedAgentsTextBlock(type="text", text="done")],
        ),
        BetaManagedAgentsSessionStatusIdleEvent(
            id="evt_idle_1",
            type="session.status_idle",
            processed_at=_NOW,
            stop_reason=BetaManagedAgentsSessionEndTurn(type="end_turn"),
        ),
    ]
    creates: list[dict[str, Any]] = []
    client = _build_client(events, session_create_capture=creates)

    for trigger in ("first fire", "second fire"):
        await run_turn(
            anthropic=client,
            agent_id="agent_x",
            environment_id="env_x",
            trigger_message=trigger,
            tool_safety=OPEN_TOOL_SAFETY,
        )

    assert len(creates) == 2, (
        "each routine fire must open its own MA session -- a reused session "
        "would let a prior turn's events reach the next fire's replay fold"
    )


@pytest.mark.parametrize("origin", ["chat", "routine", "relay", "handoff"])
async def test_headless_origins_open_without_memory_stores(
    origin,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    run_turn: RunTurn,
    headless_identity: HeadlessIdentity,
) -> None:
    from daimon.core.stores.agent_memory_stores import insert_memory_store

    tenant_id = headless_identity.tenant_id
    agent_id = uuid.uuid4()
    await insert_memory_store(
        db_session, tenant_id=tenant_id, agent_id=agent_id, memory_store_id="memstore_origin"
    )
    await db_session.commit()
    bodies: list[dict[str, Any]] = []
    client = _build_client(_idle_events(), session_create_capture=bodies)
    await run_turn(
        anthropic=client,
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="hi",
        tenant_id=tenant_id,
        agent_uuid=agent_id,
        session_factory=db_session_factory,
        origin=origin,
        tool_safety=OPEN_TOOL_SAFETY,
    )
    (body,) = bodies
    assert [r for r in body.get("resources", []) if r["type"] == "memory_store"] == []


@pytest.mark.parametrize("reason", ["completed", "interrupted", "upstream", "ceiling"])
async def test_headless_result_callback_only_receives_completed_turns(reason):
    from daimon.core.headless_runner import _NoOpLifecycle
    from daimon.core.turn.state import TurnState
    from daimon.core.turn.termination import TerminationReason

    seen = []

    async def result(state):
        seen.append(state)

    lifecycle = _NoOpLifecycle(on_result=result)
    state = TurnState(termination=TerminationReason(reason))
    await lifecycle.on_terminal_success(state)
    assert seen == ([state] if reason == "completed" else [])


@pytest.mark.parametrize("case", ["private", "posted", "routine-off", "workflow-off"])
async def test_routine_and_workflow_sessions_open_without_memory_stores(
    case: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    run_turn: RunTurn,
) -> None:
    from daimon.core.stores.agent_memory_stores import (
        insert_memory_store,
        insert_personal_memory_store,
    )

    tenant = await make_tenant(db_session)
    owner = await make_account(db_session, tenant=tenant)
    agent_id = uuid.uuid4()
    await insert_memory_store(
        db_session, tenant_id=tenant.id, agent_id=agent_id, memory_store_id="memstore_shared"
    )
    await insert_personal_memory_store(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        account_id=owner.id,
        memory_store_id="memstore_owner",
    )
    memory_off = case.endswith("-off")
    settings = None
    if memory_off:
        settings = Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://offline/db")),
            anthropic=AnthropicSettings(api_key=SecretStr("offline")),
        )
        for key in ("memory_shared", "memory_personal", "memory_channel"):
            await set_feature_value(
                db_session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key=key,
                value="off",
                locked=True,
                set_by=None,
                surface="cli",
            )
    await db_session.commit()
    bodies: list[dict[str, Any]] = []
    client = _build_client(_idle_events(), session_create_capture=bodies)
    step = (
        headless_runner.StepTurn(
            tools=StepTools(),
            decide=lambda base: base,
            workflow_run_id=uuid.uuid4(),
            workflow_step_id=uuid.uuid4(),
            on_session=AsyncMock(return_value=None),
        )
        if case == "workflow-off"
        else None
    )
    answers_only_owner = case != "posted"
    await run_turn(
        anthropic=client,
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="hi",
        account_id=owner.id,
        tenant_id=tenant.id,
        agent_uuid=agent_id,
        session_factory=db_session_factory,
        origin="routine",
        tool_safety=OPEN_TOOL_SAFETY,
        personal_memory=answers_only_owner,
        feature_settings=settings,
        step=step,
        origin_place=(
            None
            if answers_only_owner
            else RoutineOrigin("room", None, frozenset(), "routine:r1", reads_inside=True)
        ),
    )
    (body,) = bodies
    assert [r for r in body.get("resources", []) if r["type"] == "memory_store"] == []


async def test_a_held_routine_opens_without_memory_stores(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    run_turn: RunTurn,
    headless_identity: HeadlessIdentity,
) -> None:
    from daimon.core.stores.agent_memory_stores import (
        insert_channel_memory_store,
        insert_memory_store,
        insert_personal_memory_store,
    )
    from daimon.core.turn_hold import TurnHold

    tenant_id = headless_identity.tenant_id
    owner_id = headless_identity.account_id
    agent_id = uuid.uuid4()
    await insert_memory_store(
        db_session, tenant_id=tenant_id, agent_id=agent_id, memory_store_id="memstore_shared"
    )
    await insert_personal_memory_store(
        db_session,
        tenant_id=tenant_id,
        agent_id=agent_id,
        account_id=owner_id,
        memory_store_id="memstore_owner",
    )
    await insert_channel_memory_store(
        db_session,
        tenant_id=tenant_id,
        agent_id=agent_id,
        platform="slack",
        channel_id="C-SYN-1",
        memory_store_id="memstore_channel",
    )
    await db_session.commit()
    bodies: list[dict[str, Any]] = []
    client = _build_client(_idle_events(), session_create_capture=bodies)

    await run_turn(
        anthropic=client,
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="hi",
        account_id=owner_id,
        tenant_id=tenant_id,
        agent_uuid=agent_id,
        session_factory=db_session_factory,
        origin="routine",
        hold=TurnHold("slack", "C-SYN-1", client=False),
        personal_memory=True,
    )

    (body,) = bodies
    assert [r for r in body.get("resources", []) if r["type"] == "memory_store"] == []


async def test_headless_role_gated_target_is_refused_before_session_creation(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    run_turn: RunTurn,
    headless_identity: HeadlessIdentity,
) -> None:
    from daimon.core.access_policy import AgentRule, TenantAccessPolicy
    from daimon.core.stores.access_policy import set_access_policy
    from daimon.core.turn.errors import AdmissionDenied

    await set_access_policy(
        db_session,
        tenant_id=headless_identity.tenant_id,
        policy=TenantAccessPolicy(agent_rules={"test-agent": AgentRule(invoker_role_ids=("123",))}),
    )
    await db_session.commit()
    created: list[dict[str, Any]] = []
    sent: list[dict[str, Any]] = []
    client = _build_client([], session_create_capture=created, send_capture=sent)
    try:
        with pytest.raises(AdmissionDenied, match="invoker_not_allowed"):
            await run_turn(
                anthropic=client,
                agent_id="agent_x",
                environment_id="env_x",
                trigger_message="work",
                tenant_id=headless_identity.tenant_id,
                session_factory=db_session_factory,
            )
    finally:
        await client.close()
    assert created == []
    assert sent == []


@pytest.mark.parametrize(
    ("owner", "facts"),
    [
        (None, ("999", True)),
        ("u1", ("999", True)),
        ("u1", ("", False)),
        ("u1", "unreadable"),
        ("u1", "no_resolver"),
    ],
)
async def test_headless_role_gated_target_refuses_an_owner_without_the_role(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    run_turn: RunTurn,
    headless_identity: HeadlessIdentity,
    owner: str | None,
    facts: tuple[str, bool] | str,
) -> None:
    from daimon.core.access_policy import AgentRule, TenantAccessPolicy
    from daimon.core.membership import CachedMembershipResolver, Membership
    from daimon.core.stores.access_policy import set_access_policy
    from daimon.core.turn.errors import AdmissionDenied

    await set_access_policy(
        db_session,
        tenant_id=headless_identity.tenant_id,
        policy=TenantAccessPolicy(agent_rules={"test-agent": AgentRule(invoker_role_ids=("123",))}),
    )
    await db_session.commit()

    async def fetch(*_args: object) -> Membership:
        if facts == "unreadable":
            raise RuntimeError("down")
        assert isinstance(facts, tuple)
        role, is_member = facts
        return Membership(is_member=is_member, role_ids=(role,) if role else (), is_admin=True)

    resolver = None if facts == "no_resolver" else CachedMembershipResolver(fetch)
    created: list[dict[str, Any]] = []
    sent: list[dict[str, Any]] = []
    client = _build_client([], session_create_capture=created, send_capture=sent)
    reason = "membership_unavailable" if facts == "unreadable" else "invoker_not_allowed"
    try:
        with pytest.raises(AdmissionDenied, match=reason):
            await run_turn(
                anthropic=client,
                agent_id="agent_x",
                environment_id="env_x",
                trigger_message="work",
                tenant_id=headless_identity.tenant_id,
                session_factory=db_session_factory,
                runs_as_user=owner,
                membership_resolver=resolver,
            )
    finally:
        await client.close()
    assert created == []
    assert sent == []


@pytest.mark.parametrize(
    ("before", "after"), [("123", "456"), ("456", "123")], ids=["tightened", "loosened"]
)
async def test_headless_run_is_refused_when_its_rule_changes_during_the_owner_lookup(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    run_turn: RunTurn,
    before: str,
    after: str,
) -> None:
    """Another connection commits the change while the platform's answer is awaited. The owner
    holds 123, so one of the two rules refuses in each direction."""
    from daimon.core.access_policy import AgentRule, TenantAccessPolicy
    from daimon.core.membership import CachedMembershipResolver, Membership
    from daimon.core.stores.access_policy import set_access_policy
    from daimon.core.turn.errors import AdmissionDenied

    def needs(role: str) -> TenantAccessPolicy:
        return TenantAccessPolicy(agent_rules={"test-agent": AgentRule(invoker_role_ids=(role,))})

    async with committing_sessionmaker.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
        await set_access_policy(db, tenant_id=tenant.id, policy=needs(before))
    asked, answer = asyncio.Event(), asyncio.Event()

    async def fetch(*_args: object) -> Membership:
        asked.set()
        await answer.wait()
        return Membership(is_member=True, role_ids=("123",))

    created: list[dict[str, Any]] = []
    sent: list[dict[str, Any]] = []
    client = _build_client([], session_create_capture=created, send_capture=sent)
    running = asyncio.create_task(
        run_turn(
            anthropic=client,
            agent_id="agent_x",
            environment_id="env_x",
            trigger_message="work",
            tenant_id=tenant.id,
            account_id=account.id,
            session_factory=committing_sessionmaker,
            runs_as_user="u1",
            membership_resolver=CachedMembershipResolver(fetch),
        )
    )
    waiting = asyncio.create_task(asked.wait())
    try:
        async with hang_limit("the owner lookup, its answer and the refusal"):
            await asyncio.wait({running, waiting}, return_when=asyncio.FIRST_COMPLETED)
            if not asked.is_set():
                pytest.fail(f"the run ended before the owner lookup: {await running!r}")
            async with committing_sessionmaker.begin() as db:
                await set_access_policy(db, tenant_id=tenant.id, policy=needs(after))
            answer.set()
            with pytest.raises(AdmissionDenied, match="invoker_not_allowed"):
                await running
    finally:
        answer.set()
        running.cancel()
        waiting.cancel()
        await asyncio.gather(running, waiting, return_exceptions=True)
        await client.close()
    assert (len(created), len(sent)) == (0, 0)


async def test_routine_receives_shared_repo_memory_only(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    run_turn: RunTurn,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from unittest.mock import AsyncMock

    import daimon.core.repo_memory as memory
    from daimon.core.config import RepoMemorySettings

    await db_session.commit()
    prefix = AsyncMock(return_value="<repo_memory_state>Shared rule</repo_memory_state>\n")
    monkeypatch.setattr(memory, "turn_memory_prefix", prefix)
    events: list[BetaManagedAgentsSessionEvent] = [
        BetaManagedAgentsAgentMessageEvent(
            id="msg",
            type="agent.message",
            processed_at=_NOW,
            content=[BetaManagedAgentsTextBlock(type="text", text="done")],
        ),
        BetaManagedAgentsSessionStatusIdleEvent(
            id="idle",
            type="session.status_idle",
            processed_at=_NOW,
            stop_reason=BetaManagedAgentsSessionEndTurn(type="end_turn"),
        ),
    ]
    sent: list[dict[str, Any]] = []
    client = _build_client(events, send_capture=sent)
    await run_turn(
        anthropic=client,
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="hi",
        origin="routine",
        session_factory=db_session_factory,
        repo_memory=RepoMemorySettings(enabled=True),
    )
    prefix.assert_awaited_once()
    assert prefix.await_args.kwargs["account_id"] is None, (
        "a routine never adopts its owner's directives"
    )
    assert "Shared rule" in sent[0]["events"][0]["content"][0]["text"]


@pytest.mark.parametrize("deciding", [False, True], ids=["ordinary", "deciding"])
async def test_repository_memory_only_prefixes_an_ordinary_step(
    deciding: bool,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    headless_identity: HeadlessIdentity,
    run_turn: RunTurn,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import daimon.core.repo_memory as memory
    from daimon.core.config import RepoMemorySettings

    await db_session.commit()
    prefix = AsyncMock(return_value="MEMORY_MARKER_41c7")
    monkeypatch.setattr(memory, "turn_memory_prefix", prefix)
    sent: list[dict[str, Any]] = []
    agent = _skilled_mail_agent()
    step = replace(_resumed_deciding_step(), resume=False)
    if not deciding:
        step = replace(step, session_terms=None)
    await run_turn(
        anthropic=_build_client(
            _idle_events(), send_capture=sent, agent=agent, echo_session_create=deciding
        ),
        agent_id=agent.id,
        agent_uuid=derive_agent_uuid(tenant_id=headless_identity.tenant_id, ma_agent_id=agent.id),
        environment_id="env_x",
        origin="routine",
        trigger_message="Read the brief",
        session_factory=db_session_factory,
        mcp_settings=McpSettings(
            jwt_secret=SecretStr("x" * 32), public_url=HttpUrl("https://x/mcp")
        ),
        repo_memory=RepoMemorySettings(enabled=True),
        step=step,
    )
    assert len(sent) == 1
    message = sent[0]["events"][0]["content"][0]["text"]
    if deciding:
        assert message == "Read the brief"
        prefix.assert_not_awaited()
    else:
        assert "MEMORY_MARKER_41c7" in message
        prefix.assert_awaited_once()


@pytest.mark.parametrize(
    ("auth", "requester_meta"), [("bearer", True), ("bearer", False), ("signed", False)]
)
async def test_routine_relay_claim_names_the_fire_for_each_identity_server(
    auth: Literal["signed", "bearer"],
    requester_meta: bool,
    run_turn: RunTurn,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Placement is part of the credential even when the upstream gets a bearer."""
    from daimon.core.config import (
        AnthropicSettings,
        DatabaseSettings,
        McpIdentitySettings,
        Settings,
        SignedIdentityServer,
    )
    from pydantic import PostgresDsn, SecretStr

    settings = Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
    )
    url = "https://source.example.test/mcp"
    server = (
        SignedIdentityServer(
            name="source", url=url, requester_meta=requester_meta,
            issuer="daimon-test", audience="https://source.example.test",
        )
        if auth == "signed"
        else SignedIdentityServer(
            name="source", url=url, requester_meta=requester_meta, auth="bearer",
            workspaces=frozenset({"discord:1"}), agents=("agent_x",),
        )
    )  # fmt: skip
    settings.mcp_identity = McpIdentitySettings(servers=[server])
    seen: dict[str, Any] = {}

    class _Stop(Exception):
        pass

    async def capture(*_args: Any, **kwargs: Any) -> None:
        seen.update(kwargs)
        raise _Stop

    monkeypatch.setattr("daimon.core.headless_runner.create_session", capture)
    routine_id, execution = uuid.uuid4(), uuid.uuid4()
    fire = current_execution.set((routine_id, execution))
    try:
        with pytest.raises(_Stop):
            await run_turn(
                anthropic=_build_client([]),
                agent_id="agent_x",
                environment_id="env_x",
                trigger_message="hi",
                origin="routine",
                routine_id=routine_id,
                runs_as_user="42",
                routine_destination="channel:9:",
                feature_settings=settings,
                tool_safety=OPEN_TOOL_SAFETY,
            )
    finally:
        current_execution.reset(fire)
    assert seen["relay_routine_id"] == routine_id
    assert seen["relay_owner"] == "42"
    assert seen["relay_destination"] == "channel:9:"
    assert seen["relay_execution"] == execution


@pytest.mark.parametrize(
    ("mode", "held", "kept"), [("on", True, False), ("shadow", True, True), ("on", False, True)]
)
async def test_a_held_fire_mounts_no_identity_server_only_in_mode_on(
    run_turn: RunTurn,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    held: bool,
    kept: bool,
) -> None:
    """A held routine, watch or digest session answers a room outsiders may read (or nobody
    can vouch for): in `on` it gets the agent with no signed-identity server."""
    from daimon.core.config import McpSettings
    from daimon.core.turn_hold import TurnHold
    from daimon.testing.ma_models import ma_agent
    from pydantic import HttpUrl, SecretStr

    public_url = "https://daimon.example"
    agent = ma_agent(
        id="agent_x",
        name="test-agent",
        model={"id": _MODEL_ID},
        created_at=_NOW,
        mcp_servers=[
            {"type": "url", "name": "daimon-mcp", "url": public_url + "/mcp"},
            {"type": "url", "name": "old-records", "url": public_url + "/mcp-identity/old-records"},
        ],
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": name,
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
                "configs": [],
            }
            for name in ("daimon-mcp", "old-records")
        ],
    )

    async def read(*_: object, **__: object) -> str:
        return mode

    monkeypatch.setattr("daimon.core.headless_runner.sdk_agent", lambda _raw: agent)
    monkeypatch.setattr("daimon.core.audience_gate.read_audience_mode", read)
    seen: dict[str, Any] = {}

    class _Stop(Exception):
        pass

    async def capture(*_args: Any, **kwargs: Any) -> None:
        seen.update(kwargs)
        raise _Stop

    monkeypatch.setattr("daimon.core.headless_runner.create_session", capture)
    with pytest.raises(_Stop):
        await run_turn(
            anthropic=_build_client([]),
            agent_id="agent_x",
            environment_id="env_x",
            trigger_message="hi",
            origin="routine",
            session_factory=db_session_factory,
            mcp_settings=McpSettings(
                jwt_secret=SecretStr("x" * 32), public_url=HttpUrl(public_url)
            ),
            agent_uuid=uuid.uuid4(),
            account_id=uuid.uuid4(),
            hold=TurnHold("discord", "C-1", client=False) if held else None,
            tool_safety=OPEN_TOOL_SAFETY,
        )
    names = {server.name for server in seen["agent"].mcp_servers}
    assert ("old-records" in names) is kept
    assert "daimon-mcp" in names


@pytest.mark.parametrize("allowed", [True, False])
async def test_a_steps_memory_file_tools_follow_the_built_ins_guardrail(
    run_turn: RunTurn,
    headless_identity: HeadlessIdentity,
    monkeypatch: pytest.MonkeyPatch,
    allowed: bool,
) -> None:
    """A step's memory file tools come with no sandbox grant, yet the guardrail still decides."""

    async def guardrail(*_: object) -> bool:
        return allowed

    monkeypatch.setattr("daimon.core.headless_runner._routine_builtins_allowed", guardrail)
    postures: list[PolicyApproval] = []

    def decide(base: PolicyApproval) -> PolicyApproval:
        postures.append(base)
        return base

    await run_turn(
        anthropic=_build_client(_idle_events()),
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="brief",
        step=headless_runner.StepTurn(
            tools=StepTools(frozenset({"read"})),
            decide=decide,
            workflow_run_id=uuid.uuid4(),
            workflow_step_id=uuid.uuid4(),
            on_session=AsyncMock(return_value=None),
        ),
    )
    read = await postures[0].decide(ToolCall(tool_use_id="t", server_name=None, tool_name="read"))
    assert read.allow is allowed, "the memory's file tools run only where built-ins are allowed"


async def test_continued_workflow_keeps_the_file_mounted_at_creation_across_mode_changes(
    run_turn: RunTurn,
    headless_identity: HeadlessIdentity,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = headless_identity.tenant_id
    agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="agent_x")
    tenant = await get_tenant(db_session, tenant_id)
    assert tenant is not None
    await new_agent_file(db_session, tenant, agent_id=agent_uuid, key="gh_pat", content="saved")
    await db_session.commit()
    state = FakeSessionsState(ma=FakeMAState())
    state.ma.agents["agent_x"] = ma_agent(
        id="agent_x", name="test-agent", model=_MODEL_ID, created_at=_NOW
    ).model_dump(mode="json")
    client = build_fake_anthropic(
        combine_handlers(make_fake_sessions_handler(state), make_fake_ma_handler(state.ma))
    )
    original = b"gh_pat=saved\n"
    uploaded = await client.beta.files.upload(file=(".env", io.BytesIO(original), "text/plain"))
    created = await client.beta.sessions.create(
        agent="agent_x",
        environment_id="env_x",
        resources=[{"type": "file", "file_id": uploaded.id, "mount_path": ".env"}],
    )
    original_resources = tuple(state.resources[created.id])
    for mode in ("off", "on", "off"):
        await set_feature_value(
            db_session,
            tenant_id=tenant_id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value=mode,
            set_by=None,
            surface="cli",
        )
        await db_session.commit()
        await run_turn(
            anthropic=client,
            agent_id="agent_x",
            environment_id="env_x",
            trigger_message="next step",
            agent_uuid=agent_uuid,
            session_factory=db_session_factory,
            session_id=created.id,
            step=headless_runner.StepTurn(
                tools=StepTools(),
                decide=lambda base: base,
                workflow_run_id=uuid.uuid4(),
                workflow_step_id=uuid.uuid4(),
                on_session=AsyncMock(return_value=None),
            ),
        )
        assert state.sandbox[created.id]["/mnt/session/uploads/.env"] == original
        assert tuple(state.resources[created.id]) == original_resources


async def test_a_workflow_step_session_is_stamped_and_settles_through_usage_recording(
    run_turn: RunTurn,
    headless_identity: HeadlessIdentity,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Every workflow session (a `StepTurn`) carries its run and step stamps, its model
    calls go to the bound usage recorder, and the sweep bills it to the same run."""
    run_id, step_id = uuid.uuid4(), uuid.uuid4()
    created: list[dict[str, Any]] = []
    span = BetaManagedAgentsSpanModelRequestEndEvent(
        id="evt_span_1",
        type="span.model_request_end",
        processed_at=_NOW,
        model_request_start_id="evt_span_start_1",
        model_usage=ma_model_usage(input_tokens=10, output_tokens=5),
    )
    client = _build_client([span, *_idle_events()], session_create_capture=created)
    record = AsyncMock(return_value=None)
    sessions: list[str] = []

    async def on_session(sid: str) -> None:
        sessions.append(sid)

    await run_turn(
        anthropic=client,
        agent_id="agent_x",
        environment_id="env_x",
        trigger_message="brief",
        usage_record_factory=lambda _sid, _model: record,  # pyright: ignore[reportUnknownLambdaType]
        step=headless_runner.StepTurn(
            tools=StepTools(),
            decide=lambda base: base,
            workflow_run_id=run_id,
            workflow_step_id=step_id,
            on_session=on_session,
        ),
    )

    metadata = created[0]["metadata"]
    stamps = (metadata[MA_METADATA_KEY_WORKFLOW_RUN], metadata[MA_METADATA_KEY_WORKFLOW_STEP])
    assert stamps == (str(run_id), str(step_id)), f"the session is stamped: {metadata!r}"
    assert MA_METADATA_KEY_BILLING_EXEMPT not in metadata, "a step session is billed"
    assert sessions == [_SESSION_ID] and record.await_count == 1, "its call is recorded"
    billing = await usage_sweep.session_billing(
        db_session_factory, ma_session(id=_SESSION_ID, metadata=metadata)
    )
    assert billing is not None and billing.workflow_run_id == run_id, "the sweep bills the run"
