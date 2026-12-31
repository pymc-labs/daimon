"""Tests for the scoped agent-chat primitives and bounded ``ask`` tool.

Covers:
1. Narrowing: with a derived-UUID agent_id claim, tools/list returns ONLY the
   agent-chat tools and excludes admin/CRUD tools like list_agents.
2. Round-trip: start_turn returns a handle; get_session reports running→idle;
   list_events exposes the transcript, while ask folds the same flow.
3. Isolation: a handle whose session agent is not the caller's agent — whether
   cross-tenant or a same-tenant sibling (WR-03) — raises
   ToolError("conversation not found"); list_sessions is scoped to the caller's agent.
4. Confused-deputy: no tool accepts an agent_id parameter (identity is read
   server-side from the verified claim).
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import re
import uuid
from dataclasses import replace
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsModelConfig, FileMetadata
from anthropic.types.beta.sessions import (
    BetaManagedAgentsSpanModelRequestEndEvent,
    BetaManagedAgentsSpanModelUsage,
    BetaManagedAgentsTextBlock,
    BetaManagedAgentsUserMessageEvent,
)
from cryptography.fernet import Fernet
from daimon.adapters.mcp.auth.resolver import AuthIdentity, Role
from daimon.adapters.mcp.hosted_artifacts import ChartUrl, HostedChartDelivery
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.search_transform import AgentChatAwareBM25SearchTransform
from daimon.adapters.mcp.tools import _provider_chat, agent_chat, hub
from daimon.adapters.mcp.tools._session_access import hub_session_access
from daimon.adapters.mcp.tools.agent_chat import (
    AskResult,
    _archive_my_session_impl,
    _ask_impl,
    _ask_tool_result,
    _await_turn_impl,
    _cancel_turn_impl,
    _continue_turn_impl,
    _deliver_turn_charts_impl,
    _describe_agent_impl,
    _get_session_impl,
    _get_turn_cost_impl,
    _list_events_impl,
    _list_sessions_impl,
    _start_turn_impl,
    register_agent_chat_tools,
)
from daimon.adapters.mcp.tools.sessions import SessionEventOut
from daimon.core import agent_chat_turns as chats
from daimon.core import bundle_handle
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.agent_chat_turns import OPERATOR, OPERATOR_PLATFORM, conversation_of
from daimon.core.authz import Subject
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    GithubAppSettings,
    Settings,
)
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_ACCOUNT,
    MA_METADATA_KEY_BILLING_EXEMPT,
    MA_METADATA_KEY_BUDGET_CHANNEL,
    MA_METADATA_KEY_CHANNEL,
    MA_METADATA_KEY_ISOLATED,
    MA_METADATA_KEY_SEALED,
)
from daimon.core.features.model_input import DEFAULT_TOOLSET
from daimon.core.features.session_identity import DEFAULT_IDENTITY
from daimon.core.features.snapshot import CACHE
from daimon.core.features.tool_gate import gated_tools
from daimon.core.features.toolset import place_session
from daimon.core.github_app_session import prepare_app_access as mint_app_access
from daimon.core.github_credentials import build_multifernet
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.model_presets import OPUS, OPUS_FAST
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import create_owned_agent
from daimon.core.outside_access import KEEP_GITHUB
from daimon.core.pricing import AGENT_WEB_SEARCH_USD, MODEL_PRICING, UsageTokens, cost_of
from daimon.core.scope import ChannelScopeRef, DeploymentDefault, ResolvedConfig
from daimon.core.stores import (
    agent_backends,
    github_access,
    github_app_installations,
    mux_state,
    usage_events,
)
from daimon.core.stores import agent_chat_conversations as conversations
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_links import save_verified_link
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.security_audit import list_events
from daimon.core.tenant_balance import debit_amount
from daimon.core.tool_safety import OPEN_TOOL_SAFETY
from daimon.core.turn.admission import Admission
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.state import TurnState
from daimon.testing.asgi import call_mcp_tool, mcp_session
from daimon.testing.builders import new_agent_file
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.images import png_bytes
from daimon.testing.ma_models import ma_agent, ma_agent_payload, ma_environment
from daimon.testing.session_outputs import SessionOutputs
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from fastmcp.server.transforms import Visibility
from fastmcp.server.transforms.search.base import serialize_tools_for_output_markdown
from fastmcp.tools import ToolResult
from mcp.types import ImageContent
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.contracts.events import Event, NativeProvenance
from mux.contracts.ids import ChannelRef, ModelRef
from mux.contracts.resources import AgentSpec
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    build_fake_anthropic,
    json_body,
    list_response,
    send_events_response,
    sse_response,
)
from mux.testing.drivers.anthropic.ma_models import (
    EMPTY_CLOUD_CONFIG,
    SessionStatus,
    ma_model_usage,
    ma_session,
)
from pydantic import PostgresDsn, SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.types import ASGIApp

from packages.core.tests.child_thread_support import (
    CHILD_MODEL,
    FANOUT,
    LEAD_MODEL,
    FanoutMA,
    coordinator_session,
    model_calls,
    recorded,
    web_search,
)
from packages.core.tests.test_config import _personal_receiver, _personal_registration_settings

from ..harness import QuietFeed, auth_identity, production_identity_middleware

_BUNDLE_SECRET = "test-bundle-handle-secret"
_TENANT_ID = uuid.uuid4()
_MA_AGENT_ID = "ag_test001"
_AGENT_UUID = derive_agent_uuid(tenant_id=_TENANT_ID, ma_agent_id=_MA_AGENT_ID)
_ENV_ID = "env_test001"
_ENV_NAME = "production"
_ACCOUNT_ID = uuid.uuid4()


@pytest.fixture(autouse=True)
def default_place_toolset(monkeypatch: pytest.MonkeyPatch) -> None:
    """These fakes hold no feature rows: every new session runs the default toolset and identity."""
    monkeypatch.setattr(
        "daimon.adapters.mcp.tools.agent_chat.place_session",
        AsyncMock(return_value=(DEFAULT_TOOLSET, DEFAULT_IDENTITY)),
    )


@pytest.fixture(autouse=True)
def _claude_agents_for_mock_db(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests built on a MagicMock session factory have no backend revisions: their
    agents are on Claude. The provider read itself runs on a real database in the
    chat_ cases below."""
    real = _provider_chat.runs_elsewhere

    async def runs_elsewhere(session_factory: Any, tenant_id: Any, agent_id: Any) -> bool:
        if isinstance(session_factory, MagicMock):
            return False
        return await real(session_factory, tenant_id, agent_id)

    monkeypatch.setattr(_provider_chat, "runs_elsewhere", runs_elsewhere)


@pytest.fixture(autouse=True)
def _default_run_limit_for_mock_db(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests built on a MagicMock session factory have no place settings: their
    worker runs to the built-in 45 minutes, as a run without a workspace does."""
    from daimon.adapters.mcp.tools import _agent_chat_safety
    from daimon.core.turn.ceiling import TURN_CEILING_S

    real = _agent_chat_safety.unattended_ceiling_s

    async def ceiling(session_factory: Any, *args: Any, **kwargs: Any) -> float:
        if isinstance(session_factory, MagicMock):
            return TURN_CEILING_S
        return await real(session_factory, *args, **kwargs)

    monkeypatch.setattr(_agent_chat_safety, "unattended_ceiling_s", ceiling)


@pytest.fixture(autouse=True)
def _open_seal_policy_for_mock_db(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests built on a MagicMock session factory have no policy to load: they
    read as an open tenant. Tests with a real database go through the real
    seal gate (see test_session_seals.py)."""
    from daimon.adapters.mcp.tools import _session_access
    from daimon.adapters.mcp.tools._channel_policy import OPEN_READ_POLICY

    real = _session_access.load_read_policy

    async def load(runtime: Any, auth: Any, **kwargs: Any) -> Any:
        if isinstance(runtime.session_factory, MagicMock):
            return OPEN_READ_POLICY
        return await real(runtime, auth, **kwargs)

    # Headless API-only fixtures have no mapped sessions. Real DB fixtures
    # keep the production mutation fence (mapped retirement is covered by
    # the Postgres handoff regressions).
    from contextlib import asynccontextmanager

    from daimon.adapters.mcp.tools import agent_chat

    real_fence = agent_chat.session_mutation_fence

    @asynccontextmanager
    async def fence(factory, session_id):
        if isinstance(factory, MagicMock):
            yield
        else:
            async with real_fence(factory, session_id):
                yield

    monkeypatch.setattr(agent_chat, "session_mutation_fence", fence)

    # Mock-database fixtures cannot hold a settle request; send without one
    # (the billed send is covered in test_agent_chat_billing.py).
    real_send = agent_chat._send_billed  # pyright: ignore[reportPrivateUsage]

    async def send(runtime: Any, session: Any, message: str, *, scope: Any) -> str:
        if not isinstance(runtime.session_factory, MagicMock):
            return await real_send(runtime, session, message, scope=scope)
        sent = await runtime.client.beta.sessions.events.send(
            session.id,
            events=[{"type": "user.message", "content": [{"type": "text", "text": message}]}],
        )
        return agent_chat._turn_boundary(sent)  # pyright: ignore[reportPrivateUsage]

    monkeypatch.setattr(agent_chat, "_send_billed", send)

    monkeypatch.setattr(_session_access, "load_read_policy", load)


def _runtime(
    client: AsyncAnthropic,
    session_factory: Any = None,
    *,
    environment_name: str | None = None,
) -> McpRuntime:
    settings = MagicMock()
    settings.tool_safety = OPEN_TOOL_SAFETY
    settings.features = {}  # monitoring reads the deployment feature map
    settings.mcp.public_url = None
    settings.mcp.jwt_secret = None
    settings.github.fallback_pat = None
    return McpRuntime(
        session_factory=session_factory or MagicMock(),
        client=client,  # type: ignore[arg-type]
        settings=settings,  # type: ignore[arg-type]
        deployment_default=DeploymentDefault(environment_name=environment_name),
    )


def test_unavailable_membership_asks_the_mcp_caller_to_retry() -> None:
    text = agent_chat._denied_text(
        AdmissionDenied(reason="membership_unavailable"), "Nothing was started."
    )
    assert "Try again in a minute." in text
    assert "Ask an admin" not in text


def test_a_busy_agent_server_asks_the_mcp_caller_to_retry() -> None:
    denied = AdmissionDenied(
        reason="backend_unsupported", cause="provider_busy", provider="selfhosted"
    )
    text = agent_chat._denied_text(denied, "Nothing was sent.")
    assert "agent server is busy" in text and text.endswith("in a minute. Nothing was sent.")


def _auth(agent_id: uuid.UUID | None = _AGENT_UUID) -> AuthIdentity:
    return auth_identity(_ACCOUNT_ID, _TENANT_ID, role=Role.USER, agent_id=agent_id)


def _session_json(
    *,
    session_id: str = "ses_test001",
    agent_id: str = _MA_AGENT_ID,
    status: SessionStatus = "idle",
    account_id: uuid.UUID | None = _ACCOUNT_ID,
    model: BetaManagedAgentsModelConfig | None = None,
) -> dict[str, Any]:
    """A session payload under this module's fixed ids, as MA would serve it.

    Tagged with the account that created it, as ``create_session`` does;
    ``account_id=None`` models an untagged session.
    """
    return ma_session(
        id=session_id,
        agent_id=agent_id,
        environment_id=_ENV_ID,
        status=status,
        model=model,
        metadata=None
        if account_id is None
        else {"daimon_agent_chat": "true", MA_METADATA_KEY_ACCOUNT: str(account_id)},
    ).model_dump(mode="json")


def _make_idle_event(*, stop_reason_type: str = "end_turn") -> dict[str, Any]:
    """Build a session.status_idle event payload."""
    return {
        "id": "sevt_idle_001",
        "type": "session.status_idle",
        "stop_reason": {
            "type": stop_reason_type,
            "event_ids": [],
        },
    }


def _make_agent_message_event(text: str) -> dict[str, Any]:
    """Build an agent.message event payload with text content."""
    return {
        "id": "sevt_msg_001",
        "type": "agent.message",
        "content": [{"type": "text", "text": text}],
    }


def _timed_event(
    event_id: str,
    event_type: str,
    processed_at: dt.datetime,
    *,
    text: str | None = None,
) -> SessionEventOut:
    content = [{"type": "text", "text": text}] if text is not None else []
    return SessionEventOut(
        id=event_id,
        type=event_type,
        content=content,
        processed_at=processed_at.isoformat().replace("+00:00", "Z"),
    )


def _make_thread_idle_event(*, stop_reason_type: str = "end_turn") -> dict[str, Any]:
    """Build a ``session.thread_status_idle`` event — the variant the pinned SDK's
    ``BetaManagedAgentsSessionEvent`` union does NOT model, which broke list_events
    output validation on every completed turn in prod.
    """
    return {
        "id": "sevt_thread_idle_001",
        "content": None,
        "type": "session.thread_status_idle",
        "processed_at": "2026-07-01T13:32:27.914598Z",
        "agent_name": "test-agent",
        "session_thread_id": "sthr_test001",
        "stop_reason": {"type": stop_reason_type},
    }


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


async def _tools_list_via_http(app: ASGIApp, token: str) -> list[str]:
    """Initialize an MCP HTTP session and call tools/list; return tool names."""
    result = await mcp_session(app, token=token, method="tools/list")
    tools_payload = result.get("result", result)
    return [t["name"] for t in tools_payload.get("tools", [])]  # type: ignore[union-attr]


# ---------------------------------------------------------------------------
# Test 1: Narrowing — agent_id-claim tools/list returns only agent-chat tools
# ---------------------------------------------------------------------------


async def test_narrowing_agent_id_claim_returns_only_agent_chat_tools(sessionmaker) -> None:
    """With an agent_id-claim token, tools/list returns only agent-chat tools.

    Verifies that admin/CRUD tools are excluded from the visible set and that only
    describe_agent, start_turn, continue_turn, get_reply are returned.
    This tests the Visibility(False, tags={"agent-chat"}) baseline + narrowing from Plan 02.
    """
    token = "test-agent-token"
    token_claims: dict[str, str] = {
        "sub": str(uuid.uuid4()),
        "tenant_id": str(_TENANT_ID),
        "role": "user",
        "agent_id": str(_AGENT_UUID),
        "client_id": "test",
    }

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response([]))
    client = build_fake_anthropic(router.dispatch)
    mock_sessionmaker = sessionmaker

    mcp = FastMCP(
        name="narrowing-test",
        auth=StaticTokenVerifier(tokens={token: token_claims}),
    )
    mcp.add_middleware(production_identity_middleware(mock_sessionmaker))
    # Baselines: hide admin and agent-chat by default
    mcp.add_transform(Visibility(False, tags={"admin"}))
    mcp.add_transform(Visibility(False, tags={"agent-chat"}))

    runtime = _runtime(client, session_factory=mock_sessionmaker)
    register_agent_chat_tools(mcp, runtime, billing_config=None)

    # Add a representative admin tool to verify it remains hidden
    @mcp.tool(tags={"admin"})  # pyright: ignore[reportArgumentType]
    async def list_agents_admin() -> str:  # pyright: ignore[reportUnusedFunction]
        return "admin"

    tool_names = await _tools_list_via_http(mcp.http_app(), token)

    expected = {
        "ask",
        "await_turn",
        "describe_agent",
        "list_my_sessions",
        "start_turn",
        "continue_turn",
        "deliver_turn_charts",
        "get_my_session",
        "list_events",
        "archive_my_session",
        "cancel_turn",
        "get_turn_cost",
    }
    assert set(tool_names) == expected, (
        f"agent_id-claim token should see ONLY the agent-chat tools; got: {sorted(tool_names)}"
    )
    assert "list_agents_admin" not in tool_names, (
        "admin tool must not be visible to an agent_id-claim token"
    )


# ---------------------------------------------------------------------------
# Test 1b: Narrowing survives the BM25 search transform (issue #181)
# ---------------------------------------------------------------------------


def _full_stack_mcp(token: str, claims: dict[str, str], sessionmaker) -> FastMCP:
    """Assemble the prod transform stack: both Visibility baselines + the
    agent-chat-aware BM25 search transform + IdentityMiddleware narrowing.

    Mirrors server.py so the test exercises the same listing pipeline that
    returned an empty tools/list in prod (#181). The stock BM25SearchTransform
    collapses the listing to search_tools/call_tool, which the per-agent
    match_all disable then hides — the subclass must yield to the narrowing.
    """
    mock_sessionmaker = sessionmaker
    mcp = FastMCP(name="full-stack-181", auth=StaticTokenVerifier(tokens={token: claims}))
    mcp.add_middleware(production_identity_middleware(mock_sessionmaker))
    mcp.add_transform(Visibility(False, tags={"admin"}))
    mcp.add_transform(Visibility(False, tags={"agent-chat"}))
    mcp.add_transform(
        AgentChatAwareBM25SearchTransform(
            max_results=5,
            always_visible=["list_credentials"],
            search_result_serializer=serialize_tools_for_output_markdown,
        )
    )

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response([]))
    runtime = _runtime(build_fake_anthropic(router.dispatch), session_factory=mock_sessionmaker)
    register_agent_chat_tools(mcp, runtime, billing_config=None)

    @mcp.tool(tags={"admin"})  # pyright: ignore[reportArgumentType]
    async def list_agents_admin() -> str:  # pyright: ignore[reportUnusedFunction]
        return "admin"

    return mcp


async def test_narrowing_lists_agent_chat_tools_through_bm25_search_transform(sessionmaker) -> None:
    """A narrowed agent token's tools/list returns exactly the agent-chat tools
    even with the BM25 search transform in the stack (issue #181).

    The stock BM25SearchTransform collapses the listing to synthetic
    search_tools/call_tool, which the per-agent match_all disable then hides,
    yielding the empty `{"tools": []}` seen in prod. The agent-chat-aware
    subclass yields to the narrowing so the agent-chat tools list directly.
    """
    token = "narrowed-agent-token"
    claims: dict[str, str] = {
        "sub": str(uuid.uuid4()),
        "tenant_id": str(_TENANT_ID),
        "role": "user",
        "agent_id": str(_AGENT_UUID),
        "client_id": "test",
    }

    tool_names = await _tools_list_via_http(
        _full_stack_mcp(token, claims, sessionmaker).http_app(), token
    )

    expected = {
        "ask",
        "await_turn",
        "describe_agent",
        "list_my_sessions",
        "start_turn",
        "continue_turn",
        "deliver_turn_charts",
        "get_my_session",
        "list_events",
        "archive_my_session",
        "cancel_turn",
        "get_turn_cost",
    }
    assert set(tool_names) == expected, (
        "narrowed agent token must list exactly the agent-chat tools through the "
        f"BM25 transform; got: {sorted(tool_names)}"
    )


async def test_non_narrowed_token_still_gets_bm25_search_surface(sessionmaker) -> None:
    """A non-narrowed (no agent_id) token still gets the collapsed search surface.

    Guards against the fix over-reaching: only per-agent sessions bypass the
    search collapse; the admin/user surface keeps its search_tools/call_tool
    discovery interface.
    """
    token = "admin-token"
    claims: dict[str, str] = {
        "sub": str(uuid.uuid4()),
        "tenant_id": str(_TENANT_ID),
        "role": "admin",
        "client_id": "test",
    }

    tool_names = await _tools_list_via_http(
        _full_stack_mcp(token, claims, sessionmaker).http_app(), token
    )

    assert set(tool_names) == {"search_tools", "call_tool"}, (
        "non-narrowed token should get the BM25 search/call surface, not a full "
        f"tool listing; got: {sorted(tool_names)}"
    )


# ---------------------------------------------------------------------------
# Test 2: Start/poll — start_turn creates session, get_reply returns running→done
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("linked", [False, True])
async def test_start_turn_mints_baseline_app_token_with_or_without_personal_link(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    linked: bool,
) -> None:
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, id=_TENANT_ID, workspace_id="app-start-turn")
        account = await make_account(session, tenant=tenant, id=_ACCOUNT_ID)
        # Granting a server-wide repo is a server admin's.
        await set_role(session, account.id, Role.ADMIN)
        await session.execute(
            text(
                "INSERT INTO tenant_github_repos "
                "(tenant_id, repo_id, owner_id, installation_id, repo_full_name, "
                "max_access, authorized_by_github_user_id, status, version) "
                "VALUES (:tenant_id, 101, 55, 77, 'example/repo', 'read', 17, 'active', 1)"
            ),
            {"tenant_id": tenant.id},
        )
        await session.flush()
        await github_app_installations.upsert_github_app(
            session,
            installation_id=77,
            account_id=55,
            account_login="example",
            account_type="Organization",
            repository_selection="selected",
            suspended_at=None,
        )
        await github_access.stage_grant(
            session,
            tenant_id=tenant.id,
            agent_id=_AGENT_UUID,
            repo_id=101,
            baseline_access="read",
            ceiling_access="read",
            granted_by_account_id=_ACCOUNT_ID,
        )
        if linked:
            await make_platform_principal(
                session, platform="discord", external_id="person", tenant=tenant, account=account
            )
            await save_verified_link(
                session,
                intent_account_id=account.id,
                platform="discord",
                platform_user_id="person",
                github_user_id=17,
                login="linked-person",
                access_token="test-access",
                refresh_token="test-refresh",
                expires_in=86400,
                refresh_expires_in=172800,
                fernet=fernet,
            )

    minted: list[dict[str, Any]] = []

    def github_handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/app/installations/77/access_tokens"
        assert request.headers["Authorization"] == "Bearer app-jwt"
        minted.append(json.loads(request.content))
        return httpx.Response(201, json={"token": "ghs_start_turn"})

    async def prepare_with_mock_github(*args: Any, **kwargs: Any) -> Any:
        assert kwargs["config"] == app_settings
        async with httpx.AsyncClient(transport=httpx.MockTransport(github_handler)) as github:
            return await mint_app_access(args[0], github, **kwargs)

    app_settings = GithubAppSettings(
        app_id="123",
        private_key=SecretStr("unused"),
        client_id="client",
        client_secret=SecretStr("secret"),
    )
    monkeypatch.setattr("daimon.core.github_app_session.build_app_jwt", lambda *_a, **_k: "app-jwt")
    monkeypatch.setattr("daimon.core.sessions.prepare_app_access", prepare_with_mock_github)
    monkeypatch.setattr(
        "daimon.core.sessions.create_session_vault", AsyncMock(return_value="vlt_start_turn")
    )
    monkeypatch.setattr("daimon.core.sessions.add_app_credentials", AsyncMock())

    router = _agent_and_env_router()
    # Minting counts the session vault's existing credentials against the budget.
    router.add(
        "GET",
        r"/v1/vaults/vlt_start_turn/credentials",
        lambda _r, _m: httpx.Response(200, json={"data": [], "next_page": None}),
    )
    router.add(
        "POST",
        r"/v1/sessions",
        lambda _r, _m: httpx.Response(200, json=_session_json(session_id="ses_app_start")),
    )
    router.add(
        "POST",
        r"/v1/sessions/([^/]+)/events",
        lambda _r, _m: send_events_response(
            data=[
                BetaManagedAgentsUserMessageEvent(
                    id="sevt_app_start",
                    content=[BetaManagedAgentsTextBlock(type="text", text="hi")],
                    type="user.message",
                    processed_at=None,
                ).model_dump(mode="json")
            ]
        ),
    )
    runtime = _runtime(
        build_fake_anthropic(router.dispatch),
        session_factory=db_session_factory,
        environment_name=_ENV_NAME,
    )
    runtime.settings.github_app = app_settings
    runtime = replace(runtime, fernet=fernet)
    result = await _start_turn_impl(runtime, _auth(), "hi")

    assert result["handle"] == "ses_app_start"
    assert minted == [
        {
            "repository_ids": [101],
            "permissions": {
                "metadata": "read",
                "contents": "read",
                "issues": "read",
                "pull_requests": "read",
            },
        }
    ]


async def test_start_turn_then_poll_get_session_and_read_transcript(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """start_turn creates an MA session and returns a handle; get_reply transitions
    running→done with the reduced text from the fake MA events.

    Fake MA flow:
    - GET /v1/agents → the tenant's agent (for _resolve_ma_agent)
    - GET /v1/environments → env list (find_environment_by_daimon_tag)
    - POST /v1/sessions → creates session ses_test001 (status=running)
    - POST /v1/sessions/ses_test001/events → send first user.message
    - GET /v1/sessions/ses_test001 → 1st poll: running; 2nd poll: idle
    - GET /v1/sessions/ses_test001/events → [agent.message, session.status_idle]

    No tenant-scope config row is seeded — the environment_name is resolved
    through ``runtime.deployment_default`` via the real ``resolve()`` cascade
    against Postgres (``db_session_factory``). ``create_session`` is patched
    to avoid its own real-DB writes — the transport-level fake MA handles all
    HTTP interactions.
    """
    from daimon.core.turn_origin import current_origin_id

    call_count: dict[str, int] = {"retrieve": 0}

    def on_session_retrieve(req: httpx.Request, m: re.Match[str]) -> httpx.Response:
        call_count["retrieve"] += 1
        status = "running" if call_count["retrieve"] == 1 else "idle"
        return httpx.Response(200, json=_session_json(status=status))

    env_payload = {
        "id": _ENV_ID,
        "type": "environment",
        "name": _ENV_NAME,
        "config": EMPTY_CLOUD_CONFIG.model_dump(mode="json"),
        "description": "",
        "metadata": {
            "daimon_tenant": str(_TENANT_ID),
            "daimon_name": _ENV_NAME,
        },
        "created_at": "2026-06-23T00:00:00Z",
        "updated_at": "2026-06-23T00:00:00Z",
    }

    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda _r, _m: list_response(
            [ma_agent_payload(id=_MA_AGENT_ID, name="test-agent", tenant_id=_TENANT_ID)]
        ),
    )
    router.add(
        "GET",
        r"/v1/environments",
        lambda _r, _m: list_response([env_payload]),
    )
    router.add("GET", r"/v1/sessions/([^/]+)", on_session_retrieve)

    def send(_request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        assert current_origin_id.get() is None, "agent chat sends without a platform origin"
        return send_events_response(
            data=[
                BetaManagedAgentsUserMessageEvent(
                    id="sevt_start_boundary",
                    content=[BetaManagedAgentsTextBlock(type="text", text="Say hello")],
                    type="user.message",
                    processed_at=dt.datetime(2026, 6, 23, 0, 0, tzinfo=dt.UTC),
                ).model_dump(mode="json")
            ]
        )

    router.add("POST", r"/v1/sessions/([^/]+)/events", send)
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)/events",
        lambda _r, _m: httpx.Response(
            200,
            json={
                "data": [
                    _make_agent_message_event("Hello from agent"),
                    _make_idle_event(stop_reason_type="end_turn"),
                ],
                "next_page": None,
            },
        ),
    )
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)
    auth = _auth()

    # Build a fake session returned by the patched create_session
    fake_session = ma_session(
        id="ses_test001", agent_id=_MA_AGENT_ID, environment_id=_ENV_ID, status="running"
    )

    with patch(
        "daimon.adapters.mcp.tools.agent_chat.create_session",
        new=AsyncMock(return_value=fake_session),
    ):
        start_result = await _start_turn_impl(runtime, auth, "Say hello")

    assert "handle" in start_result, "start_turn should return a handle dict"
    handle: str = start_result["handle"]
    assert handle == "ses_test001", "handle should be the MA session id"

    # First poll via get_session: session is running.
    running = await _get_session_impl(runtime, auth, handle)
    assert running.status == "running", "first get_session should report running"

    # Second poll: session is idle.
    done = await _get_session_impl(runtime, auth, handle)
    assert done.status == "idle", "second get_session should report idle once finished"

    # Read the reply from the transcript (primitives-only: caller folds events).
    events_page = await _list_events_impl(runtime, auth, handle, None, None, "asc")
    texts = [
        block["text"]
        for ev in events_page.items
        if ev.type == "agent.message"
        for block in (ev.content or [])
        if block.get("type") == "text"
    ]
    assert "Hello from agent" in texts, (
        f"agent.message text should be readable from list_events; got {texts!r}"
    )


async def test_list_events_never_returns_a_turn_origin_id() -> None:
    """get_events on a session reads its history; the origin id in its prompt and tool
    calls proves a call comes from that turn and must not be handed to another."""
    origin_id = "0b1c2d3e-4f50-4a6b-8c7d-9e0f1a2b3c4d"
    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda _r, _m: list_response(
            [ma_agent_payload(id=_MA_AGENT_ID, name="test-agent", tenant_id=_TENANT_ID)]
        ),
    )
    router.add(
        "GET", r"/v1/sessions/([^/]+)", lambda _r, _m: httpx.Response(200, json=_session_json())
    )
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)/events",
        lambda _r, _m: httpx.Response(
            200,
            json={
                "data": [
                    {
                        "id": "sevt_u",
                        "type": "user.message",
                        "content": [
                            {
                                "type": "text",
                                "text": '<turn_controls>\n{"origin_context_id": '
                                f'"{origin_id}"}}\n</turn_controls>\nhello',
                            }
                        ],
                    },
                    {
                        "id": "sevt_t",
                        "type": "agent.mcp_tool_use",
                        "name": "microsoft_get",
                        "input": {"origin_context_id": origin_id},
                    },
                ],
                "next_page": None,
            },
        ),
    )
    runtime = _runtime(build_fake_anthropic(router.dispatch))

    page = await _list_events_impl(runtime, _auth(), "ses_test001", None, None, "asc")

    shown = page.model_dump_json()
    assert origin_id not in shown and "hello" in shown


def _started(
    handle: str, *, at: dt.datetime = dt.datetime(2026, 6, 23, 0, 0, tzinfo=dt.UTC)
) -> dict[str, str]:
    """The three-key shape start_turn/continue_turn return: handle plus turn boundary."""
    return {"handle": handle, "turn_event_id": "sevt_boundary", "turn_started_at": at.isoformat()}


async def test_ask_delivers_embedded_charts_without_artifact_settings() -> None:
    runtime = MagicMock()
    runtime.settings.artifacts = None
    runtime.artifact_store = None
    auth = _auth()
    running = MagicMock(status="running")
    idle = MagicMock(status="idle")
    events = MagicMock(
        items=[
            MagicMock(
                type="agent.message",
                content=[{"type": "text", "text": "Final answer"}],
            )
        ],
        next_page=None,
    )
    image = ImageContent(type="image", data="cG5n", mime_type="image/png")
    turn_started_at = dt.datetime(2026, 8, 25, 12, 0, tzinfo=dt.UTC)

    with (
        patch(
            "daimon.adapters.mcp.tools.agent_chat._start_turn_impl",
            new=AsyncMock(return_value=_started("ses_ask001", at=turn_started_at)),
        ),
        patch(
            "daimon.adapters.mcp.tools.agent_chat._get_session_impl",
            new=AsyncMock(side_effect=[running, idle]),
        ),
        patch(
            "daimon.adapters.mcp.tools.agent_chat._list_events_impl",
            new=AsyncMock(return_value=events),
        ),
        patch(
            "daimon.adapters.mcp.tools.agent_chat.deliver_hosted_charts",
            new=AsyncMock(
                return_value=HostedChartDelivery(
                    message="Final answer",
                    image_blocks=(image,),
                )
            ),
        ) as deliver,
    ):
        result = await _ask_impl(
            runtime,
            auth,
            "Question",
            feed=QuietFeed(),  # type: ignore[arg-type]
            clock=lambda: 0.0,
            now=lambda: turn_started_at,
        )

    assert result == AskResult(
        handle="ses_ask001",
        message="Final answer",
        turn_began=result.turn_began,
        image_blocks=(image,),
    )
    deliver.assert_awaited_once_with(
        runtime.client,
        settings=None,
        tenant_id=str(auth.tenant_id),
        account_id=str(auth.account_id),
        session_id="ses_ask001",
        turn_started_at=turn_started_at,
        message="Final answer",
        store=None,
    )


async def test_ask_timeout_preserves_the_resumable_handle(db_session, db_engine) -> None:
    runtime = MagicMock()
    runtime.settings.artifacts = None
    runtime.artifact_store = None
    from dataclasses import replace

    from daimon.core.stores.turn_outcomes import list_for_tenant
    from daimon.core.turn.outcomes import drain_outcomes
    from daimon.core.turn.termination import TerminationReason
    from daimon.testing.factories import make_tenant
    from sqlalchemy.ext.asyncio import async_sessionmaker

    tenant = await make_tenant(db_session)
    await db_session.commit()
    runtime.session_factory = async_sessionmaker(db_engine)
    auth = replace(_auth(), tenant_id=tenant.id)
    elapsed = 0.0

    async def advance(seconds: float) -> None:
        nonlocal elapsed
        elapsed += seconds

    with (
        patch(
            "daimon.adapters.mcp.tools.agent_chat._start_turn_impl",
            new=AsyncMock(return_value=_started("ses_slow001")),
        ),
        patch(
            "daimon.adapters.mcp.tools.agent_chat._get_session_impl",
            new=AsyncMock(return_value=MagicMock(status="running")),
        ) as get_session,
        patch(
            "daimon.adapters.mcp.tools.agent_chat._list_events_impl",
            new=AsyncMock(),
        ) as list_events,
        pytest.raises(ToolError, match=r"120 seconds.*ses_slow001"),
    ):
        await _ask_impl(
            runtime,
            auth,
            "Slow question",
            timeout_seconds=120.0,
            clock=lambda: elapsed,
            feed=QuietFeed(lambda: advance(60.0)),  # type: ignore[arg-type]
        )

    assert get_session.await_count == 3
    list_events.assert_not_awaited()

    await drain_outcomes()
    async with runtime.session_factory() as session:
        rows = await list_for_tenant(session, tenant.id)
    assert len(rows) == 1
    assert rows[0].reason == TerminationReason.CEILING
    assert rows[0].session_id == "ses_slow001"


async def test_ask_surfaces_terminal_non_idle_status_without_waiting(db_session, db_engine) -> None:
    runtime = MagicMock()
    from dataclasses import replace

    from daimon.core.stores.turn_outcomes import list_for_tenant
    from daimon.core.turn.outcomes import drain_outcomes
    from daimon.core.turn.termination import TerminationReason
    from daimon.testing.factories import make_tenant
    from sqlalchemy.ext.asyncio import async_sessionmaker

    tenant = await make_tenant(db_session)
    await db_session.commit()
    runtime.session_factory = async_sessionmaker(db_engine)
    auth = replace(_auth(), tenant_id=tenant.id)
    feed = QuietFeed()

    with (
        patch(
            "daimon.adapters.mcp.tools.agent_chat._start_turn_impl",
            new=AsyncMock(return_value=_started("ses_terminated001")),
        ),
        patch(
            "daimon.adapters.mcp.tools.agent_chat._get_session_impl",
            new=AsyncMock(return_value=MagicMock(status="terminated")),
        ),
        patch(
            "daimon.adapters.mcp.tools.agent_chat._list_events_impl",
            new=AsyncMock(),
        ) as list_events,
        pytest.raises(ToolError, match=r"final status 'terminated'.*ses_terminated001"),
    ):
        await _ask_impl(runtime, auth, "Question", feed=feed)  # type: ignore[arg-type]

    assert feed.waits == 0
    list_events.assert_not_awaited()

    await drain_outcomes()
    async with runtime.session_factory() as session:
        rows = await list_for_tenant(session, tenant.id)
    assert len(rows) == 1
    assert rows[0].reason == TerminationReason.SESSION_TERMINATED
    assert rows[0].session_id == "ses_terminated001"


_REFUSAL_IDLE = {
    "id": "sevt_idle",
    "type": "session.status_idle",
    "stop_details": {"type": "refusal", "category": "cyber"},
}
_PLAIN_IDLE = {"id": "sevt_idle", "type": "session.status_idle"}
_INTERIM = {"id": "sevt_msg", "type": "agent.message", "content": [{"type": "text", "text": "x"}]}


@pytest.mark.parametrize(
    ("events", "reason"),
    [
        ([_REFUSAL_IDLE], "refused"),
        ([_REFUSAL_IDLE, _INTERIM], "refused"),
        ([_PLAIN_IDLE], "ceiling"),
    ],
    ids=["refusal", "refusal_after_text", "plain_idle"],
)
async def test_ask_ends_a_refused_turn_without_waiting(
    db_session, db_engine, events: list[dict[str, Any]], reason: str
) -> None:
    """A refusal idles with no reply to wait for; only its `stop_details` says so."""
    from daimon.core.stores.turn_outcomes import list_for_tenant
    from daimon.core.turn.outcomes import drain_outcomes
    from sqlalchemy.ext.asyncio import async_sessionmaker

    runtime = MagicMock()
    tenant = await make_tenant(db_session)
    await db_session.commit()
    runtime.session_factory = async_sessionmaker(db_engine)
    auth = replace(_auth(), tenant_id=tenant.id)
    page = MagicMock(items=[SessionEventOut.model_validate(e) for e in events], next_page=None)
    elapsed = 0.0

    async def advance(seconds: float) -> None:
        nonlocal elapsed
        elapsed += seconds

    with (
        patch(
            "daimon.adapters.mcp.tools.agent_chat._start_turn_impl",
            new=AsyncMock(return_value=_started("ses_refused001")),
        ),
        patch(
            "daimon.adapters.mcp.tools.agent_chat._get_session_impl",
            new=AsyncMock(return_value=MagicMock(status="idle")),
        ),
        patch(
            "daimon.adapters.mcp.tools.agent_chat._list_events_impl",
            new=AsyncMock(return_value=page),
        ) as list_events,
        pytest.raises(ToolError, match="declined" if reason == "refused" else "120 seconds"),
    ):
        await _ask_impl(
            runtime,
            auth,
            "Question",
            clock=lambda: elapsed,
            feed=QuietFeed(lambda: advance(60.0)),  # type: ignore[arg-type]
        )

    refused = reason == "refused"
    assert elapsed == (0.0 if refused else 120.0), "a refusal must not wait out the timeout"
    assert list_events.await_count == (1 if refused else 3), "one read per wake"
    kwargs = list_events.await_args.kwargs
    assert kwargs["types"] == ["agent.message", "session.status_idle"], kwargs
    assert kwargs["created_at_gte"] == _started("ses_refused001")["turn_started_at"], kwargs
    await drain_outcomes()
    async with runtime.session_factory() as session:
        rows = await list_for_tenant(session, tenant.id)
    assert [row.reason for row in rows] == [reason], "the outcome names why the ask ended"


async def test_ask_tool_result_preserves_images_and_structured_urls() -> None:
    image = ImageContent(type="image", data="cG5n", mime_type="image/png")
    chart = ChartUrl(
        filename="chart.png",
        url="https://bucket.example.test/chart.png?signed=yes",
        expires_at=dt.datetime(2026, 8, 25, 12, 10, tzinfo=dt.UTC),
    )

    result = _ask_tool_result(
        AskResult(
            handle="ses_ask001",
            message="Answer with chart",
            chart_urls=(chart,),
            image_blocks=(image,),
        )
    )

    assert isinstance(result, ToolResult)
    assert result.content[0].model_dump(by_alias=True, exclude_none=True) == {
        "type": "text",
        "text": "Answer with chart",
    }
    assert result.content[1].model_dump(by_alias=True, exclude_none=True) == {
        "type": "image",
        "data": "cG5n",
        "mimeType": "image/png",
    }
    assert result.structured_content is not None
    assert result.structured_content["chart_urls"][0]["filename"] == "chart.png"
    assert "image_blocks" not in result.structured_content

    embed_only = _ask_tool_result(
        AskResult(
            handle="ses_ask002",
            message="Answer with embedded chart",
            image_blocks=(image,),
        )
    )
    assert isinstance(embed_only, ToolResult)
    assert embed_only.structured_content is not None
    assert embed_only.structured_content["chart_urls"] == []
    assert embed_only.content[1] == image


async def test_ask_result_schema_omits_the_unserialized_image_blocks() -> None:
    schema = AskResult.model_json_schema()

    assert "image_blocks" not in schema["properties"], (
        "image_blocks is excluded from every dump, so advertising it in the "
        "output schema points clients at a field that never arrives"
    )


async def test_ask_tool_result_keeps_prose_shape_without_charts() -> None:
    result = _ask_tool_result(AskResult(handle="ses_plain001", message="Plain answer"))

    assert isinstance(result, ToolResult)
    assert result.content[0].model_dump(by_alias=True, exclude_none=True) == {
        "type": "text",
        "text": "Plain answer",
    }
    assert result.structured_content is not None
    assert result.structured_content["handle"] == "ses_plain001"


async def test_ask_keeps_waiting_through_an_unmodeled_transient_status() -> None:
    runtime = MagicMock()
    runtime.settings.artifacts = None
    runtime.artifact_store = None
    auth = _auth()
    events = MagicMock(
        items=[
            MagicMock(
                type="agent.message",
                content=[{"type": "text", "text": "Final answer"}],
            )
        ],
        next_page=None,
    )

    with (
        patch(
            "daimon.adapters.mcp.tools.agent_chat._start_turn_impl",
            new=AsyncMock(return_value=_started("ses_queued001")),
        ),
        patch(
            "daimon.adapters.mcp.tools.agent_chat._get_session_impl",
            new=AsyncMock(side_effect=[MagicMock(status="queued"), MagicMock(status="idle")]),
        ),
        patch(
            "daimon.adapters.mcp.tools.agent_chat._list_events_impl",
            new=AsyncMock(return_value=events),
        ),
        patch(
            "daimon.adapters.mcp.tools.agent_chat.deliver_hosted_charts",
            new=AsyncMock(return_value=HostedChartDelivery(message="Final answer")),
        ),
    ):
        result = await _ask_impl(
            runtime,
            auth,
            "Question",
            feed=QuietFeed(),  # type: ignore[arg-type]
            clock=lambda: 0.0,
        )

    assert result.message == "Final answer"


async def test_deliver_turn_charts_bounds_the_transcript_walk() -> None:
    runtime = MagicMock()
    auth = _auth()
    reply_at = dt.datetime(2026, 8, 25, 12, 20, tzinfo=dt.UTC)

    def endless_page(*args: Any, **kwargs: Any) -> MagicMock:
        del args, kwargs
        return MagicMock(
            items=[_timed_event("sevt_reply", "agent.message", reply_at, text="Answer")],
            next_page="more",
        )

    with (
        patch(
            "daimon.adapters.mcp.tools.agent_chat._get_session_impl",
            new=AsyncMock(
                return_value=MagicMock(
                    status="idle",
                    created_at=dt.datetime(2026, 8, 25, 12, 0, tzinfo=dt.UTC),
                )
            ),
        ),
        patch(
            "daimon.adapters.mcp.tools.agent_chat._list_events_impl",
            new=AsyncMock(side_effect=endless_page),
        ) as list_events,
        patch("daimon.adapters.mcp.tools.agent_chat._MAX_EVENT_PAGES", 2),
        pytest.raises(ToolError, match="no start of the finished reply"),
    ):
        await _deliver_turn_charts_impl(runtime, auth, "ses_endless001")

    assert list_events.await_count == 2


async def test_deliver_turn_charts_serves_repeat_calls_from_cache() -> None:
    runtime = MagicMock()
    runtime.settings.artifacts = None
    runtime.artifact_store = None
    auth = _auth()
    reply_at = dt.datetime(2026, 8, 25, 12, 20, tzinfo=dt.UTC)
    turn_started_at = dt.datetime(2026, 8, 25, 12, 10, tzinfo=dt.UTC)

    def transcript(*args: Any, **kwargs: Any) -> MagicMock:
        del args, kwargs
        return MagicMock(
            items=[
                _timed_event("sevt_reply", "agent.message", reply_at, text="Final answer"),
                _timed_event("sevt_turn_start", "user.message", turn_started_at),
            ],
            next_page=None,
        )

    with (
        patch(
            "daimon.adapters.mcp.tools.agent_chat._get_session_impl",
            new=AsyncMock(
                return_value=MagicMock(
                    status="idle",
                    created_at=dt.datetime(2026, 8, 25, 12, 0, tzinfo=dt.UTC),
                )
            ),
        ),
        patch(
            "daimon.adapters.mcp.tools.agent_chat._list_events_impl",
            new=AsyncMock(side_effect=transcript),
        ),
        patch(
            "daimon.adapters.mcp.tools.agent_chat.deliver_hosted_charts",
            new=AsyncMock(return_value=HostedChartDelivery(message="Final answer")),
        ) as deliver,
    ):
        first = await _deliver_turn_charts_impl(runtime, auth, "ses_retry001")
        second = await _deliver_turn_charts_impl(runtime, auth, "ses_retry001")

    assert first == second
    deliver.assert_awaited_once()


async def test_deliver_turn_charts_uses_newest_completed_turn_window() -> None:
    runtime = MagicMock()
    runtime.settings.artifacts = None
    runtime.artifact_store = None
    auth = _auth()
    newer_user_at = dt.datetime(2026, 8, 25, 12, 30, tzinfo=dt.UTC)
    reply_at = dt.datetime(2026, 8, 25, 12, 20, tzinfo=dt.UTC)
    turn_started_at = dt.datetime(2026, 8, 25, 12, 10, tzinfo=dt.UTC)
    pages = [
        MagicMock(
            items=[
                _timed_event("sevt_next_turn", "user.message", newer_user_at),
                _timed_event(
                    "sevt_newest_reply",
                    "agent.message",
                    reply_at,
                    text="Final answer",
                ),
            ],
            next_page="older-events",
        ),
        MagicMock(
            items=[_timed_event("sevt_turn_start", "user.message", turn_started_at)],
            next_page=None,
        ),
    ]
    image = ImageContent(type="image", data="cG5n", mime_type="image/png")

    with (
        patch(
            "daimon.adapters.mcp.tools.agent_chat._get_session_impl",
            new=AsyncMock(
                return_value=MagicMock(
                    status="idle",
                    created_at=dt.datetime(2026, 8, 25, 12, 0, tzinfo=dt.UTC),
                )
            ),
        ),
        patch(
            "daimon.adapters.mcp.tools.agent_chat._list_events_impl",
            new=AsyncMock(side_effect=pages),
        ) as list_events,
        patch(
            "daimon.adapters.mcp.tools.agent_chat.deliver_hosted_charts",
            new=AsyncMock(
                return_value=HostedChartDelivery(
                    message="Final answer",
                    image_blocks=(image,),
                )
            ),
        ) as deliver,
    ):
        result = await _deliver_turn_charts_impl(runtime, auth, "ses_chart_turn")

    assert result == AskResult(
        handle="ses_chart_turn",
        message="Final answer",
        image_blocks=(image,),
    )
    assert list_events.await_args_list == [
        ((runtime, auth, "ses_chart_turn", None, 100, "desc"), {}),
        ((runtime, auth, "ses_chart_turn", "older-events", 100, "desc"), {}),
    ]
    deliver.assert_awaited_once_with(
        runtime.client,
        settings=None,
        tenant_id=str(auth.tenant_id),
        account_id=str(auth.account_id),
        session_id="ses_chart_turn",
        turn_started_at=turn_started_at,
        message="Final answer",
        store=None,
        kept=None,
    )


async def test_deliver_turn_charts_rejects_session_without_completed_reply() -> None:
    runtime = MagicMock()
    auth = _auth()
    events = MagicMock(
        items=[
            _timed_event(
                "sevt_user_only",
                "user.message",
                dt.datetime(2026, 8, 25, 12, 10, tzinfo=dt.UTC),
            )
        ],
        next_page=None,
    )

    with (
        patch(
            "daimon.adapters.mcp.tools.agent_chat._get_session_impl",
            new=AsyncMock(
                return_value=MagicMock(
                    status="idle",
                    created_at=dt.datetime(2026, 8, 25, 12, 0, tzinfo=dt.UTC),
                )
            ),
        ),
        patch(
            "daimon.adapters.mcp.tools.agent_chat._list_events_impl",
            new=AsyncMock(return_value=events),
        ),
        pytest.raises(ToolError, match="no finished reply"),
    ):
        await _deliver_turn_charts_impl(runtime, auth, "ses_no_reply")


async def test_deliver_turn_charts_refuses_before_session_is_complete() -> None:
    runtime = MagicMock()
    auth = _auth()

    with (
        patch(
            "daimon.adapters.mcp.tools.agent_chat._get_session_impl",
            new=AsyncMock(
                return_value=MagicMock(
                    status="running",
                    created_at=dt.datetime(2026, 8, 25, 12, 0, tzinfo=dt.UTC),
                )
            ),
        ),
        patch(
            "daimon.adapters.mcp.tools.agent_chat._list_events_impl",
            new=AsyncMock(),
        ) as list_events,
        pytest.raises(ToolError, match=r"'running'.*idle.*terminated"),
    ):
        await _deliver_turn_charts_impl(runtime, auth, "ses_running")

    list_events.assert_not_awaited()


async def test_deliver_turn_charts_falls_back_when_boundary_has_no_timestamp() -> None:
    runtime = MagicMock()
    runtime.settings.artifacts = None
    runtime.artifact_store = None
    auth = _auth()
    session_created_at = dt.datetime(2026, 8, 25, 11, 0, tzinfo=dt.UTC)
    events = MagicMock(
        items=[
            _timed_event(
                "sevt_reply",
                "agent.message",
                dt.datetime(2026, 8, 25, 12, 20, tzinfo=dt.UTC),
                text="Final answer",
            ),
            SessionEventOut(id="sevt_boundary", type="user.message", content=[]),
        ],
        next_page=None,
    )

    with (
        patch(
            "daimon.adapters.mcp.tools.agent_chat._get_session_impl",
            new=AsyncMock(
                return_value=MagicMock(status="terminated", created_at=session_created_at)
            ),
        ),
        patch(
            "daimon.adapters.mcp.tools.agent_chat._list_events_impl",
            new=AsyncMock(return_value=events),
        ),
        patch(
            "daimon.adapters.mcp.tools.agent_chat.deliver_hosted_charts",
            new=AsyncMock(return_value=HostedChartDelivery(message="Final answer")),
        ) as deliver,
    ):
        result = await _deliver_turn_charts_impl(runtime, auth, "ses_no_boundary_time")

    assert result.message == "Final answer"
    assert deliver.await_args.kwargs["turn_started_at"] == session_created_at


async def test_deliver_turn_charts_is_not_annotated_read_only() -> None:
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response([]))
    mcp = FastMCP(name="agent-chat-annotations")
    register_agent_chat_tools(
        mcp,
        _runtime(build_fake_anthropic(router.dispatch)),
        billing_config=None,
    )

    tool = await mcp.get_tool("deliver_turn_charts")

    assert tool is not None
    assert tool.annotations is None or tool.annotations.read_only_hint is not True


# ---------------------------------------------------------------------------
# Test 2b: MPP-01 regression — env resolves from deployment_default alone
# ---------------------------------------------------------------------------


def _start_client(tenant_id: uuid.UUID = _TENANT_ID) -> AsyncAnthropic:
    """A fake MA that holds the tenant's agent and environment and takes the first message."""
    env_payload = {
        "id": _ENV_ID,
        "type": "environment",
        "name": _ENV_NAME,
        "config": EMPTY_CLOUD_CONFIG.model_dump(mode="json"),
        "description": "",
        "metadata": {
            "daimon_tenant": str(tenant_id),
            "daimon_name": _ENV_NAME,
        },
        "created_at": "2026-06-23T00:00:00Z",
        "updated_at": "2026-06-23T00:00:00Z",
    }

    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda _r, _m: list_response(
            [ma_agent_payload(id=_MA_AGENT_ID, name="test-agent", tenant_id=tenant_id)]
        ),
    )
    router.add(
        "GET",
        r"/v1/environments",
        lambda _r, _m: list_response([env_payload]),
    )
    router.add(
        "POST",
        r"/v1/sessions/([^/]+)/events",
        lambda _r, _m: send_events_response(
            data=[
                BetaManagedAgentsUserMessageEvent(
                    id="sevt_start_boundary",
                    content=[BetaManagedAgentsTextBlock(type="text", text="Say hello")],
                    type="user.message",
                    processed_at=dt.datetime(2026, 6, 23, 0, 0, tzinfo=dt.UTC),
                ).model_dump(mode="json")
            ]
        ),
    )
    return build_fake_anthropic(router.dispatch)


async def test_start_turn_resolves_env_from_deployment_default_when_no_tenant_row(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A tenant with NO tenant-scope config row still resolves environment_name
    from ``runtime.deployment_default`` and creates a session (MPP-01).

    Regression for the bug where ``_fetch_tenant_environment_name`` read only
    the tenant-scope row and returned None for every tenant relying on the
    deployment default, raising ``ToolError("environment not found")`` even
    though the shared ``resolve()`` cascade (used by Discord) would have
    found the environment via the bottom (deployment) tier.
    """
    client = _start_client()
    # No tenant-scope config row is ever written to db_session_factory's schema
    # — resolve() must fall through channel(None) -> tenant(None) -> deployment.
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)
    auth = _auth()

    fake_session = ma_session(
        id="ses_test001", agent_id=_MA_AGENT_ID, environment_id=_ENV_ID, status="running"
    )
    with patch(
        "daimon.adapters.mcp.tools.agent_chat.create_session",
        new=AsyncMock(return_value=fake_session),
    ):
        start_result = await _start_turn_impl(runtime, auth, "Say hello")

    assert start_result["handle"] == "ses_test001", (
        "start_turn should resolve the deployment-default environment and create a "
        "session instead of raising 'environment not found'"
    )


async def test_start_turn_keeps_its_anthropic_environment_after_selfhosted_init(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """`daimon selfhosted init` names a record after the team's environment, newer than it: a
    chat with an agent kept at Anthropic still opens its session in the Anthropic one."""
    from anthropic.types.beta import BetaEnvironment
    from daimon.core.mux_compat import create_owned_environment
    from mux.contracts.extensions import ExtensionConfig
    from mux.contracts.resources import EnvironmentSpec

    async with db_session_factory.begin() as session:
        account = await make_account(session)
    await create_owned_environment(
        None,
        EnvironmentSpec(
            name=_ENV_NAME,
            execution="self_hosted",
            native_config=ExtensionConfig(
                namespace="selfhosted.environment",
                version=1,
                value={
                    "harness_url": "https://harness.example",
                    "auth_mode": "bearer_env",
                    "auth_ref": "HARNESS_TOKEN",
                },
            ),
        ),
        scope=resource_scope(tenant_id=str(account.tenant_id), account_id=str(account.id)),
        records=db_session_factory,
    )

    async def create(*_args: object, environment: BetaEnvironment, **_kw: object) -> object:
        assert not environment.id.startswith("sh_env_"), "Anthropic rejects a record's id"
        return ma_session(
            id="ses_init", agent_id=_MA_AGENT_ID, environment_id=environment.id, status="running"
        )

    runtime = _runtime(
        _start_client(account.tenant_id),
        session_factory=db_session_factory,
        environment_name=_ENV_NAME,
    )
    auth = auth_identity(
        account.id,
        account.tenant_id,
        role=Role.USER,
        agent_id=derive_agent_uuid(tenant_id=account.tenant_id, ma_agent_id=_MA_AGENT_ID),
    )
    spy = AsyncMock(side_effect=create)
    with patch("daimon.adapters.mcp.tools.agent_chat.create_session", new=spy):
        await _start_turn_impl(runtime, auth, "Say hello")

    assert spy.await_args is not None and spy.await_args.kwargs["environment"].id == _ENV_ID


async def test_start_turn_without_the_servers_notebook_host_leaves_out_the_notebook_tools(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Agent chat runs in the MCP server, so it judges that server's own setup: without a
    notebook host its session leaves out the notebook tools (`server_setup=True`)."""
    monkeypatch.setattr("daimon.adapters.mcp.tools.agent_chat.place_session", place_session)
    CACHE.clear()
    settings = Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            "anthropic": AnthropicSettings(api_key=SecretStr("test")),
            "tool_safety": OPEN_TOOL_SAFETY,
        }
    )
    runtime = replace(
        _runtime(_start_client(), session_factory=db_session_factory, environment_name=_ENV_NAME),
        settings=settings,
    )
    create = AsyncMock(
        return_value=ma_session(
            id="ses_test001", agent_id=_MA_AGENT_ID, environment_id=_ENV_ID, status="running"
        )
    )
    with patch("daimon.adapters.mcp.tools.agent_chat.create_session", new=create):
        await _start_turn_impl(runtime, _auth(), "Say hello")

    assert create.await_args is not None, "start_turn creates a session"
    hidden = create.await_args.kwargs["toolset"].hidden_daimon_tools
    notebooks = gated_tools(("notebooks",))
    assert notebooks <= hidden, f"notebook tools offered: {sorted(notebooks - hidden)}"


# ---------------------------------------------------------------------------
# Test 3: Cross-tenant — handle from another tenant raises ToolError
# ---------------------------------------------------------------------------


async def test_get_session_raises_session_not_found_for_cross_tenant_handle() -> None:
    """A handle whose session agent is not in the caller's tenant raises ToolError.

    The error message is identical for unknown vs. forbidden — no existence leak
    across tenant boundaries (Tampering threat mitigation).
    """
    other_agent_id = "ag_other_tenant"

    router = MARouter()
    # Tenant only has _MA_AGENT_ID, NOT ag_other_tenant
    router.add(
        "GET",
        r"/v1/agents",
        lambda _r, _m: list_response(
            [ma_agent_payload(id=_MA_AGENT_ID, name="test-agent", tenant_id=_TENANT_ID)]
        ),
    )
    # The session belongs to ag_other_tenant — cross-tenant handle
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(
            200,
            json=_session_json(
                session_id="ses_cross",
                agent_id=other_agent_id,
                status="idle",
            ),
        ),
    )
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client)
    auth = _auth()

    with pytest.raises(ToolError, match="conversation not found"):
        await _get_session_impl(runtime, auth, "ses_cross")


# ---------------------------------------------------------------------------
# Test 3b: Same-tenant cross-agent — handle for a SIBLING agent raises ToolError
# (WR-03: agent-ownership, not just tenant-ownership)
# ---------------------------------------------------------------------------


def _sibling_tenant_agents_router() -> MARouter:
    """Router whose tenant owns TWO agents: the caller and a sibling.

    Tenant-ownership alone would pass for either agent's session. The
    agent-ownership check must still reject the sibling's session.
    """
    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda _r, _m: list_response(
            [
                ma_agent_payload(id=_MA_AGENT_ID, name="test-agent", tenant_id=_TENANT_ID),
                ma_agent_payload(id="ag_sibling", name="sibling-agent", tenant_id=_TENANT_ID),
            ]
        ),
    )
    return router


async def test_get_session_raises_session_not_found_for_same_tenant_other_agent_handle() -> None:
    """A handle whose session belongs to a SIBLING agent in the same tenant raises.

    Tenant-ownership passes (both agents share the tenant), so this proves the
    check is agent-scoped: the caller (test-agent) must not poll ag_sibling's
    session even though they share a tenant (WR-03).
    """
    router = _sibling_tenant_agents_router()
    # The session belongs to ag_sibling — same tenant, different agent.
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(
            200,
            json=_session_json(
                session_id="ses_sibling",
                agent_id="ag_sibling",
                status="running",
            ),
        ),
    )
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client)
    auth = _auth()

    with pytest.raises(ToolError, match="conversation not found"):
        await _get_session_impl(runtime, auth, "ses_sibling")


async def test_continue_turn_raises_session_not_found_for_same_tenant_other_agent_handle() -> None:
    """continue_turn must reject a sibling agent's session even within the tenant.

    Without agent-ownership, the caller could inject a message into another
    agent's session by guessing its handle (WR-03).
    """
    router = _sibling_tenant_agents_router()
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(
            200,
            json=_session_json(
                session_id="ses_sibling",
                agent_id="ag_sibling",
                status="idle",
            ),
        ),
    )
    # A send route exists so that if the guard wrongly passes, the failure is a
    # missing ToolError (clean RED), not an unrelated transport 404.
    router.add(
        "POST",
        r"/v1/sessions/([^/]+)/events",
        lambda _r, _m: send_events_response(data=None),
    )
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client)
    auth = _auth()

    with pytest.raises(ToolError, match="conversation not found"):
        await _continue_turn_impl(runtime, auth, "ses_sibling", "hi")


# ---------------------------------------------------------------------------
# Test 4: Confused-deputy — no tool accepts an agent_id parameter
# ---------------------------------------------------------------------------


async def test_agent_chat_tools_have_no_agent_id_parameter() -> None:
    """None of the agent-chat tools accept an agent_id parameter.

    Agent identity is read server-side from auth.agent_id (the verified JWT claim);
    accepting agent_id as a tool argument would be a confused-deputy vulnerability.
    """
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response([]))
    client = build_fake_anthropic(router.dispatch)

    mcp = FastMCP(name="test")
    runtime = _runtime(client)
    register_agent_chat_tools(mcp, runtime, billing_config=None)

    agent_chat_names = {
        "ask",
        "await_turn",
        "describe_agent",
        "list_my_sessions",
        "start_turn",
        "continue_turn",
        "deliver_turn_charts",
        "get_my_session",
        "list_events",
        "archive_my_session",
        "cancel_turn",
        "get_turn_cost",
    }

    for tool_name in agent_chat_names:
        tool = await mcp.get_tool(tool_name)
        assert tool is not None, f"Tool '{tool_name}' should be registered"
        schema: dict[str, Any] = tool.parameters or {}
        properties: dict[str, Any] = schema.get("properties", {})
        assert "agent_id" not in properties, (
            f"Tool '{tool_name}' must not accept 'agent_id' as a parameter — "
            "agent identity is read server-side from the verified claim "
            "(confused-deputy mitigation)"
        )


# ---------------------------------------------------------------------------
# Test 5: list_sessions is agent-scoped — lists only the caller's agent's sessions
# ---------------------------------------------------------------------------


async def test_list_sessions_lists_only_the_callers_agent_sessions() -> None:
    """list_sessions resolves the caller's agent and lists ONLY that agent's
    sessions — it passes the caller's MA agent id to sessions.list, never a
    tenant-wide drain."""
    seen_agent_ids: list[str] = []

    def on_sessions_list(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        seen_agent_ids.append(req.url.params.get("agent_id", ""))
        return list_response(
            [
                _session_json(session_id="ses_a", agent_id=_MA_AGENT_ID, status="idle"),
                _session_json(session_id="ses_b", agent_id=_MA_AGENT_ID, status="running"),
            ]
        )

    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda _r, _m: list_response(
            [ma_agent_payload(id=_MA_AGENT_ID, name="test-agent", tenant_id=_TENANT_ID)]
        ),
    )
    router.add("GET", r"/v1/sessions", on_sessions_list)
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client)
    auth = _auth()

    sessions = await _list_sessions_impl(runtime, auth)

    assert {s.id for s in sessions} == {"ses_a", "ses_b"}, (
        f"should return the caller's agent's sessions; got {[s.id for s in sessions]!r}"
    )
    assert seen_agent_ids == [_MA_AGENT_ID], (
        f"list must be scoped to the caller's MA agent id; got query agent_ids {seen_agent_ids!r}"
    )


# ---------------------------------------------------------------------------
# Test 6: MPP-03 — describe_agent reports the real bound repo URL
# ---------------------------------------------------------------------------


def _describe_agent_router() -> MARouter:
    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda _r, _m: list_response(
            [ma_agent_payload(id=_MA_AGENT_ID, name="test-agent", tenant_id=_TENANT_ID)]
        ),
    )
    return router


async def test_describe_agent_returns_none_repo_url_for_unbound_agent(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """An unbound agent's describe_agent().repo_url is None (no binding row seeded)."""
    client = build_fake_anthropic(_describe_agent_router().dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)
    auth = _auth()

    description = await _describe_agent_impl(runtime, auth)

    assert description.repo_url is None, (
        f"describe_agent should report None for a genuinely unbound agent; got {description.repo_url!r}"
    )


async def test_describe_agent_reads_an_agent_kept_only_by_daimon(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory.begin() as session:
        account = await make_account(session)
    owned = await create_owned_agent(
        None,
        AgentSpec(name="helper", model=ModelRef(provider="openai", id="gpt-5"), system="Helps."),
        scope=resource_scope(tenant_id=str(account.tenant_id), account_id=str(account.id)),
        records=db_session_factory,
    )
    client = build_fake_anthropic(_describe_agent_router().dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)
    auth = auth_identity(
        account.id,
        account.tenant_id,
        role=Role.USER,
        agent_id=derive_agent_uuid(tenant_id=account.tenant_id, ma_agent_id=owned.id),
    )

    description = await _describe_agent_impl(runtime, auth)

    assert (description.name, description.role_summary) == ("helper", "Helps."), (
        "a Daimon record is described as a Managed Agents one is"
    )


async def test_start_turn_refuses_a_daimon_agent_with_no_other_provider_in_words(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """One of Daimon's own agents with no provider preference would reach Anthropic, which
    can't run it: refused in words before any session."""
    async with db_session_factory.begin() as session:
        account = await make_account(session)
    owned = await create_owned_agent(
        None,
        AgentSpec(name="helper", model=ModelRef(provider="openai", id="gpt-5"), system="Helps."),
        scope=resource_scope(tenant_id=str(account.tenant_id), account_id=str(account.id)),
        records=db_session_factory,
    )
    runtime = _runtime(
        _start_client(account.tenant_id),
        session_factory=db_session_factory,
        environment_name=_ENV_NAME,
    )
    auth = auth_identity(
        account.id,
        account.tenant_id,
        role=Role.USER,
        agent_id=derive_agent_uuid(tenant_id=account.tenant_id, ma_agent_id=owned.id),
    )
    create = AsyncMock()

    with (
        patch("daimon.adapters.mcp.tools.agent_chat.create_session", new=create),
        pytest.raises(ToolError, match="helper is one of Daimon's own agents"),
    ):
        await _start_turn_impl(runtime, auth, "Say hello")
    create.assert_not_awaited()


# ---------------------------------------------------------------------------
# Test 3: list_events output schema admits session.thread_status_* events
# ---------------------------------------------------------------------------


async def test_list_events_admits_thread_status_events_through_fastmcp(sessionmaker) -> None:
    """list_events must return a transcript containing session.thread_status_idle
    (a variant the pinned SDK's event union does NOT model) without a FastMCP
    output-validation error.

    Regression for the prod failure: every completed turn emits
    session.thread_status_running/idle, and pinning the tool's OUTPUT schema to
    BetaManagedAgentsSessionEvent made list_events return isError on the whole
    transcript. Exercised through the HTTP pipeline so the output-schema check
    actually runs (the _impl-level transcript test bypasses it).
    """
    token = "narrowed-agent-token"
    claims: dict[str, str] = {
        "sub": str(_ACCOUNT_ID),
        "tenant_id": str(_TENANT_ID),
        "role": "user",
        "agent_id": str(_AGENT_UUID),
        "client_id": "test",
    }

    router = MARouter()
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)/events",
        lambda _r, _m: httpx.Response(
            200,
            json={
                "data": [
                    _make_agent_message_event("Hello from agent"),
                    _make_thread_idle_event(stop_reason_type="end_turn"),
                ],
                "next_page": None,
            },
        ),
    )
    # _verify_agent_owns_session retrieves the session and derives its agent UUID.
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(200, json=_session_json(status="idle")),
    )

    mock_sessionmaker = sessionmaker
    mcp = FastMCP(name="list-events-schema", auth=StaticTokenVerifier(tokens={token: claims}))
    mcp.add_middleware(production_identity_middleware(mock_sessionmaker))
    mcp.add_transform(Visibility(False, tags={"agent-chat"}))
    runtime = _runtime(build_fake_anthropic(router.dispatch), session_factory=mock_sessionmaker)
    register_agent_chat_tools(mcp, runtime, billing_config=None)

    result = await call_mcp_tool(
        mcp.http_app(), token=token, name="list_events", arguments={"handle": "ses_test001"}
    )

    payload = result.get("result", result)
    assert isinstance(payload, dict), f"unexpected tools/call shape: {result!r}"
    assert not payload.get("isError"), (
        f"list_events must not output-validation-error on a thread_status_idle event; got {payload!r}"
    )
    structured = payload.get("structuredContent") or {}
    types = [ev.get("type") for ev in structured.get("items", [])]  # type: ignore[union-attr]
    assert "session.thread_status_idle" in types, (
        f"the thread_status_idle event must survive in the transcript; got types {types!r}"
    )
    assert "agent.message" in types, "the agent.message reply must still be present"


# ---------------------------------------------------------------------------
# Test 5: admission — turn-creating tools refuse before touching MA
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("tool_name", ["start_turn", "ask"])
async def test_turn_tools_refuse_over_balance_tenant_before_creating_session(
    db_session_factory: async_sessionmaker[AsyncSession],
    tool_name: str,
) -> None:
    """Turn-creating tools refuse a tenant with no credit before touching MA.

    Drives the tool through the real closure (tools/call over HTTP, not the
    impl) with a claims token that carries platform_user_id so the gate's
    unbilled internal-token path is not taken. The tenant is seeded with no
    ledger entries, so its balance is 0 and is_over_balance is True.
    """
    tenant_id = uuid.uuid4()
    async with db_session_factory() as session, session.begin():
        tenant = await make_tenant(
            session, platform="discord", workspace_id=str(tenant_id), id=tenant_id
        )
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session,
            tenant=tenant,
            account=account,
            platform="discord",
            external_id="discord-user-over-balance",
        )

    agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=_MA_AGENT_ID)
    token = "over-balance-agent-token"
    claims: dict[str, str] = {
        "sub": str(account.id),
        "tenant_id": str(tenant_id),
        "role": "user",
        "agent_id": str(agent_uuid),
        "platform": "discord",
        "platform_user_id": "discord-user-over-balance",
        "client_id": "test",
    }

    router = MARouter()
    mcp = FastMCP(
        name="admission-over-balance",
        auth=StaticTokenVerifier(tokens={token: claims}),
    )
    identity = production_identity_middleware(db_session_factory)
    mcp.add_middleware(identity)
    mcp.add_transform(Visibility(False, tags={"agent-chat"}))
    runtime = _runtime(build_fake_anthropic(router.dispatch), session_factory=db_session_factory)
    register_agent_chat_tools(mcp, runtime, billing_config=None)

    with patch(
        "daimon.adapters.mcp.tools.agent_chat.create_session",
        new=AsyncMock(),
    ) as mock_create_session:
        result = await call_mcp_tool(
            mcp.http_app(), token=token, name=tool_name, arguments={"message": "hello"}
        )
    # Audit rows are written in the background; drain them before the next test wipes.
    await identity.drain_audit()

    payload = result.get("result", result)
    assert isinstance(payload, dict), f"unexpected tools/call shape: {result!r}"
    assert payload.get("isError"), (
        f"{tool_name} should refuse an over-balance tenant; got {payload!r}"
    )
    content = str(payload.get("content"))
    assert "TERMINAL ERROR" in content, f"refusal should be a TERMINAL ERROR; got {content!r}"
    assert "/billing" in content, f"refusal should name /billing; got {content!r}"
    mock_create_session.assert_not_awaited()


# ---------------------------------------------------------------------------
# Task 3: turn boundary (start_turn/continue_turn), list_events passthrough,
# archive_my_session
# ---------------------------------------------------------------------------


def _no_news_stream(_r: httpx.Request, _m: re.Match[str]) -> httpx.Response:
    """The session's event stream, closing with no event: the worker's subscription."""
    return sse_response([])


def _agent_and_env_router(*extra_envs: dict[str, Any]) -> MARouter:
    """Router with one agent + one environment (plus `extra_envs`), for start_turn's happy path."""
    env_payload = {
        "id": _ENV_ID,
        "type": "environment",
        "name": _ENV_NAME,
        "config": EMPTY_CLOUD_CONFIG.model_dump(mode="json"),
        "description": "",
        "metadata": {
            "daimon_tenant": str(_TENANT_ID),
            "daimon_name": _ENV_NAME,
        },
        "created_at": "2026-06-23T00:00:00Z",
        "updated_at": "2026-06-23T00:00:00Z",
    }
    router = MARouter()
    router.add_agent(ma_agent(id=_MA_AGENT_ID, tenant_id=_TENANT_ID))
    router.add(
        "GET",
        r"/v1/agents",
        lambda _r, _m: list_response(
            [ma_agent_payload(id=_MA_AGENT_ID, name="test-agent", tenant_id=_TENANT_ID)]
        ),
    )
    router.add("GET", r"/v1/environments", lambda _r, _m: list_response([env_payload, *extra_envs]))
    return router


def _isolated_agent_and_env_router(*, ma_agent_id: str = _MA_AGENT_ID) -> MARouter:
    """Router with one ISOLATED agent (``daimon_isolated="true"``) + one environment."""
    env_payload = {
        "id": _ENV_ID,
        "type": "environment",
        "name": _ENV_NAME,
        "config": EMPTY_CLOUD_CONFIG.model_dump(mode="json"),
        "description": "",
        "metadata": {
            "daimon_tenant": str(_TENANT_ID),
            "daimon_name": _ENV_NAME,
        },
        "created_at": "2026-06-23T00:00:00Z",
        "updated_at": "2026-06-23T00:00:00Z",
    }
    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda _r, _m: list_response(
            [
                ma_agent_payload(
                    id=ma_agent_id,
                    name="reader-agent",
                    metadata={
                        "daimon_tenant": str(_TENANT_ID),
                        "daimon_name": "reader-agent",
                        "daimon_isolated": "true",
                    },
                )
            ]
        ),
    )
    router.add("GET", r"/v1/environments", lambda _r, _m: list_response([env_payload]))
    return router


def _file_metadata_payload(file_id: str) -> dict[str, Any]:
    """A minimal valid ``FileMetadata`` payload for a ``retrieve_metadata`` fake."""
    return FileMetadata.model_validate(
        {
            "id": file_id,
            "created_at": "2026-09-01T00:00:00Z",
            "filename": "bundle.tar.gz",
            "mime_type": "application/gzip",
            "size_bytes": 1024,
            "type": "file",
        }
    ).model_dump(mode="json")


def _mint_bundle(
    *,
    secret: str = _BUNDLE_SECRET,
    file_id: str = "file_bundle_001",
    tenant_id: uuid.UUID = _TENANT_ID,
    agent_id: uuid.UUID = _AGENT_UUID,
) -> str:
    # `now` is real wall-clock time, not a fixed calendar date: a fixed past
    # date plus a fixed ttl eventually crosses its own expiry as the test
    # suite ages (observed 2026-09-08, one week after this helper landed).
    return bundle_handle.mint(
        secret,
        file_id=file_id,
        tenant_id=tenant_id,
        agent_id=agent_id,
        sha256="a" * 64,
        now=dt.datetime.now(dt.UTC),
        ttl_days=7,
    )


# ---------------------------------------------------------------------------
# Task 21-07: start_turn(bundle=) — verified mount, three refusals
# ---------------------------------------------------------------------------


async def test_start_turn_with_bundle_mounts_the_single_resource_on_an_isolated_agent(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A verified bundle mounts as the ONLY resource, no vault_ids key at all."""
    create_bodies: list[dict[str, Any]] = []
    sent_messages: list[str] = []

    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db, id=_TENANT_ID, workspace_id="isolated-bundle")
        await new_agent_file(db, tenant, agent_id=_AGENT_UUID, key="GH_PAT", content="saved")
        await new_agent_file(db, tenant, agent_id=_AGENT_UUID, key="OTHER", content="ordinary")
        await set_feature_value(
            db,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="on",
            set_by=None,
            surface="cli",
        )

    def on_create(request: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        create_bodies.append(json_body(request))
        return httpx.Response(200, json=_session_json(status="running"))

    router = _isolated_agent_and_env_router()
    router.add("POST", r"/v1/sessions", on_create)
    router.add(
        "GET",
        r"/v1/files/([^/]+)",
        lambda _r, m: httpx.Response(200, json=_file_metadata_payload(m.group(1))),
    )

    def send_bundle(request: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        sent_messages.append(request.content.decode())
        return send_events_response(
            data=[
                BetaManagedAgentsUserMessageEvent(
                    id="sevt_bundle_boundary",
                    content=[
                        BetaManagedAgentsTextBlock(type="text", text="what does this report say?")
                    ],
                    type="user.message",
                    processed_at=dt.datetime(2026, 9, 1, 10, 0, tzinfo=dt.UTC),
                ).model_dump(mode="json")
            ]
        )

    router.add("POST", r"/v1/sessions/([^/]+)/events", send_bundle)
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)
    runtime.settings.mcp.jwt_secret = SecretStr(_BUNDLE_SECRET)
    auth = _auth()
    handle = _mint_bundle(file_id="file_bundle_001")

    await _start_turn_impl(runtime, auth, "what does this report say?", handle)

    assert len(create_bodies) == 1, "exactly one session-create call should reach MA"
    body = create_bodies[0]
    assert body["resources"] == [
        {"type": "file", "file_id": "file_bundle_001", "mount_path": "/bundle.tar.gz"}
    ], f"the mounted resource must be exactly the bundle file, absolute path; got {body!r}"
    assert "vault_ids" not in body, "an isolated bundle session must never carry a vault_ids key"
    assert "daimon-mcp" not in str(body), "nor Daimon's server, which other chats get"
    assert sent_messages and "GH_PAT" not in sent_messages[0]


def _boundary_send_response(_r: httpx.Request, _m: re.Match[str]) -> httpx.Response:
    return send_events_response(
        data=[
            BetaManagedAgentsUserMessageEvent(
                id="sevt_exempt_boundary",
                content=[BetaManagedAgentsTextBlock(type="text", text="hi")],
                type="user.message",
                processed_at=dt.datetime(2026, 9, 24, 10, 0, tzinfo=dt.UTC),
            ).model_dump(mode="json")
        ]
    )


@pytest.mark.parametrize(
    ("platform_user_id", "expected"),
    [(None, "mcp-internal-caller"), ("discord-user-7", None)],
    ids=["no-platform-user-is-exempt", "platform-user-is-billed"],
)
async def test_start_turn_stamps_billing_exempt_only_for_a_caller_without_platform_user(
    db_session_factory: async_sessionmaker[AsyncSession],
    platform_user_id: str | None,
    expected: str | None,
) -> None:
    """``_admit`` lets a caller with no platform user through unbilled, so its
    session is stamped exempt and the usage sweep skips it. A caller with a
    platform user gets an unstamped, sweepable session."""
    router = _agent_and_env_router()
    router.add("POST", r"/v1/sessions/([^/]+)/events", _boundary_send_response)
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)
    auth = auth_identity(
        _ACCOUNT_ID,
        _TENANT_ID,
        role=Role.USER,
        agent_id=_AGENT_UUID,
        platform_user_id=platform_user_id,
    )
    create = AsyncMock(
        return_value=ma_session(
            id="ses_test001", agent_id=_MA_AGENT_ID, environment_id=_ENV_ID, status="running"
        )
    )

    with patch("daimon.adapters.mcp.tools.agent_chat.create_session", new=create):
        await _start_turn_impl(runtime, auth, "hi")

    assert create.await_count == 1, "start_turn creates exactly one session"
    assert create.await_args is not None
    assert create.await_args.kwargs["billing_exempt"] == expected, (
        f"platform_user_id={platform_user_id!r} must stamp billing_exempt={expected!r}"
    )


async def test_start_turn_with_bundle_stamps_billing_exempt_for_caller_without_platform_user(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The isolated (bundle) path stamps the same exempt marker on the session
    metadata MA receives."""
    create_bodies: list[dict[str, Any]] = []

    def on_create(request: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        create_bodies.append(json_body(request))
        return httpx.Response(200, json=_session_json(status="running"))

    router = _isolated_agent_and_env_router()
    router.add("POST", r"/v1/sessions", on_create)
    router.add(
        "GET",
        r"/v1/files/([^/]+)",
        lambda _r, m: httpx.Response(200, json=_file_metadata_payload(m.group(1))),
    )
    router.add("POST", r"/v1/sessions/([^/]+)/events", _boundary_send_response)
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)
    runtime.settings.mcp.jwt_secret = SecretStr(_BUNDLE_SECRET)

    await _start_turn_impl(runtime, _auth(), "hi", _mint_bundle(file_id="file_bundle_ex"))

    assert len(create_bodies) == 1, "exactly one session-create call should reach MA"
    assert create_bodies[0]["metadata"][MA_METADATA_KEY_BILLING_EXEMPT] == (
        "mcp-internal-caller"
    ), f"the isolated session must carry the exempt stamp; got {create_bodies[0]!r}"


async def test_continue_turn_by_billed_caller_leaves_exempt_stamp_in_place(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Mixed posture on one session: the same account can hold an internal
    token (no platform user) and a platform token, and ``continue_turn`` checks
    only agent + account. A billed caller continuing an exempt session sends
    its message and touches nothing else, so the creator's exempt stamp still
    governs the whole session and the sweep keeps skipping it (documented rule:
    the session creator's posture covers every turn on it)."""
    requests: list[tuple[str, str]] = []
    exempt_session = ma_session(
        id="ses_exempt",
        agent_id=_MA_AGENT_ID,
        environment_id=_ENV_ID,
        status="idle",
        metadata={
            "daimon_agent_chat": "true",
            MA_METADATA_KEY_ACCOUNT: str(_ACCOUNT_ID),
            MA_METADATA_KEY_BILLING_EXEMPT: "mcp-internal-caller",
        },
    ).model_dump(mode="json")

    def on_retrieve(request: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        requests.append((request.method, request.url.path))
        return httpx.Response(200, json=exempt_session)

    def on_send(request: httpx.Request, m: re.Match[str]) -> httpx.Response:
        requests.append((request.method, request.url.path))
        return _boundary_send_response(request, m)

    router = MARouter()
    router.add_agent(ma_agent(id=_MA_AGENT_ID, tenant_id=_TENANT_ID))
    router.add("POST", r"/v1/sessions/([^/]+)/events", on_send)
    router.add("GET", r"/v1/sessions/([^/]+)/events", lambda _r, _m: list_response([]))
    router.add("GET", r"/v1/sessions/([^/]+)", on_retrieve)
    client = build_fake_anthropic(router.dispatch)
    billed_caller = auth_identity(
        _ACCOUNT_ID,
        _TENANT_ID,
        role=Role.USER,
        agent_id=_AGENT_UUID,
        platform_user_id="discord-user-7",
    )

    result = await _continue_turn_impl(
        _runtime(client, session_factory=db_session_factory), billed_caller, "ses_exempt", "more"
    )

    assert result["handle"] == "ses_exempt", "a same-account billed caller may continue"
    # Re-read inside the fence, then the message; the tool gate (policy off)
    # leaves the session as it is.
    sent = requests.index(("POST", "/v1/sessions/ses_exempt/events"))
    assert requests[: sent + 1] == [
        ("GET", "/v1/sessions/ses_exempt"),
        ("GET", "/v1/sessions/ses_exempt"),
        ("POST", "/v1/sessions/ses_exempt/events"),
    ], f"continue_turn must not rewrite session metadata; saw {requests!r}"
    assert ("POST", "/v1/sessions/ses_exempt") not in requests


async def test_start_turn_with_bundle_preserves_the_boundary_return_shape(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The bundle branch must not regress the plan 21-05 boundary return shape.

    ``turn_started_at`` is the injected pre-send clock, not the echo's own
    (absent, on the real API) timestamp — the echo's ``processed_at`` here is
    set only to prove it is ignored, not read.
    """
    call_order: list[str] = []
    fixed_at = dt.datetime(2026, 9, 1, 10, 0, tzinfo=dt.UTC)

    def now() -> dt.datetime:
        call_order.append("now")
        return fixed_at

    router = _isolated_agent_and_env_router()
    router.add("POST", r"/v1/sessions", lambda _r, _m: httpx.Response(200, json=_session_json()))
    router.add(
        "GET",
        r"/v1/files/([^/]+)",
        lambda _r, m: httpx.Response(200, json=_file_metadata_payload(m.group(1))),
    )

    def on_send(_r: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        call_order.append("send")
        return send_events_response(
            data=[
                BetaManagedAgentsUserMessageEvent(
                    id="sevt_bundle_boundary_2",
                    content=[BetaManagedAgentsTextBlock(type="text", text="hi")],
                    type="user.message",
                    processed_at=None,
                ).model_dump(mode="json")
            ]
        )

    router.add("POST", r"/v1/sessions/([^/]+)/events", on_send)
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)
    runtime.settings.mcp.jwt_secret = SecretStr(_BUNDLE_SECRET)
    auth = _auth()
    handle = _mint_bundle()

    result = await _start_turn_impl(runtime, auth, "hi", handle, now=now)

    assert set(result) == {"handle", "turn_event_id", "turn_started_at"}, (
        f"bundle branch must return the same three-key boundary shape; got {result!r}"
    )
    assert result["turn_event_id"] == "sevt_bundle_boundary_2"
    assert result["turn_started_at"] == fixed_at.isoformat(), (
        "turn_started_at must be the injected clock, not the echo's processed_at"
    )
    assert call_order == ["now", "send"], (
        f"the clock must be read BEFORE events.send, not after; got {call_order!r}"
    )


def _zero_upstream_router() -> tuple[MARouter, list[str], list[str]]:
    """An isolated-agent router with counting (never-should-fire) session-create and
    files.retrieve_metadata routes, for the four handle-refusal tests."""
    create_calls: list[str] = []
    metadata_calls: list[str] = []
    router = _isolated_agent_and_env_router()
    router.add(
        "POST",
        r"/v1/sessions",
        lambda r, _m: (create_calls.append(json_body(r).get("agent", "")), httpx.Response(200))[1],
    )
    router.add(
        "GET",
        r"/v1/files/([^/]+)",
        lambda _r, m: (metadata_calls.append(m.group(1)), httpx.Response(200))[1],
    )
    return router, create_calls, metadata_calls


async def test_start_turn_with_bundle_from_different_tenant_is_refused_as_not_found(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    router, create_calls, metadata_calls = _zero_upstream_router()
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)
    runtime.settings.mcp.jwt_secret = SecretStr(_BUNDLE_SECRET)
    auth = _auth()
    handle = _mint_bundle(tenant_id=uuid.uuid4())

    with pytest.raises(ToolError, match="bundle not found"):
        await _start_turn_impl(runtime, auth, "hi", handle)

    assert create_calls == [], "a wrong-tenant handle must never reach session creation"
    assert metadata_calls == [], "a wrong-tenant handle must never reach the Files API"


async def test_start_turn_with_bundle_from_different_agent_is_refused_as_not_found(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    router, create_calls, metadata_calls = _zero_upstream_router()
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)
    runtime.settings.mcp.jwt_secret = SecretStr(_BUNDLE_SECRET)
    auth = _auth()
    handle = _mint_bundle(agent_id=uuid.uuid4())

    with pytest.raises(ToolError, match="bundle not found"):
        await _start_turn_impl(runtime, auth, "hi", handle)

    assert create_calls == [], "a wrong-agent handle must never reach session creation"
    assert metadata_calls == [], "a wrong-agent handle must never reach the Files API"


async def test_start_turn_with_tampered_bundle_signature_is_refused_as_not_found(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    router, create_calls, metadata_calls = _zero_upstream_router()
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)
    runtime.settings.mcp.jwt_secret = SecretStr(_BUNDLE_SECRET)
    auth = _auth()
    valid = _mint_bundle()
    payload_b64, sig_b64 = valid.split(".")
    flipped_char = "a" if sig_b64[0] != "a" else "b"
    tampered = f"{payload_b64}.{flipped_char}{sig_b64[1:]}"

    with pytest.raises(ToolError, match="bundle not found"):
        await _start_turn_impl(runtime, auth, "hi", tampered)

    assert create_calls == [], "a tampered signature must never reach session creation"
    assert metadata_calls == [], "a tampered signature must never reach the Files API"


async def test_start_turn_with_expired_bundle_is_refused_as_not_found(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    router, create_calls, metadata_calls = _zero_upstream_router()
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)
    runtime.settings.mcp.jwt_secret = SecretStr(_BUNDLE_SECRET)
    auth = _auth()
    handle = bundle_handle.mint(
        _BUNDLE_SECRET,
        file_id="file_bundle_001",
        tenant_id=_TENANT_ID,
        agent_id=_AGENT_UUID,
        sha256="a" * 64,
        now=dt.datetime(2020, 1, 1, tzinfo=dt.UTC),
        ttl_days=1,
    )

    with pytest.raises(ToolError, match="bundle not found"):
        await _start_turn_impl(runtime, auth, "hi", handle)

    assert create_calls == [], "an expired handle must never reach session creation"
    assert metadata_calls == [], "an expired handle must never reach the Files API"


async def test_start_turn_with_bundle_whose_file_is_gone_is_refused_as_expired(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The Files API says the object is gone: a distinct, actionable message."""
    create_calls: list[str] = []
    router = _isolated_agent_and_env_router()
    router.add(
        "POST",
        r"/v1/sessions",
        lambda r, _m: (create_calls.append(json_body(r).get("agent", "")), httpx.Response(200))[1],
    )
    router.add(
        "GET",
        r"/v1/files/([^/]+)",
        lambda _r, _m: httpx.Response(
            404,
            json={
                "type": "error",
                "error": {"type": "not_found_error", "message": "file already gone"},
            },
        ),
    )
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)
    runtime.settings.mcp.jwt_secret = SecretStr(_BUNDLE_SECRET)
    auth = _auth()
    handle = _mint_bundle(file_id="file_gone")

    with pytest.raises(ToolError, match="bundle expired; re-upload"):
        await _start_turn_impl(runtime, auth, "hi", handle)

    assert create_calls == [], "a gone bundle object must never reach session creation"


async def test_start_turn_with_a_kept_bundle_handle_never_reaches_the_files_api(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A handle for a bundle Daimon keeps (the agent was on another provider) is expired."""
    calls: list[str] = []
    router = _isolated_agent_and_env_router()
    router.add(
        "POST", r"/v1/sessions", lambda r, _m: (calls.append("create"), httpx.Response(200))[1]
    )
    router.add(
        "GET", r"/v1/files/([^/]+)", lambda r, _m: (calls.append("files"), httpx.Response(200))[1]
    )
    runtime = _runtime(
        build_fake_anthropic(router.dispatch),
        session_factory=db_session_factory,
        environment_name=_ENV_NAME,
    )
    runtime.settings.mcp.jwt_secret = SecretStr(_BUNDLE_SECRET)
    handle = _mint_bundle(file_id=f"held_{uuid.uuid4()}")

    with pytest.raises(ToolError, match="bundle expired; re-upload"):
        await _start_turn_impl(runtime, _auth(), "hi", handle)

    assert calls == [], "a kept bundle never reaches the Files API or session creation"


async def test_start_turn_with_bundle_on_non_isolated_agent_is_refused_before_verifying_handle(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The isolation check fires BEFORE handle verification — proven with a bad
    handle: if the isolation check ran second, this handle would fail
    ``bundle_handle.verify`` first and raise "bundle not found" instead. Only
    checking isolation FIRST produces "bundle requires an isolated agent" here.
    Also proven by a mutation: moving the isolation check after
    ``bundle_handle.verify`` makes the metadata_calls assertion below fail too,
    since a wrong-tenant handle would then be rejected before ever reaching
    this assertion's message check."""
    metadata_calls: list[str] = []
    router = _agent_and_env_router()  # NOT isolated — no daimon_isolated metadata
    router.add(
        "GET",
        r"/v1/files/([^/]+)",
        lambda _r, m: (metadata_calls.append(m.group(1)), httpx.Response(200))[1],
    )
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)
    runtime.settings.mcp.jwt_secret = SecretStr(_BUNDLE_SECRET)
    auth = _auth()
    handle = _mint_bundle(tenant_id=uuid.uuid4())  # a BAD handle — proves the order

    with pytest.raises(ToolError, match="bundle requires an isolated agent"):
        await _start_turn_impl(runtime, auth, "hi", handle)

    assert metadata_calls == [], (
        "the isolation check must fire before the handle is ever verified against the Files API"
    )


async def test_start_turn_with_bundle_when_jwt_secret_unset_is_refused(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """An unverifiable handle (no configured secret) must never be accepted."""
    router = _isolated_agent_and_env_router()
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)
    assert runtime.settings.mcp.jwt_secret is None
    auth = _auth()
    handle = _mint_bundle()

    with pytest.raises(ToolError, match="not set up"):
        await _start_turn_impl(runtime, auth, "hi", handle)


@pytest.fixture
def sender_workers(monkeypatch: pytest.MonkeyPatch) -> list[asyncio.Task[bool]]:
    """Capture the real sender workers so each oracle scenario drains its own tasks."""
    from daimon.adapters.mcp.tools import _agent_chat_safety

    workers: list[asyncio.Task[bool]] = []

    def watch(*args: Any, **kwargs: Any) -> asyncio.Task[bool]:
        worker = _agent_chat_safety.watch_turn(*args, **kwargs)
        workers.append(worker)
        return worker

    monkeypatch.setattr("daimon.adapters.mcp.tools.agent_chat.watch_turn", watch)
    return workers


async def test_start_turn_returns_the_accepted_events_boundary(
    db_session_factory: async_sessionmaker[AsyncSession],
    sender_workers: list[asyncio.Task[bool]],
) -> None:
    """turn_event_id comes from events.send's data[0]; turn_started_at from the
    caller's own clock, captured before the send, not from the echo.

    Also proves branch B (no ``bundle``) is untouched by the 21-07 bundle
    branch: ``create_session`` still receives the full vault/repo/env
    argument set, not the isolated path's stripped-down call.
    """
    call_order: list[str] = []
    fixed_at = dt.datetime(2026, 9, 1, 10, 0, tzinfo=dt.UTC)

    def now() -> dt.datetime:
        call_order.append("now")
        return fixed_at

    router = _agent_and_env_router()

    def on_send(_r: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        call_order.append("send")
        return send_events_response(
            data=[
                BetaManagedAgentsUserMessageEvent(
                    id="sevt_boundary_001",
                    content=[BetaManagedAgentsTextBlock(type="text", text="hi")],
                    type="user.message",
                    processed_at=None,
                ).model_dump(mode="json")
            ]
        )

    router.add("POST", r"/v1/sessions/([^/]+)/events", on_send)
    router.add("GET", r"/v1/sessions/([^/]+)/events/stream", _no_news_stream)
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)
    auth = _auth()
    fake_session = ma_session(
        id="ses_test001", agent_id=_MA_AGENT_ID, environment_id=_ENV_ID, status="running"
    )

    router.add(
        "GET",
        r"/v1/sessions/([^/]+)$",
        lambda _r, _m: httpx.Response(
            200,
            json=fake_session.model_copy(update={"status": "terminated"}).model_dump(mode="json"),
        ),
    )

    with patch(
        "daimon.adapters.mcp.tools.agent_chat.create_session",
        new=AsyncMock(return_value=fake_session),
    ) as mock_create_session:
        result = await _start_turn_impl(runtime, auth, "hi", now=now)
        (worker,) = sender_workers
        assert await asyncio.wait_for(worker, 5), "the sender's worker must finish before recording"

    assert result["turn_event_id"] == "sevt_boundary_001", (
        f"turn_event_id should be the send response's accepted event id; got {result!r}"
    )
    assert result["turn_started_at"] == fixed_at.isoformat(), (
        f"turn_started_at should be the injected pre-send clock, isoformat()'d; got {result!r}"
    )
    assert call_order == ["now", "send"], (
        f"the clock must be read BEFORE events.send, not after; got {call_order!r}"
    )
    assert mock_create_session.await_args is not None, "create_session should be awaited once"
    call_kwargs = mock_create_session.await_args.kwargs
    assert set(call_kwargs) == {
        "agent",
        "environment",
        "private_dm_id",
        "shared_memory_read_only",
        "mcp_settings",
        "settings",
        "account_id",
        "tenant_id",
        "agent_uuid",
        "session_factory",
        "fernet",
        "app_session_unmapped",
        "agent_chat",
        "relay_chat_grant",
        "tool_safety",
        "toolset",
        "identity",
        "github_fallback_pat",
        "github_app_id",
        "github_app_private_key",
        "agent_github_app",
        "github_mcp_router",
        "billing_exempt",
        "memory_read_only",
        "budget_channel_id",
        "origin_channel_id",
        "origin_seal_ids",
        "personal_memory",
        "before_create",
        "legacy_memory_servers",
    }, f"the non-bundle path must keep passing its full argument set; got {sorted(call_kwargs)!r}"
    assert call_kwargs["app_session_unmapped"] is True
    assert call_kwargs["settings"] is runtime.settings
    assert call_kwargs["personal_memory"] is False, (
        "an agent key is the agent, not a verified person: shared memory only"
    )


@pytest.mark.parametrize("billed", [True, False], ids=["billed", "unbilled"])
async def test_continue_turn_gates_on_the_sessions_own_budget_channel(billed: bool) -> None:
    """A billed follow-up is charged to the session's budget channel, so that channel's
    spent budget refuses it whatever channel the caller's key names. An unbilled caller
    is never gated, as in admission."""
    sent: list[str] = []
    session = ma_session(
        id="ses_test001",
        agent_id=_MA_AGENT_ID,
        environment_id=_ENV_ID,
        status="idle",
        metadata={
            "daimon_agent_chat": "true",
            MA_METADATA_KEY_ACCOUNT: str(_ACCOUNT_ID),
            MA_METADATA_KEY_BUDGET_CHANNEL: "chan-spent",
        },
    ).model_dump(mode="json")
    router = MARouter()
    router.add_agent(ma_agent(id=_MA_AGENT_ID, tenant_id=_TENANT_ID))
    router.add("GET", r"/v1/sessions/([^/]+)/events", lambda _r, _m: list_response([]))
    router.add("GET", r"/v1/sessions/([^/]+)", lambda _r, _m: httpx.Response(200, json=session))
    router.add(
        "POST",
        r"/v1/sessions/([^/]+)/events",
        lambda _r, _m: (
            sent.append("send")
            or send_events_response(
                data=[
                    BetaManagedAgentsUserMessageEvent(
                        id="sevt_followup",
                        content=[BetaManagedAgentsTextBlock(type="text", text="again")],
                        type="user.message",
                        processed_at=None,
                    ).model_dump(mode="json")
                ]
            )
        ),
    )
    gate = AsyncMock(return_value=True)
    auth = replace(_auth(), platform="discord", platform_user_id="u-1") if billed else _auth()
    runtime = _runtime(build_fake_anthropic(router.dispatch))

    # A Discord caller's follow-up reads the room rule (`place_github`); this test has no DB.
    keep = AsyncMock(return_value=KEEP_GITHUB)
    with (
        patch("daimon.core.spend_gate.is_over_channel_budget", gate),
        patch("daimon.adapters.mcp.tools.agent_chat.place_github", keep),
    ):
        if not billed:
            await _continue_turn_impl(runtime, auth, "ses_test001", "again")
            assert gate.await_count == 0 and sent == ["send"], "an unbilled caller is not gated"
            return
        with pytest.raises(ToolError, match="used its spending budget"):
            await _continue_turn_impl(runtime, auth, "ses_test001", "again")

    assert gate.await_args is not None and gate.await_args.kwargs["channel_id"] == "chan-spent"
    assert sent == [], "a refused follow-up must never reach the session"
    assert keep.await_args is not None, "an existing handle is judged again on each follow-up"
    assert {k: keep.await_args.kwargs[k] for k in ("platform", "channel_id", "user_id")} == {
        "platform": "discord",
        "channel_id": None,
        "user_id": "u-1",
    }


@pytest.mark.parametrize("touch_result", [None, True], ids=["mapped-vault", "unmapped-vault"])
async def test_continue_turn_returns_boundary_from_its_own_send(
    touch_result: bool | None,
    sender_workers: list[asyncio.Task[bool]],
) -> None:
    """continue_turn's turn_event_id is THIS send's accepted event, not session
    history; turn_started_at is the caller's own clock, captured before THIS
    send, not the echo's timestamp (the live API never populates one on the
    echo)."""
    call_order: list[str] = []
    own_clock_at = dt.datetime(2026, 9, 1, 11, 0, tzinfo=dt.UTC)

    def now() -> dt.datetime:
        call_order.append("now")
        return own_clock_at

    sent = False
    router = MARouter()
    router.add_agent(ma_agent(id=_MA_AGENT_ID, tenant_id=_TENANT_ID))
    router.add("GET", r"/v1/sessions/([^/]+)/events", lambda _r, _m: list_response([]))
    router.add("GET", r"/v1/sessions/([^/]+)/events/stream", _no_news_stream)
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(
            200, json=_session_json(status="terminated" if sent else "idle")
        ),
    )

    def on_send(_r: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        nonlocal sent
        sent = True
        call_order.append("send")
        return send_events_response(
            data=[
                BetaManagedAgentsUserMessageEvent(
                    id="sevt_continue_boundary",
                    content=[BetaManagedAgentsTextBlock(type="text", text="again")],
                    type="user.message",
                    processed_at=None,
                ).model_dump(mode="json")
            ]
        )

    router.add("POST", r"/v1/sessions/([^/]+)/events", on_send)
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client)
    auth = _auth()

    with patch(
        "daimon.adapters.mcp.tools.agent_chat.touch_unmapped_app_session",
        new=AsyncMock(return_value=touch_result),
    ) as touch_app:
        result = await _continue_turn_impl(runtime, auth, "ses_test001", "again", now=now)
        (worker,) = sender_workers
        assert await asyncio.wait_for(worker, 5), "the sender's worker must finish before recording"

    assert result == {
        "handle": "ses_test001",
        "turn_event_id": "sevt_continue_boundary",
        "turn_started_at": own_clock_at.isoformat(),
    }
    assert call_order == ["now", "send"], (
        f"the clock must be read BEFORE events.send, not after; got {call_order!r}"
    )
    assert touch_app.await_args is not None
    assert touch_app.await_args.kwargs == {"session_id": "ses_test001"}


async def test_continue_turn_on_a_claude_session_whose_agent_moved_answers_agent_changed(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db, id=_TENANT_ID, workspace_id="moved-agent")
        await make_account(db, tenant=tenant, id=_ACCOUNT_ID)
        await agent_backends.put_revision(
            db,
            tenant_id=_TENANT_ID,
            agent_id=_AGENT_UUID,
            local=1,
            backend="selfhosted",
            digest="d",
            previous_local=None,
            agent_name="test-agent",
            preview_digest="d",
        )
    sends: list[str] = []
    router = MARouter()
    router.add_agent(ma_agent(id=_MA_AGENT_ID, tenant_id=_TENANT_ID))
    router.add(
        "GET", r"/v1/sessions/([^/]+)", lambda _r, _m: httpx.Response(200, json=_session_json())
    )
    router.add("POST", r"/v1/sessions/([^/]+)/events", lambda _r, _m: sends.append("send"))
    runtime = _runtime(build_fake_anthropic(router.dispatch), session_factory=db_session_factory)

    with pytest.raises(ToolError, match="This agent changed since this conversation started"):
        await _continue_turn_impl(runtime, _auth(), "ses_test001", "again")
    assert sends == [], "nothing is sent to the session it left"


async def test_continue_turn_rejects_a_closed_app_vault_before_send() -> None:
    router = MARouter()
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(200, json=_session_json(status="idle")),
    )
    sent: list[str] = []
    router.add(
        "POST",
        r"/v1/sessions/([^/]+)/events",
        lambda _r, _m: sent.append("sent") or httpx.Response(500),
    )
    runtime = _runtime(build_fake_anthropic(router.dispatch))
    with (
        patch(
            "daimon.adapters.mcp.tools.agent_chat.touch_unmapped_app_session",
            new=AsyncMock(return_value=False),
        ),
        pytest.raises(ToolError, match="conversation is closed"),
    ):
        await _continue_turn_impl(runtime, _auth(), "ses_test001", "again")
    assert sent == []


async def test_start_turn_raises_when_send_accepts_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A send response with data=None means nothing was accepted — not a started turn."""
    router = _agent_and_env_router()
    router.add(
        "POST",
        r"/v1/sessions/([^/]+)/events",
        lambda _r, _m: send_events_response(data=None),
    )
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)
    auth = _auth()
    fake_session = ma_session(
        id="ses_test001", agent_id=_MA_AGENT_ID, environment_id=_ENV_ID, status="running"
    )

    with (
        patch(
            "daimon.adapters.mcp.tools.agent_chat.create_session",
            new=AsyncMock(return_value=fake_session),
        ),
        pytest.raises(ToolError, match="send returned no accepted event"),
    ):
        await _start_turn_impl(runtime, auth, "hi")


async def test_start_turn_ignores_the_echos_processed_at_even_when_present(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """turn_started_at never reads the echo's processed_at, present or absent.

    The live API always echoes ``processed_at=None`` on the send response (a
    timestamp appears only ~0.5s later, once the agent starts on the event),
    so the boundary's clock can only ever be the caller's own, captured
    before the send. This test pins a non-None processed_at on the fake echo
    specifically to prove it is never read.
    """
    injected_at = dt.datetime(2026, 9, 1, 12, 0, tzinfo=dt.UTC)
    echoed_processed_at = dt.datetime(1999, 1, 1, tzinfo=dt.UTC)
    router = _agent_and_env_router()
    router.add(
        "POST",
        r"/v1/sessions/([^/]+)/events",
        lambda _r, _m: send_events_response(
            data=[
                BetaManagedAgentsUserMessageEvent(
                    id="sevt_no_timestamp",
                    content=[BetaManagedAgentsTextBlock(type="text", text="hi")],
                    type="user.message",
                    processed_at=echoed_processed_at,
                ).model_dump(mode="json")
            ]
        ),
    )
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)
    auth = _auth()
    fake_session = ma_session(
        id="ses_test001", agent_id=_MA_AGENT_ID, environment_id=_ENV_ID, status="running"
    )

    with patch(
        "daimon.adapters.mcp.tools.agent_chat.create_session",
        new=AsyncMock(return_value=fake_session),
    ):
        result = await _start_turn_impl(runtime, auth, "hi", now=lambda: injected_at)

    assert result["turn_event_id"] == "sevt_no_timestamp"
    assert result["turn_started_at"] == injected_at.isoformat(), (
        "turn_started_at must be the injected clock, never the echo's processed_at"
    )


async def test_list_events_forwards_created_at_gte_and_types() -> None:
    """created_at_gte and types both reach the SDK request when given."""
    captured: list[httpx.Request] = []

    def on_events(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        captured.append(req)
        return httpx.Response(200, json={"data": [], "next_page": None})

    router = MARouter()
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(200, json=_session_json(status="idle")),
    )
    router.add("GET", r"/v1/sessions/([^/]+)/events", on_events)
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client)
    auth = _auth()

    await _list_events_impl(
        runtime,
        auth,
        "ses_test001",
        None,
        None,
        "asc",
        "2026-09-01T10:00:00Z",
        ["agent.message", "session.status_idle"],
    )

    assert len(captured) == 1, f"expected exactly one events.list call; got {len(captured)}"
    query = captured[0].url.params
    assert query.get("created_at[gte]") == "2026-09-01T10:00:00Z", (
        f"created_at_gte should reach the wire as created_at[gte]; got {dict(query)!r}"
    )
    assert query.get_list("types[]") == ["agent.message", "session.status_idle"], (
        f"types should reach the wire as repeated types[] params; got {dict(query)!r}"
    )


async def test_list_events_forwards_neither_when_not_given() -> None:
    """Without created_at_gte/types, neither key reaches the SDK request (conditional, like page/limit/order)."""
    captured: list[httpx.Request] = []

    def on_events(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        captured.append(req)
        return httpx.Response(200, json={"data": [], "next_page": None})

    router = MARouter()
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(200, json=_session_json(status="idle")),
    )
    router.add("GET", r"/v1/sessions/([^/]+)/events", on_events)
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client)
    auth = _auth()

    await _list_events_impl(runtime, auth, "ses_test001", None, None, None)

    assert len(captured) == 1
    query = captured[0].url.params
    assert "created_at[gte]" not in query, (
        f"unset created_at_gte must not be forwarded; got {dict(query)!r}"
    )
    assert "types[]" not in query, f"unset types must not be forwarded; got {dict(query)!r}"


async def test_archive_my_session_rejects_a_sibling_agents_session_and_issues_no_archive_call() -> (
    None
):
    """Ownership is checked before archiving — a sibling's session is refused with
    zero archive calls (T-21-05-A)."""
    archive_calls: list[str] = []

    def on_archive(_req: httpx.Request, m: re.Match[str]) -> httpx.Response:
        archive_calls.append(m.group(1))
        return httpx.Response(
            200,
            json=_session_json(
                session_id="ses_sibling", agent_id="ag_sibling", status="terminated"
            ),
        )

    router = _sibling_tenant_agents_router()
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(
            200,
            json=_session_json(session_id="ses_sibling", agent_id="ag_sibling", status="idle"),
        ),
    )
    router.add("POST", r"/v1/sessions/([^/]+)/archive", on_archive)
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client)
    auth = _auth()

    with pytest.raises(ToolError, match="conversation not found"):
        await _archive_my_session_impl(runtime, auth, "ses_sibling")

    assert archive_calls == [], "a rejected ownership check must issue no archive call"


async def test_archive_my_session_archives_an_owned_session_exactly_once() -> None:
    """An owned session is archived with exactly one call to the archive endpoint."""
    archive_calls: list[str] = []

    def on_archive(_req: httpx.Request, m: re.Match[str]) -> httpx.Response:
        archive_calls.append(m.group(1))
        return httpx.Response(200, json=_session_json(status="terminated"))

    router = MARouter()
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(200, json=_session_json(status="idle")),
    )
    router.add("POST", r"/v1/sessions/([^/]+)/archive", on_archive)
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client)
    auth = _auth()

    with patch(
        "daimon.adapters.mcp.tools.agent_chat.close_headless_app_session",
        new=AsyncMock(),
    ) as close_app:
        result = await _archive_my_session_impl(runtime, auth, "ses_test001")

    assert result == {"handle": "ses_test001", "archived": "true"}
    assert archive_calls == ["ses_test001"], (
        f"expected exactly one archive call; got {archive_calls!r}"
    )
    close_app.assert_awaited_once_with(
        runtime.client,
        runtime.session_factory,
        session_id="ses_test001",
        fernet=runtime.fernet,
    )


# ---------------------------------------------------------------------------
# cancel_turn — one unconditional interrupt, then report status
# ---------------------------------------------------------------------------


async def test_cancel_turn_sends_exactly_one_user_interrupt_event() -> None:
    """The send the fake receives has exactly one event, and its type is
    ``user.interrupt`` — asserted on the captured request body."""
    captured: list[dict[str, Any]] = []

    def on_send(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        captured.append(json_body(req))
        return send_events_response(data=[])

    router = MARouter()
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(200, json=_session_json(status="running")),
    )
    router.add("POST", r"/v1/sessions/([^/]+)/events", on_send)
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client)
    auth = _auth()

    await _cancel_turn_impl(runtime, auth, "ses_test001")

    assert len(captured) == 1, f"expected exactly one send call; got {len(captured)}"
    assert captured[0]["events"] == [{"type": "user.interrupt"}], (
        f"cancel_turn must send exactly one user.interrupt event; got {captured[0]!r}"
    )


async def test_cancel_turn_issues_no_status_precheck_between_ownership_and_send() -> None:
    """No read-then-send race (T-21-06-B): the recorded call order is
    ownership-retrieve, send, status-retrieve — never an extra status read
    wedged in front of the send."""
    calls: list[str] = []

    def on_retrieve(_req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        calls.append("retrieve")
        return httpx.Response(200, json=_session_json(status="running"))

    def on_send(_req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        calls.append("send")
        return send_events_response(data=[])

    router = MARouter()
    router.add("GET", r"/v1/sessions/([^/]+)", on_retrieve)
    router.add("POST", r"/v1/sessions/([^/]+)/events", on_send)
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client)
    auth = _auth()

    result = await _cancel_turn_impl(runtime, auth, "ses_test001")

    assert calls == ["retrieve", "retrieve", "send", "retrieve"], (
        "expected ownership before and inside the fence, then unconditional send and status; "
        f"got {calls!r}"
    )
    assert result == {"handle": "ses_test001", "status": "running"}


async def test_cancel_turn_rejects_a_sibling_agents_session_and_issues_zero_sends() -> None:
    """Ownership is checked before any send — a sibling's session is refused
    with zero interrupt sends (T-21-06-A)."""
    send_calls: list[str] = []

    def on_send(_req: httpx.Request, m: re.Match[str]) -> httpx.Response:
        send_calls.append(m.group(1))
        return send_events_response(data=[])

    router = _sibling_tenant_agents_router()
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(
            200,
            json=_session_json(session_id="ses_sibling", agent_id="ag_sibling", status="running"),
        ),
    )
    router.add("POST", r"/v1/sessions/([^/]+)/events", on_send)
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client)
    auth = _auth()

    with pytest.raises(ToolError, match="conversation not found"):
        await _cancel_turn_impl(runtime, auth, "ses_sibling")

    assert send_calls == [], "a rejected ownership check must issue no interrupt send"


async def test_cancel_turn_on_already_idle_session_returns_idle_without_raising() -> None:
    """Sending an interrupt to an already-idle session is harmless — no raise."""
    router = MARouter()
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(200, json=_session_json(status="idle")),
    )
    router.add(
        "POST",
        r"/v1/sessions/([^/]+)/events",
        lambda _r, _m: send_events_response(data=[]),
    )
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client)
    auth = _auth()

    result = await _cancel_turn_impl(runtime, auth, "ses_test001")

    assert result == {"handle": "ses_test001", "status": "idle"}


# ---------------------------------------------------------------------------
# get_turn_cost — fold one turn's model-request events, pre-markup
# ---------------------------------------------------------------------------


def _cost_event(
    *,
    event_id: str,
    usage: BetaManagedAgentsSpanModelUsage,
    processed_at: dt.datetime,
) -> dict[str, Any]:
    """Build a real ``span.model_request_end`` event payload inline."""
    return BetaManagedAgentsSpanModelRequestEndEvent(
        id=event_id,
        model_request_start_id=f"{event_id}_start",
        model_usage=usage,
        processed_at=processed_at,
        type="span.model_request_end",
    ).model_dump(mode="json")


async def test_get_turn_cost_folds_events_to_the_same_figure_as_debit_amount_at_markup_one() -> (
    None
):
    """The fold equals sum(debit_amount(cost_of(usage, rates), markup=1)) over
    the same events — the pre-markup cross-check SPEC 1.4 asks for."""
    rates = MODEL_PRICING["claude-sonnet-4-6"]
    usage_a = ma_model_usage(input_tokens=1000, output_tokens=500)
    usage_b = ma_model_usage(
        input_tokens=2000,
        output_tokens=100,
        cache_creation_input_tokens=50,
        cache_read_input_tokens=10,
    )
    router = MARouter()
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(200, json=_session_json(status="idle")),
    )
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)/events",
        lambda _r, _m: list_response(
            [
                _cost_event(
                    event_id="sevt_cost_a",
                    usage=usage_a,
                    processed_at=dt.datetime(2026, 9, 1, 10, 0, 1, tzinfo=dt.UTC),
                ),
                _cost_event(
                    event_id="sevt_cost_b",
                    usage=usage_b,
                    processed_at=dt.datetime(2026, 9, 1, 10, 0, 2, tzinfo=dt.UTC),
                ),
            ]
        ),
    )
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client)
    auth = _auth()

    result = await _get_turn_cost_impl(
        runtime, auth, "ses_test001", "2026-09-01T10:00:00Z", "sevt_boundary"
    )

    expected = sum(
        (debit_amount(cost_of(usage, rates), markup=Decimal(1)) for usage in (usage_a, usage_b)),
        start=Decimal("0"),
    )
    assert result["cost_usd"] == str(expected), (
        f"fold should equal sum(debit_amount(cost_of(usage, rates), markup=1)); got {result!r}"
    )
    assert result["event_count"] == 2


async def test_get_turn_cost_when_the_session_runs_fast_uses_the_fast_price() -> None:
    usage = ma_model_usage(input_tokens=1000, output_tokens=500)
    fast = BetaManagedAgentsModelConfig(id=OPUS, speed="fast")
    event = _cost_event(
        event_id="sevt_cost_a",
        usage=usage,
        processed_at=dt.datetime(2026, 9, 1, 10, 0, 1, tzinfo=dt.UTC),
    )
    router = MARouter()
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(200, json=_session_json(status="idle", model=fast)),
    )
    router.add("GET", r"/v1/sessions/([^/]+)/events", lambda _r, _m: list_response([event]))
    runtime = _runtime(build_fake_anthropic(router.dispatch))

    result = await _get_turn_cost_impl(
        runtime, _auth(), "ses_test001", "2026-09-01T10:00:00Z", "sevt_boundary"
    )

    expected = debit_amount(cost_of(usage, MODEL_PRICING[OPUS_FAST]), markup=Decimal(1))
    assert result["cost_usd"] == str(expected), "a fast session costs its own tariff"


async def test_get_turn_cost_excludes_the_boundary_event_itself() -> None:
    """Events at or before ``turn_event_id`` are excluded: of three seeded
    events, one IS the boundary, so ``event_count`` is 2, not 3."""
    usage = ma_model_usage(input_tokens=100, output_tokens=50)
    router = MARouter()
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(200, json=_session_json(status="idle")),
    )
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)/events",
        lambda _r, _m: list_response(
            [
                _cost_event(
                    event_id="sevt_boundary",
                    usage=usage,
                    processed_at=dt.datetime(2026, 9, 1, 10, 0, 0, tzinfo=dt.UTC),
                ),
                _cost_event(
                    event_id="sevt_a",
                    usage=usage,
                    processed_at=dt.datetime(2026, 9, 1, 10, 0, 1, tzinfo=dt.UTC),
                ),
                _cost_event(
                    event_id="sevt_b",
                    usage=usage,
                    processed_at=dt.datetime(2026, 9, 1, 10, 0, 2, tzinfo=dt.UTC),
                ),
            ]
        ),
    )
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client)
    auth = _auth()

    result = await _get_turn_cost_impl(
        runtime, auth, "ses_test001", "2026-09-01T10:00:00Z", "sevt_boundary"
    )

    assert result["event_count"] == 2, (
        f"the boundary event itself must be excluded from the fold; got {result!r}"
    )


async def test_get_turn_cost_returns_none_but_still_counts_events_for_unpriced_model() -> None:
    """No pricing row -> cost_usd is None (never zero — zero would falsely
    claim the turn was free); event_count still counts the events (T-21-06-D)."""
    session_json = ma_session(
        id="ses_test001",
        agent_id=_MA_AGENT_ID,
        model="claude-unpriced-model-x",
        environment_id=_ENV_ID,
        metadata={"daimon_agent_chat": "true", MA_METADATA_KEY_ACCOUNT: str(_ACCOUNT_ID)},
    ).model_dump(mode="json")
    usage = ma_model_usage(input_tokens=100, output_tokens=50)
    router = MARouter()
    router.add(
        "GET", r"/v1/sessions/([^/]+)", lambda _r, _m: httpx.Response(200, json=session_json)
    )
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)/events",
        lambda _r, _m: list_response(
            [
                _cost_event(
                    event_id="sevt_unpriced",
                    usage=usage,
                    processed_at=dt.datetime(2026, 9, 1, 10, 0, 1, tzinfo=dt.UTC),
                )
            ]
        ),
    )
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client)
    auth = _auth()

    result = await _get_turn_cost_impl(
        runtime, auth, "ses_test001", "2026-09-01T10:00:00Z", "sevt_boundary"
    )

    assert result == {"cost_usd": None, "event_count": 1}, (
        f"an unpriced model must yield None cost while still counting events; got {result!r}"
    )


async def test_get_turn_cost_returns_a_real_zero_when_priced_model_has_no_events_yet() -> None:
    """A priced model with no span.model_request_end events yet returns a
    real zero — distinct from the unpriced None case."""
    router = MARouter()
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(200, json=_session_json(status="idle")),
    )
    router.add("GET", r"/v1/sessions/([^/]+)/events", lambda _r, _m: list_response([]))
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client)
    auth = _auth()

    result = await _get_turn_cost_impl(
        runtime, auth, "ses_test001", "2026-09-01T10:00:00Z", "sevt_boundary"
    )

    assert result == {"cost_usd": "0", "event_count": 0}, (
        f"a priced model with no events yet must return a real zero, not None; got {result!r}"
    )


async def test_get_turn_cost_counts_the_copies_claude_ran_each_at_its_own_model() -> None:
    """The recorded fan-out: six calls of the lead, three of each copy, and a web search by the
    lead and by a copy. The first turn's call of a copy the turn used again is not this turn's."""
    session = coordinator_session(
        metadata={"daimon_agent_chat": "true", MA_METADATA_KEY_ACCOUNT: str(_ACCOUNT_ID)}
    )
    ma = FanoutMA(session)
    copies = [e for events in ma.state.thread_events.values() for e in model_calls(events)]
    first_thread = next(iter(ma.state.thread_events.values()))
    first_thread.insert(
        0, {**copies[0], "id": "evt_earlier", "processed_at": "2026-10-31T12:00:00Z"}
    )
    first_thread += web_search("evt_copy_searched")
    ma.state.events[FANOUT] += web_search("evt_searched") + web_search("evt_lost", failed=True)
    auth = _auth(derive_agent_uuid(tenant_id=_TENANT_ID, ma_agent_id=str(session.agent.id)))

    result = await _get_turn_cost_impl(
        _runtime(ma.client), auth, FANOUT, "2026-10-31T12:33:00Z", "sevt_boundary"
    )

    def listed(events: list[dict[str, Any]], model: str) -> Decimal:
        calls = [BetaManagedAgentsSpanModelRequestEndEvent.model_validate(e) for e in events]
        prices = MODEL_PRICING[model]
        return sum(
            (debit_amount(cost_of(c.model_usage, prices), markup=Decimal(1)) for c in calls),
            Decimal(0),
        )

    total = listed(model_calls(recorded("fanout")), LEAD_MODEL) + listed(copies, CHILD_MODEL)
    total += 2 * AGENT_WEB_SEARCH_USD  # a failed search is free
    assert result == {"cost_usd": str(total), "event_count": 12}, "the lead's and the copies'"
    with pytest.raises(ToolError, match="Pass the one start_turn or continue_turn returned"):
        await _get_turn_cost_impl(_runtime(ma.client), auth, FANOUT, "yesterday", "sevt_boundary")


async def test_get_turn_cost_rejects_a_sibling_agents_session_and_lists_no_events() -> None:
    """Ownership is checked before any events read — a sibling's session is
    refused with zero events.list calls."""
    events_calls: list[str] = []

    def on_events(_req: httpx.Request, m: re.Match[str]) -> httpx.Response:
        events_calls.append(m.group(1))
        return list_response([])

    router = _sibling_tenant_agents_router()
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(
            200,
            json=_session_json(session_id="ses_sibling", agent_id="ag_sibling", status="idle"),
        ),
    )
    router.add("GET", r"/v1/sessions/([^/]+)/events", on_events)
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client)
    auth = _auth()

    with pytest.raises(ToolError, match="conversation not found"):
        await _get_turn_cost_impl(
            runtime, auth, "ses_sibling", "2026-09-01T10:00:00Z", "sevt_boundary"
        )

    assert events_calls == [], "a rejected ownership check must issue no events.list call"


# ---------------------------------------------------------------------------
# Task 8: AgentDescription platform fields and ask resume via handle
# ---------------------------------------------------------------------------


async def test_describe_agent_reports_platform_and_workspace_id(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """describe_agent surfaces the auth claim's platform and external_id as workspace_id."""
    client = build_fake_anthropic(_describe_agent_router().dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)
    auth = auth_identity(
        uuid.uuid4(),
        _TENANT_ID,
        role=Role.USER,
        agent_id=_AGENT_UUID,
        platform="discord",
        external_id="guild-1",
    )

    description = await _describe_agent_impl(runtime, auth)

    assert description.platform == "discord", f"got {description.platform!r}"
    assert description.workspace_id == "guild-1", f"got {description.workspace_id!r}"
    assert description.workspace is None, "the JWT surface has no workspace name to report"


async def test_ask_with_handle_continues_instead_of_starting(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """With a handle, ask sends continue_turn on that session and never creates a new one."""
    router = MARouter()
    router.add_agent(ma_agent(id=_MA_AGENT_ID, tenant_id=_TENANT_ID))
    router.add(
        "GET",
        r"/v1/agents",
        lambda _r, _m: list_response(
            [ma_agent_payload(id=_MA_AGENT_ID, name="test-agent", tenant_id=_TENANT_ID)]
        ),
    )
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, m: httpx.Response(200, json=_session_json(session_id=m.group(1), status="idle")),
    )
    sent: list[str] = []

    def _send(r: httpx.Request, m: re.Match[str]) -> httpx.Response:
        sent.append(m.group(1))
        return send_events_response(
            data=[
                BetaManagedAgentsUserMessageEvent(
                    id="sevt_continue_boundary",
                    content=[BetaManagedAgentsTextBlock(type="text", text="follow up")],
                    type="user.message",
                    processed_at=dt.datetime(2026, 6, 23, 0, 0, tzinfo=dt.UTC),
                ).model_dump(mode="json")
            ]
        )

    router.add("POST", r"/v1/sessions/([^/]+)/events", _send)
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)/events",
        lambda _r, _m: httpx.Response(
            200,
            json={"data": [_make_agent_message_event("done")], "next_page": None},
        ),
    )
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)

    with patch(
        "daimon.adapters.mcp.tools.agent_chat.create_session",
        new=AsyncMock(side_effect=AssertionError("must not create")),
    ):
        result = await _ask_impl(runtime, _auth(), "follow up", handle="sess_existing")

    assert result.handle == "sess_existing" and sent == ["sess_existing"], (
        f"got {result!r} sent={sent!r}"
    )
    assert result.message == "done", f"got {result.message!r}"


async def test_ask_with_handle_reads_only_this_turns_reply(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A resumed session is already idle and still holds the previous answer; ask must
    read from this turn's boundary, not the newest agent.message in the transcript."""
    router = MARouter()
    router.add_agent(ma_agent(id=_MA_AGENT_ID, tenant_id=_TENANT_ID))
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, m: httpx.Response(200, json=_session_json(session_id=m.group(1), status="idle")),
    )
    router.add(
        "POST",
        r"/v1/sessions/([^/]+)/events",
        lambda _r, _m: send_events_response(
            data=[
                BetaManagedAgentsUserMessageEvent(
                    id="sevt_continue_boundary",
                    content=[BetaManagedAgentsTextBlock(type="text", text="and then?")],
                    type="user.message",
                    processed_at=dt.datetime(2026, 6, 23, 0, 0, tzinfo=dt.UTC),
                ).model_dump(mode="json")
            ]
        ),
    )

    def _events(r: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        bounded = "created_at[gte]" in r.url.params
        text = "this turn" if bounded else "previous turn"
        return httpx.Response(
            200, json={"data": [_make_agent_message_event(text)], "next_page": None}
        )

    router.add("GET", r"/v1/sessions/([^/]+)/events", _events)
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client, session_factory=db_session_factory, environment_name=_ENV_NAME)

    result = await _ask_impl(runtime, _auth(), "and then?", handle="sess_existing")

    assert result.message == "this turn", (
        f"ask returned the transcript's newest message instead of this turn's: {result!r}"
    )


# ---------------------------------------------------------------------------
# Account scoping: an agent token reaches only its own account's sessions
# ---------------------------------------------------------------------------

_OTHER_ACCOUNT_ID = uuid.uuid4()


def _other_accounts_session_router(
    *, on_send: Any = None, on_archive: Any = None, on_events: Any = None
) -> MARouter:
    """One session of the caller's OWN agent, created by a different account."""
    router = MARouter()
    router.add(
        "GET",
        r"/v1/sessions/([^/]+)",
        lambda _r, _m: httpx.Response(
            200,
            json=_session_json(session_id="ses_other", status="idle", account_id=_OTHER_ACCOUNT_ID),
        ),
    )
    if on_send is not None:
        router.add("POST", r"/v1/sessions/([^/]+)/events", on_send)
    if on_archive is not None:
        router.add("POST", r"/v1/sessions/([^/]+)/archive", on_archive)
    if on_events is not None:
        router.add("GET", r"/v1/sessions/([^/]+)/events", on_events)
    return router


async def test_list_sessions_omits_other_accounts_sessions_of_the_same_agent() -> None:
    """Two members of a workspace share one agent; each member's token lists only
    the sessions that member started, never a teammate's."""
    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda _r, _m: list_response(
            [ma_agent_payload(id=_MA_AGENT_ID, name="test-agent", tenant_id=_TENANT_ID)]
        ),
    )
    router.add(
        "GET",
        r"/v1/sessions",
        lambda _r, _m: list_response(
            [
                _session_json(session_id="ses_mine", account_id=_ACCOUNT_ID),
                _session_json(session_id="ses_other", account_id=_OTHER_ACCOUNT_ID),
                _session_json(session_id="ses_untagged", account_id=None),
            ]
        ),
    )
    runtime = _runtime(build_fake_anthropic(router.dispatch))

    sessions = await _list_sessions_impl(runtime, _auth())

    assert [s.id for s in sessions] == ["ses_mine"]


async def test_get_my_session_rejects_another_accounts_session_of_the_same_agent() -> None:
    runtime = _runtime(build_fake_anthropic(_other_accounts_session_router().dispatch))

    with pytest.raises(ToolError, match="conversation not found"):
        await _get_session_impl(runtime, _auth(), "ses_other")


async def test_list_events_rejects_another_accounts_session_and_reads_no_transcript() -> None:
    event_reads: list[str] = []

    def on_events(_req: httpx.Request, m: re.Match[str]) -> httpx.Response:
        event_reads.append(m.group(1))
        return list_response([])

    router = _other_accounts_session_router(on_events=on_events)
    runtime = _runtime(build_fake_anthropic(router.dispatch))

    with pytest.raises(ToolError, match="conversation not found"):
        await _list_events_impl(runtime, _auth(), "ses_other", None, 100, "asc")

    assert event_reads == []


async def test_continue_and_cancel_reject_another_accounts_session_with_zero_sends() -> None:
    """A teammate's session runs with the teammate's vault; neither a follow-up
    message nor an interrupt may reach it from another member's token."""
    send_calls: list[str] = []

    def on_send(_req: httpx.Request, m: re.Match[str]) -> httpx.Response:
        send_calls.append(m.group(1))
        return send_events_response(data=[])

    router = _other_accounts_session_router(on_send=on_send)
    runtime = _runtime(build_fake_anthropic(router.dispatch))

    with pytest.raises(ToolError, match="conversation not found"):
        await _continue_turn_impl(runtime, _auth(), "ses_other", "hi")
    with pytest.raises(ToolError, match="conversation not found"):
        await _cancel_turn_impl(runtime, _auth(), "ses_other")

    assert send_calls == []


@pytest.mark.parametrize("private", [True, False])
@pytest.mark.parametrize("signed_in", [True, False], ids=["hub-login", "key"])
async def test_a_private_coding_tool_conversation_opens_only_to_its_signed_in_person(
    signed_in: bool, private: bool
) -> None:
    """The same account's key neither lists, reads, continues, stops nor archives it."""
    row = _session_json(session_id="ses_mine", status="idle")
    if private:
        row["metadata"]["daimon_private_dm"] = f"person:{_ACCOUNT_ID}"
    touched: list[str] = []

    def touch(_req: httpx.Request, m: re.Match[str]) -> httpx.Response:
        touched.append(m.group(1))
        return list_response([])

    router = MARouter()
    agent = ma_agent_payload(id=_MA_AGENT_ID, name="test-agent", tenant_id=_TENANT_ID)
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response([agent]))
    router.add("GET", r"/v1/sessions", lambda _r, _m: list_response([row]))
    router.add("GET", r"/v1/sessions/([^/]+)", lambda _r, _m: httpx.Response(200, json=row))
    router.add("GET", r"/v1/sessions/([^/]+)/events", touch)
    runtime = _runtime(build_fake_anthropic(router.dispatch))
    auth = replace(_auth(), signed_in_person=signed_in)

    listed = [s.id for s in await _list_sessions_impl(runtime, auth)]
    if signed_in or not private:
        assert listed == ["ses_mine"]
        await _list_events_impl(runtime, auth, "ses_mine", None, 100, "asc")
        assert touched == ["ses_mine"]
        return
    assert listed == []
    for refused in (
        _get_session_impl(runtime, auth, "ses_mine"),
        _list_events_impl(runtime, auth, "ses_mine", None, 100, "asc"),
        _continue_turn_impl(runtime, auth, "ses_mine", "hi"),
        _cancel_turn_impl(runtime, auth, "ses_mine"),
        _archive_my_session_impl(runtime, auth, "ses_mine"),
    ):
        with pytest.raises(ToolError, match="conversation not found"):
            await refused
    assert touched == []


async def test_archive_my_session_rejects_another_accounts_session_with_no_archive() -> None:
    archive_calls: list[str] = []

    def on_archive(_req: httpx.Request, m: re.Match[str]) -> httpx.Response:
        archive_calls.append(m.group(1))
        return httpx.Response(200, json=_session_json(status="terminated"))

    router = _other_accounts_session_router(on_archive=on_archive)
    runtime = _runtime(build_fake_anthropic(router.dispatch))

    with pytest.raises(ToolError, match="conversation not found"):
        await _archive_my_session_impl(runtime, _auth(), "ses_other")

    assert archive_calls == []


@pytest.mark.parametrize("tool_name", ["start_turn", "ask"])
async def test_turn_tools_refuse_an_invoker_outside_the_allowlist_before_creating_session(
    db_session_factory: async_sessionmaker[AsyncSession],
    tool_name: str,
) -> None:
    """SYS-047: a platform member the tenant's invoker allowlist leaves out can't
    drive the agent headlessly either -- refused before balance or MA."""
    tenant_id = uuid.uuid4()
    async with db_session_factory() as session, session.begin():
        tenant = await make_tenant(
            session, platform="discord", workspace_id=str(tenant_id), id=tenant_id
        )
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, tenant=tenant, account=account, platform="discord", external_id="guest"
        )
        await set_access_policy(
            session, tenant_id=tenant_id, policy=TenantAccessPolicy(invoker_user_ids=("staff",))
        )

    agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=_MA_AGENT_ID)
    token = "guest-agent-token"
    claims: dict[str, str] = {
        "sub": str(account.id),
        "tenant_id": str(tenant_id),
        "role": "user",
        "agent_id": str(agent_uuid),
        "platform_user_id": "guest",
        "client_id": "test",
    }
    mcp = FastMCP(name="admission-invoker", auth=StaticTokenVerifier(tokens={token: claims}))
    identity = production_identity_middleware(db_session_factory)
    mcp.add_middleware(identity)
    mcp.add_transform(Visibility(False, tags={"agent-chat"}))
    runtime = _runtime(
        build_fake_anthropic(MARouter().dispatch), session_factory=db_session_factory
    )
    register_agent_chat_tools(mcp, runtime, billing_config=None)

    with patch(
        "daimon.adapters.mcp.tools.agent_chat.create_session", new=AsyncMock()
    ) as mock_create_session:
        result = await call_mcp_tool(
            mcp.http_app(), token=token, name=tool_name, arguments={"message": "hello"}
        )
    # Audit rows are written in the background; drain them before the next test wipes.
    await identity.drain_audit()

    payload = result.get("result", result)
    assert isinstance(payload, dict) and payload.get("isError"), (
        f"{tool_name} must refuse a caller outside the allowlist; got {result!r}"
    )
    content = str(payload.get("content"))
    assert "TERMINAL ERROR" in content and "list of people" in content, content
    mock_create_session.assert_not_awaited()


@pytest.mark.parametrize(
    ("tool_name", "handle"),
    [
        ("start_turn", None),
        ("ask", None),
        ("ask", "ses_existing"),
        ("continue_turn", "ses_existing"),
    ],
    ids=["start_turn", "ask-new", "ask-resume", "continue_turn"],
)
async def test_turn_tools_refuse_a_pinned_agent_before_creating_session(
    db_session_factory: async_sessionmaker[AsyncSession],
    tool_name: str,
    handle: str | None,
) -> None:
    """An operator pinned the agent to its client's channels; an agent key must not
    drive it from outside them (an MCP turn runs in no channel), on a new session
    or on one it already had: the policy is read afresh on every call."""
    tenant_id = uuid.uuid4()
    async with db_session_factory() as session, session.begin():
        tenant = await make_tenant(
            session, platform="discord", workspace_id=str(tenant_id), id=tenant_id
        )
        account = await make_account(session, tenant=tenant)
        await set_access_policy(
            session,
            tenant_id=tenant_id,
            policy=TenantAccessPolicy(agent_channel_pins={"acme-project": ("c-acme",)}),
        )

    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda _r, _m: list_response(
            [ma_agent_payload(id=_MA_AGENT_ID, name="acme-project", tenant_id=tenant_id)]
        ),
    )
    sends: list[str] = []

    def on_send(_req: httpx.Request, m: re.Match[str]) -> httpx.Response:
        sends.append(m.group(1))
        return send_events_response(data=[])

    router.add("POST", r"/v1/sessions/([^/]+)/events$", on_send)

    agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=_MA_AGENT_ID)
    token = "member-agent-token"
    claims: dict[str, str] = {
        "sub": str(account.id),
        "tenant_id": str(tenant_id),
        "role": "user",
        "agent_id": str(agent_uuid),
        "platform_user_id": "member",
        "client_id": "test",
    }
    mcp = FastMCP(name="admission-pin", auth=StaticTokenVerifier(tokens={token: claims}))
    identity = production_identity_middleware(db_session_factory)
    mcp.add_middleware(identity)
    mcp.add_transform(Visibility(False, tags={"agent-chat"}))
    runtime = _runtime(build_fake_anthropic(router.dispatch), session_factory=db_session_factory)
    register_agent_chat_tools(mcp, runtime, billing_config=None)

    arguments: dict[str, str] = {"message": "list the repos you can push to"}
    if handle is not None:
        arguments["handle"] = handle
    with patch(
        "daimon.adapters.mcp.tools.agent_chat.create_session", new=AsyncMock()
    ) as mock_create_session:
        result = await call_mcp_tool(
            mcp.http_app(), token=token, name=tool_name, arguments=arguments
        )
    # Audit rows are written in the background; drain them before the next test wipes.
    await identity.drain_audit()

    payload = result.get("result", result)
    assert isinstance(payload, dict) and payload.get("isError"), (
        f"{tool_name} must refuse a pinned agent; got {result!r}"
    )
    assert "rule runs it only in certain channels" in str(payload.get("content"))
    mock_create_session.assert_not_awaited()
    assert sends == []
    async with db_session_factory() as session:
        audited = await list_events(session, tenant_id=tenant_id)
    assert [(row.operation, row.reason) for row in audited if row.tool_name == tool_name] == [
        ("run_agent", "authz:runs_elsewhere")
    ], "the refusal is audited as a pin denial"


async def _seal_tenant(
    db_session_factory: async_sessionmaker[AsyncSession], *, sealed: tuple[str, ...]
) -> None:
    async with db_session_factory() as session, session.begin():
        await make_tenant(session, platform="discord", workspace_id=str(_TENANT_ID), id=_TENANT_ID)
        await set_access_policy(
            session, tenant_id=_TENANT_ID, policy=TenantAccessPolicy(sealed_channel_ids=sealed)
        )


def _bound_auth(channel_id: str | None) -> AuthIdentity:
    return replace(_auth(), platform="discord", bound_channel_id=channel_id)


@pytest.mark.parametrize(
    ("bound", "seal"),
    [("c-1", frozenset({"c-1"})), ("c-2", frozenset()), (None, frozenset())],
    ids=["bound-sealed", "bound-open", "unbound"],
)
async def test_start_turn_opens_a_bound_keys_session_in_its_channel(
    db_session_factory: async_sessionmaker[AsyncSession],
    bound: str | None,
    seal: frozenset[str],
) -> None:
    """Origin, budget channel and seal follow the key's channel; an unbound key gets none."""
    await _seal_tenant(db_session_factory, sealed=("c-1",))
    router = _agent_and_env_router()
    router.add("POST", r"/v1/sessions/([^/]+)/events", _boundary_send_response)
    runtime = _runtime(
        build_fake_anthropic(router.dispatch),
        session_factory=db_session_factory,
        environment_name=_ENV_NAME,
    )
    create = AsyncMock(
        return_value=ma_session(
            id="ses_test001", agent_id=_MA_AGENT_ID, environment_id=_ENV_ID, status="running"
        )
    )

    with patch("daimon.adapters.mcp.tools.agent_chat.create_session", new=create):
        await _start_turn_impl(runtime, _bound_auth(bound), "hi")

    assert create.await_args is not None
    kwargs = create.await_args.kwargs
    assert (kwargs["budget_channel_id"], kwargs["origin_channel_id"]) == (bound, bound)
    assert kwargs["origin_seal_ids"] == seal
    assert kwargs["memory_read_only"] is bool(seal), "a sealed channel's memory is read-only"


async def test_the_agents_an_entry_lists_make_no_chat_private(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Only a connection the agent can use for the person does (test_agent_company_data)."""
    await _seal_tenant(db_session_factory, sealed=())
    router = _agent_and_env_router()
    router.add("POST", r"/v1/sessions/([^/]+)/events", _boundary_send_response)
    runtime = _runtime(
        build_fake_anthropic(router.dispatch),
        session_factory=db_session_factory,
        environment_name=_ENV_NAME,
    )
    receiver = _personal_receiver("company", "https://company.example/mcp", agents=["test-agent"])
    configured = _personal_registration_settings([receiver])
    runtime.settings.mcp = configured.mcp
    runtime.settings.hub = configured.hub
    runtime.settings.mcp_identity = configured.mcp_identity
    auth = replace(_bound_auth(None), external_id="19", signed_in_person=True)
    create = AsyncMock(
        return_value=ma_session(
            id="ses_test001", agent_id=_MA_AGENT_ID, environment_id=_ENV_ID, status="running"
        )
    )
    with patch("daimon.adapters.mcp.tools.agent_chat.create_session", new=create):
        await _start_turn_impl(runtime, auth, "hi")
    assert create.await_args is not None
    kwargs = create.await_args.kwargs
    assert not kwargs.get("shared_memory_read_only")
    assert kwargs.get("private_dm_id") is None


@pytest.mark.parametrize(
    ("pinned_to", "read_only"),
    [(("c-1",), False), (("c-1", "c-2"), True)],
    ids=["own-agent", "pinned-wider"],
)
async def test_start_turn_keeps_memory_writable_for_an_isolated_channels_own_agent(
    db_session_factory: async_sessionmaker[AsyncSession],
    pinned_to: tuple[str, ...],
    read_only: bool,
) -> None:
    """A key bound to isolated C running C's own agent keeps memory writable, as a
    chat turn there does; an agent pinned beyond C is not C's own and reads only."""
    async with db_session_factory() as session, session.begin():
        await make_tenant(session, platform="discord", workspace_id=str(_TENANT_ID), id=_TENANT_ID)
        await set_access_policy(
            session,
            tenant_id=_TENANT_ID,
            policy=TenantAccessPolicy(
                sealed_channel_ids=("c-1",),
                isolated_channel_ids=("c-1",),
                agent_channel_pins={"test-agent": pinned_to},
            ),
        )
    router = _agent_and_env_router()
    router.add("POST", r"/v1/sessions/([^/]+)/events", _boundary_send_response)
    runtime = _runtime(
        build_fake_anthropic(router.dispatch),
        session_factory=db_session_factory,
        environment_name=_ENV_NAME,
    )
    create = AsyncMock(
        return_value=ma_session(
            id="ses_test001", agent_id=_MA_AGENT_ID, environment_id=_ENV_ID, status="running"
        )
    )

    with patch("daimon.adapters.mcp.tools.agent_chat.create_session", new=create):
        await _start_turn_impl(runtime, _bound_auth("c-1"), "hi")

    assert create.await_args is not None
    kwargs = create.await_args.kwargs
    assert kwargs["origin_seal_ids"] == frozenset({"c-1"}), "the session is sealed either way"
    assert kwargs["memory_read_only"] is read_only, "only C's own agent keeps memory writable"


async def test_start_turn_seals_a_bound_keys_session_sealed_during_the_recheck(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The seal is read at the moment of the create, after the re-check, as
    `reauthorize` reads one for a platform turn: a seal saved meanwhile is stamped."""
    await _seal_tenant(db_session_factory, sealed=())
    router = _agent_and_env_router()
    router.add("POST", r"/v1/sessions/([^/]+)/events", _boundary_send_response)
    runtime = _runtime(
        build_fake_anthropic(router.dispatch),
        session_factory=db_session_factory,
        environment_name=_ENV_NAME,
    )
    create = AsyncMock(
        return_value=ma_session(
            id="ses_test001", agent_id=_MA_AGENT_ID, environment_id=_ENV_ID, status="running"
        )
    )

    async def seal_meanwhile() -> None:
        async with db_session_factory() as session, session.begin():
            await set_access_policy(
                session,
                tenant_id=_TENANT_ID,
                policy=TenantAccessPolicy(sealed_channel_ids=("c-1",)),
            )

    with patch("daimon.adapters.mcp.tools.agent_chat.create_session", new=create):
        await _start_turn_impl(runtime, _bound_auth("c-1"), "hi", recheck=seal_meanwhile)

    assert create.await_args is not None
    kwargs = create.await_args.kwargs
    assert kwargs["origin_seal_ids"] == frozenset({"c-1"}), "a seal saved meanwhile is stamped"
    assert kwargs["memory_read_only"] is True, "and the session's memory mounts read-only"


async def test_start_turn_with_bundle_stamps_a_bound_keys_channel(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _seal_tenant(db_session_factory, sealed=("c-1",))
    create_bodies: list[dict[str, Any]] = []

    def on_create(request: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        create_bodies.append(json_body(request))
        return httpx.Response(200, json=_session_json(status="running"))

    router = _isolated_agent_and_env_router()
    router.add("POST", r"/v1/sessions", on_create)
    router.add(
        "GET",
        r"/v1/files/([^/]+)",
        lambda _r, m: httpx.Response(200, json=_file_metadata_payload(m.group(1))),
    )
    router.add("POST", r"/v1/sessions/([^/]+)/events", _boundary_send_response)
    runtime = _runtime(
        build_fake_anthropic(router.dispatch),
        session_factory=db_session_factory,
        environment_name=_ENV_NAME,
    )
    runtime.settings.mcp.jwt_secret = SecretStr(_BUNDLE_SECRET)

    await _start_turn_impl(runtime, _bound_auth("c-1"), "hi", _mint_bundle())

    metadata = create_bodies[0]["metadata"]
    assert metadata[MA_METADATA_KEY_CHANNEL] == "c-1"
    assert metadata[MA_METADATA_KEY_BUDGET_CHANNEL] == "c-1"
    assert MA_METADATA_KEY_SEALED in metadata, "a sealed channel's session stays sealed"


async def test_start_turn_resolves_a_bound_keys_channel_environment(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _seal_tenant(db_session_factory, sealed=())
    async with db_session_factory() as session, session.begin():
        await set_fields(
            session,
            scope=ChannelScopeRef(tenant_id=_TENANT_ID, channel_id="c-1"),
            tenant_id=_TENANT_ID,
            environment_name="channel-env",
        )
    channel_env = {
        "id": "env_channel",
        "type": "environment",
        "name": "channel-env",
        "config": EMPTY_CLOUD_CONFIG.model_dump(mode="json"),
        "description": "",
        "metadata": {"daimon_tenant": str(_TENANT_ID), "daimon_name": "channel-env"},
        "created_at": "2026-06-23T00:00:00Z",
        "updated_at": "2026-06-23T00:00:00Z",
    }
    router = _agent_and_env_router(channel_env)
    router.add("POST", r"/v1/sessions/([^/]+)/events", _boundary_send_response)
    runtime = _runtime(
        build_fake_anthropic(router.dispatch),
        session_factory=db_session_factory,
        environment_name=_ENV_NAME,
    )
    create = AsyncMock(
        return_value=ma_session(
            id="ses_test001", agent_id=_MA_AGENT_ID, environment_id="env_channel", status="running"
        )
    )

    with patch("daimon.adapters.mcp.tools.agent_chat.create_session", new=create):
        await _start_turn_impl(runtime, _bound_auth("c-1"), "hi")

    assert create.await_args is not None
    assert create.await_args.kwargs["environment"].id == "env_channel"


async def test_start_turn_decides_again_inside_session_create(db_session_factory) -> None:
    """A pin landing during create_session's vault/env work leaves no session and sends nothing."""
    env_payload = {
        "id": _ENV_ID,
        "type": "environment",
        "name": _ENV_NAME,
        "config": EMPTY_CLOUD_CONFIG.model_dump(mode="json"),
        "description": "",
        "metadata": {"daimon_tenant": str(_TENANT_ID), "daimon_name": _ENV_NAME},
        "created_at": "2026-06-23T00:00:00Z",
        "updated_at": "2026-06-23T00:00:00Z",
    }
    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda _r, _m: list_response(
            [ma_agent_payload(id=_MA_AGENT_ID, name="test-agent", tenant_id=_TENANT_ID)]
        ),
    )
    router.add("GET", r"/v1/environments", lambda _r, _m: list_response([env_payload]))
    sends: list[httpx.Request] = []
    router.add(
        "POST",
        r"/v1/sessions/([^/]+)/events",
        lambda r, _m: sends.append(r) or httpx.Response(500),
    )
    runtime = _runtime(
        build_fake_anthropic(router.dispatch),
        session_factory=db_session_factory,
        environment_name=_ENV_NAME,
    )
    pinned = False
    created: list[str] = []

    async def recheck() -> None:
        if pinned:
            raise ToolError("TERMINAL ERROR: pinned")

    async def create_with_inner_work(*args: object, **kwargs: Any) -> object:
        nonlocal pinned
        pinned = True  # the pin commits during the vault/env/memory work
        before_create = kwargs.get("before_create")
        if before_create is not None:
            await before_create()
        created.append("ses_test001")
        return ma_session(
            id="ses_test001", agent_id=_MA_AGENT_ID, environment_id=_ENV_ID, status="running"
        )

    with (
        patch("daimon.adapters.mcp.tools.agent_chat.create_session", new=create_with_inner_work),
        pytest.raises(ToolError, match="pinned"),
    ):
        await _start_turn_impl(runtime, _auth(), "Say hello", recheck=recheck)
    assert created == []
    assert sends == []


async def test_start_turn_refuses_a_bound_keys_session_sealed_inside_session_create(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A seal saved during create_session's vault/env work leaves no session: its
    stamp and memory mount were decided on the seal read before that work."""
    await _seal_tenant(db_session_factory, sealed=())
    router = _agent_and_env_router()
    router.add("POST", r"/v1/sessions/([^/]+)/events", _boundary_send_response)
    runtime = _runtime(
        build_fake_anthropic(router.dispatch),
        session_factory=db_session_factory,
        environment_name=_ENV_NAME,
    )
    created: list[str] = []

    async def create_with_inner_work(*args: object, **kwargs: Any) -> object:
        async with db_session_factory() as session, session.begin():
            await set_access_policy(
                session,
                tenant_id=_TENANT_ID,
                policy=TenantAccessPolicy(sealed_channel_ids=("c-1",)),
            )
        await kwargs["before_create"]()
        created.append("ses_test001")
        return ma_session(
            id="ses_test001", agent_id=_MA_AGENT_ID, environment_id=_ENV_ID, status="running"
        )

    with (
        patch("daimon.adapters.mcp.tools.agent_chat.create_session", new=create_with_inner_work),
        pytest.raises(ToolError, match="channel rule changed while it was starting"),
    ):
        await _start_turn_impl(runtime, _bound_auth("c-1"), "hi")
    assert created == [], "no session is created under a stale seal stamp"


@pytest.mark.parametrize(("pinned", "charged"), [("test-agent", "room"), ("other", None)])
async def test_start_turn_charges_an_isolated_channels_own_agent_to_that_channel(
    db_session_factory: async_sessionmaker[AsyncSession], pinned: str, charged: str | None
) -> None:
    """An exempt caller's hub run of room's own agent is charged to room, not placed in it."""
    async with db_session_factory() as session, session.begin():
        await make_tenant(session, platform="discord", workspace_id=str(_TENANT_ID), id=_TENANT_ID)
        policy = TenantAccessPolicy(
            sealed_channel_ids=("room",),
            isolated_channel_ids=("room",),
            agent_channel_pins={pinned: ("room",)},
        )
        await set_access_policy(session, tenant_id=_TENANT_ID, policy=policy)
    router = _agent_and_env_router()
    router.add("POST", r"/v1/sessions/([^/]+)/events", _boundary_send_response)
    runtime = _runtime(
        build_fake_anthropic(router.dispatch),
        session_factory=db_session_factory,
        environment_name=_ENV_NAME,
    )
    create = AsyncMock(
        return_value=ma_session(
            id="ses_test001", agent_id=_MA_AGENT_ID, environment_id=_ENV_ID, status="running"
        )
    )

    with patch("daimon.adapters.mcp.tools.agent_chat.create_session", new=create):
        await _start_turn_impl(runtime, _bound_auth(None), "hi")

    assert create.await_args is not None
    kwargs = create.await_args.kwargs
    assert (kwargs["budget_channel_id"], kwargs["origin_channel_id"]) == (charged, None)


async def test_start_then_continue_rotates_the_mounted_chat_token_inside_the_real_fence(
    db_nullpool_engine,
    db_clean,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import daimon.core.sessions as session_owner
    from anthropic.types.beta.vaults.beta_managed_agents_credential import (
        BetaManagedAgentsCredential,
    )
    from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
    from daimon.core.config import GithubAppSettings, McpSettings
    from daimon.core.mcp_auth import token_jti
    from mux.testing.drivers.anthropic.ma import make_fake_memory_store_handler

    factory = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with factory.begin() as db:
        tenant = await make_tenant(db, id=_TENANT_ID)
        await make_account(db, tenant=tenant, id=_ACCOUNT_ID)
    clock = [dt.datetime.now(dt.UTC).replace(microsecond=0) - dt.timedelta(minutes=30)]
    original_datetime = dt.datetime

    class Clock(original_datetime):
        @classmethod
        def now(cls, tz=None):
            return clock[0]

    # Inject the edge clock, never mock a mint, refresh, fence or SDK method.
    from types import SimpleNamespace

    monkeypatch.setattr(session_owner, "dt", SimpleNamespace(datetime=Clock, UTC=dt.UTC))
    router = _agent_and_env_router()
    memory = make_fake_memory_store_handler()
    router.add("POST", r"/v1/memory_stores$", lambda request, _m: memory(request))
    slots = []
    issued = []
    live = {}
    sends = []
    secret = b"s" * 32
    verifier = DaimonJWTVerifier(secret=secret, sessionmaker=factory)
    router.add("GET", r"/v1/vaults$", lambda _r, _m: list_response([]))
    router.add(
        "POST",
        r"/v1/vaults$",
        lambda request, _m: httpx.Response(
            200,
            json={
                "id": "vlt_continue",
                "type": "vault",
                "display_name": json_body(request)["display_name"],
                "metadata": {},
                "created_at": clock[0].isoformat(),
                "updated_at": clock[0].isoformat(),
                "archived_at": None,
            },
        ),
    )
    router.add("GET", r"/v1/vaults/vlt_continue/credentials$", lambda _r, _m: list_response(slots))

    async def write_credential(request, _match):
        body = json_body(request)
        token = body["auth"]["token"]
        issued.append(token)
        if len(issued) > 1:
            # The API can expose its write before responding: registry must be committed.
            assert await verifier.verify_token(token) is not None
            async with factory.begin() as db:
                locked = await db.scalar(
                    text("SELECT pg_try_advisory_xact_lock(hashtextextended(:key, 0))"),
                    {"key": "session_mutation:ses_test001"},
                )
                assert locked is False, "renewal must stay inside the real mutation fence"
        wire = BetaManagedAgentsCredential.model_validate(
            {
                "id": "cred_continue",
                "type": "vault_credential",
                "vault_id": "vlt_continue",
                "auth": {"type": "static_bearer", "mcp_server_url": "https://mcp.example/mcp"},
                "metadata": body["metadata"],
                "created_at": clock[0].isoformat(),
                "updated_at": clock[0].isoformat(),
            }
        ).model_dump(mode="json")
        slots[:] = [wire]
        return httpx.Response(200, json=wire)

    router.add("POST", r"/v1/vaults/vlt_continue/credentials(?:/cred_continue)?$", write_credential)

    def create(request, _match):
        body = json_body(request)
        live.update(
            ma_session(
                id="ses_test001",
                agent_id=_MA_AGENT_ID,
                environment_id=_ENV_ID,
                vault_ids=body["vault_ids"],
                metadata=body["metadata"],
            ).model_dump(mode="json")
        )
        assert live["vault_ids"] == ["vlt_continue"]
        return httpx.Response(200, json=live)

    router.add("POST", r"/v1/sessions$", create)
    router.add("GET", r"/v1/sessions/ses_test001$", lambda _r, _m: httpx.Response(200, json=live))

    def send(request, _match):
        sends.append(json_body(request))
        return send_events_response(
            data=[
                BetaManagedAgentsUserMessageEvent(
                    id=f"sevt_{len(sends)}",
                    type="user.message",
                    processed_at=None,
                    content=[BetaManagedAgentsTextBlock(type="text", text="hello")],
                ).model_dump(mode="json")
            ]
        )

    router.add("POST", r"/v1/sessions/ses_test001/events$", send)
    router.add("GET", r"/v1/sessions/ses_test001/events$", lambda _r, _m: list_response([]))
    client = build_fake_anthropic(router.dispatch)
    runtime = _runtime(client, session_factory=factory, environment_name=_ENV_NAME)
    runtime.settings.mcp = McpSettings(
        public_url="https://mcp.example/mcp", jwt_secret=SecretStr(secret.decode())
    )
    runtime.settings.github_app = GithubAppSettings()
    try:
        started = await _start_turn_impl(runtime, _auth(), "first", now=lambda: clock[0])
        assert len(issued) == 1
        first_jti = token_jti(issued[0])
        clock[0] += dt.timedelta(minutes=11)
        await _continue_turn_impl(runtime, _auth(), started["handle"], "next", now=lambda: clock[0])
        assert len(sends) == 2 and len(issued) == 2
        assert token_jti(issued[1]) != first_jti
        assert await verifier.verify_token(issued[1]) is not None
        clock[0] += dt.timedelta(minutes=1)
        await _continue_turn_impl(
            runtime, _auth(), started["handle"], "healthy reuse", now=lambda: clock[0]
        )
        assert len(sends) == 3 and len(issued) == 2
    finally:
        await client.close()


# ---------------------------------------------------------------------------
# chat_ handles: an agent on another provider, on every handle-taking tool
# ---------------------------------------------------------------------------


def _journal_event(sequence: int, kind: str, payload: dict[str, Any]) -> Event:
    return Event(
        id=f"ev{sequence}",
        session_id="session-1",
        sequence=sequence,
        type=kind,
        observed_at=dt.datetime(2026, 12, 18, 12, sequence, tzinfo=dt.UTC),
        authority="record",
        payload=payload,
        native=NativeProvenance(provider="selfhosted", api_revision="1"),
    )


async def _usage_row(
    db_session_factory: async_sessionmaker[AsyncSession],
    auth: AuthIdentity,
    session_id: str,
    request: str,
    usd: str,
) -> None:
    """A model request's usage row, settled at `usd` before markup."""
    async with db_session_factory.begin() as db:
        await usage_events.record(
            db,
            tenant_id=auth.tenant_id,
            platform_user_id=None,
            managed_session_id=session_id,
            model="m",
            model_usage=UsageTokens(1, 1, 0, 0),
            event_id=request,
            settled_usd=Decimal(usd),
        )


async def _chat_world(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    outputs: SessionOutputs | None = None,
    files: list[bytes] | None = None,
    *,
    isolated: bool = False,
    gate: asyncio.Event | None = None,
) -> tuple[McpRuntime, AuthIdentity, dict[str, list[Event]]]:
    """A self-hosted agent, marked `isolated` or not, its member's identity and the
    journal its turns read; each turn leaves `outputs` in its session and adds the files
    it carries to `files`, and waits while a given `gate` is clear."""
    async with db_session_factory.begin() as db:
        account = await make_account(db)
        agent_uuid = derive_agent_uuid(tenant_id=account.tenant_id, ma_agent_id=_MA_AGENT_ID)
        await agent_backends.put_revision(
            db,
            tenant_id=account.tenant_id,
            agent_id=agent_uuid,
            local=1,
            backend="selfhosted",
            digest="d",
            previous_local=None,
            agent_name="helper",
            preview_digest="d",
        )
    agent = ma_agent(
        id=_MA_AGENT_ID,
        tenant_id=account.tenant_id,
        name="helper",
        metadata={MA_METADATA_KEY_ISOLATED: "true"} if isolated else None,
    )
    channel = ChannelRef(tenant_id="t", platform="slack", channel_id="c")
    config = BackendConfig.model_validate(
        {"backend": "selfhosted", "profile": "selfhosted.loop", "model": "m"}
    )
    admission = Admission(
        account_id=account.id,
        agent=agent,
        environment=ma_environment(),
        config=ResolvedConfig(agent_name="helper", environment_name="default"),
        backend_revision=ConfigRevision.create(channel, 1, resolve_default(config)),
        backend_revision_origin="agent",
    )

    async def admit(deps: Any, **_: Any) -> Admission:
        return admission

    class Costs:
        def turn_debit(self, totals: Any, *, markup: Any, show: Any) -> float:
            return 3.0

    async def drive(deps: Any, request: Any) -> TurnState:
        await request.on_session("session-1")
        if gate is not None:
            await gate.wait()
        if files is not None:
            files.extend([await f.read() for f in request.files])
        await request.on_outputs(outputs)
        return TurnState()

    journal: dict[str, list[Event]] = {}

    async def read_events(db: Any, session_id: str, **_: Any) -> list[Event]:
        return journal.get(session_id, [])

    monkeypatch.setattr(chats, "admit", admit)
    monkeypatch.setattr(chats, "LATE_TURN_COSTS", Costs())
    monkeypatch.setattr(mux_state, "read_events", read_events)
    monkeypatch.setattr(agent_chat, "_resolve_ma_agent", AsyncMock(return_value=agent))
    router = MARouter()
    router.add("GET", r"/v1/sessions", lambda _r, _m: list_response([]))
    runtime = _runtime(build_fake_anthropic(router.dispatch), session_factory=db_session_factory)
    deps = SimpleNamespace(
        sessionmaker=db_session_factory, markup=Decimal(1), state_store=None, openai_project=None
    )
    object.__setattr__(runtime, "agent_chats", chats.AgentChats(cast(Any, deps), drive=drive))
    auth = auth_identity(
        account.id,
        account.tenant_id,
        role=Role.USER,
        agent_id=agent_uuid,
        platform="slack",
        platform_user_id="ann",
    )
    return runtime, auth, journal


async def test_a_chat_handle_serves_every_tool_on_the_agents_provider(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = asyncio.Event()
    gate.set()
    runtime, auth, journal = await _chat_world(db_session_factory, monkeypatch, gate=gate)
    engine = runtime.agent_chats
    assert engine is not None, "the world installs an engine"
    started = await _start_turn_impl(runtime, auth, "hi")
    handle = started["handle"]
    assert handle.startswith("chat_"), "an agent on another provider answers in a conversation"
    await engine.wait()
    text = [{"type": "text", "text": "hi"}]
    journal["session-1"] = [
        _journal_event(1, "user.message", {"input_id": "i1", "content": text}),
        _journal_event(
            2, "agent.message", {"item_id": "a", "content": [{**text[0], "text": "yo"}]}
        ),
        _journal_event(3, "usage.observed", {"observation_id": "r1", "revision": 1}),
        _journal_event(4, "usage.observed", {"observation_id": "r1", "revision": 2}),
        _journal_event(5, "usage.observed", {"observation_id": "r2", "revision": 1}),
        _journal_event(6, "session.turn_ended", {"root_turn_id": "t", "outcome": "completed"}),
    ]
    info = await _get_session_impl(runtime, auth, handle)
    assert (info.id, info.status) == (handle, "idle"), "the ended turn reads idle"
    events = await _list_events_impl(runtime, auth, handle, None, None, "asc")
    assert [e.type for e in events.items if e.type != "usage.observed"] == [
        "user.message",
        "agent.message",
        "session.status_idle",
    ], "the journal reads as a Claude transcript"
    news = await _await_turn_impl(runtime, auth, handle, wait_seconds=0)
    assert (news.status, news.messages) == ("idle", ("yo",)), "await returns the final answer"
    listed = await _list_sessions_impl(runtime, auth)
    assert [s.id for s in listed] == [handle], "the caller's conversation is listed"
    turn = (started["turn_started_at"], started["turn_event_id"])
    cost = await _get_turn_cost_impl(runtime, auth, handle, *turn)
    assert cost == {"cost_usd": "3.000000", "event_count": 2}, "its cost and two model requests"
    same = await _get_turn_cost_impl(runtime, auth, handle, turn[0], "turn_other")
    assert same == cost, "the latest turn and its start read one record"
    gate.clear()  # the second turn is still running while the ask gives up
    with pytest.raises(ToolError, match="did not finish a reply within 0 seconds"):
        await _ask_impl(runtime, auth, "more", handle=handle, timeout_seconds=0)
    gate.set()
    await engine.wait()
    both = await _get_turn_cost_impl(runtime, auth, handle, *turn)
    assert both["cost_usd"] == "6.000000", "an earlier turn sums the turns since, as on Claude"
    cancelled = await _cancel_turn_impl(runtime, auth, handle)
    assert cancelled["handle"] == handle, "a stop is accepted on the handle"
    stranger = auth_identity(
        uuid.uuid4(), auth.tenant_id, role=Role.USER, agent_id=auth.agent_id, platform="slack"
    )
    with pytest.raises(ToolError, match="conversation not found"):
        await _get_session_impl(runtime, stranger, handle)
    archived = await _archive_my_session_impl(runtime, auth, handle)
    assert archived["archived"] == "true", "the conversation is archived"
    with pytest.raises(ToolError, match="This conversation is archived."):
        await _continue_turn_impl(runtime, auth, handle, "again")


async def test_a_report_bundle_rides_into_a_conversation_on_the_agents_provider(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    carried: list[bytes] = []
    runtime, auth, _ = await _chat_world(
        db_session_factory, monkeypatch, files=carried, isolated=True
    )
    runtime.settings.mcp.jwt_secret = SecretStr(_BUNDLE_SECRET)
    engine = runtime.agent_chats
    assert engine is not None and auth.agent_id is not None, "the world installs an engine"
    now = dt.datetime.now(dt.UTC)
    async with db_session_factory.begin() as db:
        kept = [
            await conversations.put_bundle(
                db,
                tenant_id=auth.tenant_id,
                agent_id=str(auth.agent_id),
                sha256="a" * 64,
                content=content,
                expires_at=now + dt.timedelta(days=days),
            )
            for content, days in ((b"\x1f\x8bkept", 1), (b"old", -1))
        ]
    handles = [
        _mint_bundle(file_id=f"held_{row.id}", tenant_id=auth.tenant_id, agent_id=auth.agent_id)
        for row in kept
    ]
    await _start_turn_impl(runtime, auth, "read it", handles[0])
    await engine.wait()
    assert carried == [b"\x1f\x8bkept"], "the bundle Daimon keeps rides into the conversation"
    for handle, refusal in (
        (handles[1], "bundle expired; re-upload"),
        (
            _mint_bundle(
                file_id="file_bundle_001", tenant_id=auth.tenant_id, agent_id=auth.agent_id
            ),
            "bundle expired",
        ),
        (_mint_bundle(file_id=f"held_{kept[0].id}"), "bundle not found"),
    ):
        with pytest.raises(ToolError, match=refusal):
            await _start_turn_impl(runtime, auth, "read it", handle)
    assert carried == [b"\x1f\x8bkept"], "a refused handle starts nothing"


async def test_a_kept_bundle_is_checked_without_loading_its_bytes(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime, auth, _ = await _chat_world(db_session_factory, monkeypatch, isolated=True)
    runtime.settings.mcp.jwt_secret = SecretStr(_BUNDLE_SECRET)
    assert auth.agent_id is not None, "a key's identity"
    async with db_session_factory.begin() as db:
        row = await conversations.put_bundle(
            db,
            tenant_id=auth.tenant_id,
            agent_id=str(auth.agent_id),
            sha256="a" * 64,
            content=b"big",
            expires_at=dt.datetime.now(dt.UTC) + dt.timedelta(days=1),
        )
    monkeypatch.setattr(conversations, "get_bundle", AsyncMock(side_effect=AssertionError))
    handle = _mint_bundle(
        file_id=f"held_{row.id}", tenant_id=auth.tenant_id, agent_id=auth.agent_id
    )
    assert await agent_chat._held_bundle(runtime, auth, handle) == row.id  # pyright: ignore[reportPrivateUsage]


async def test_a_chat_reply_brings_its_charts_as_a_claude_sessions_does(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    outputs = SessionOutputs({"chart.png": png_bytes(40, 20), "notes.txt": b"x"})
    runtime, auth, journal = await _chat_world(db_session_factory, monkeypatch, outputs)
    runtime.settings.artifacts = None
    engine = runtime.agent_chats
    assert engine is not None, "the world installs an engine"
    handle = (await _start_turn_impl(runtime, auth, "plot it"))["handle"]
    await engine.wait()
    text = [{"type": "text", "text": "plot it"}]
    journal["session-1"] = [
        _journal_event(1, "user.message", {"input_id": "i1", "content": text}),
        _journal_event(
            2, "agent.message", {"item_id": "a", "content": [{**text[0], "text": "here"}]}
        ),
        _journal_event(3, "session.turn_ended", {"root_turn_id": "t", "outcome": "completed"}),
    ]
    news = await _await_turn_impl(runtime, auth, handle, wait_seconds=0)
    delivered = await _deliver_turn_charts_impl(runtime, auth, handle)
    for name, result in (("await_turn", news), ("deliver_turn_charts", delivered)):
        assert [block.mime_type for block in result.image_blocks] == ["image/png"], (
            f"{name} carries the reply's chart as an image"
        )
    assert news.messages == ("here",), "the reply's text is unchanged without a chart store"


async def test_a_caller_with_no_chat_account_runs_as_the_operator_as_on_claude(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime, member, _ = await _chat_world(db_session_factory, monkeypatch)
    admitted: list[dict[str, Any]] = []
    fake_admit = chats.admit

    async def spy(deps: Any, **kwargs: Any) -> Admission:
        admitted.append(kwargs)
        return await fake_admit(deps, **kwargs)

    monkeypatch.setattr(chats, "admit", spy)
    token = auth_identity(
        member.account_id, member.tenant_id, role=Role.USER, agent_id=member.agent_id
    )
    handle = (await _start_turn_impl(runtime, token, "hi"))["handle"]
    engine = runtime.agent_chats
    assert engine is not None, "the world installs an engine"
    await engine.wait()
    row = await engine.get(member.tenant_id, conversation_of(handle) or uuid.uuid4())
    assert row is not None, "the conversation is kept"
    assert (row.platform, row.external_user_id) == (OPERATOR_PLATFORM, OPERATOR)
    assert row.billing_exempt == "mcp-internal-caller", "no person pays, as on Claude"
    assert [(a["personless_account_id"], a["billing_exempt"]) for a in admitted] == [
        (member.account_id, "mcp-internal-caller")
    ], "admitted under its own account, with no person record"


@pytest.mark.parametrize(
    ("admin", "channel", "sealed", "own", "seen"),
    [
        pytest.param(True, "C1", False, False, True, id="admin-reads-a-channel-thread"),
        pytest.param(False, "C1", False, False, False, id="member-does-not"),
        pytest.param(True, "C1", True, False, False, id="sealed-channel-hidden"),
        pytest.param(True, "dm:x", False, False, False, id="dm-fails-closed"),
        pytest.param(True, "D1", False, True, False, id="admin-own-slack-dm-hidden"),
        pytest.param(False, "dm:x", False, True, False, id="member-own-dm-hidden"),
        pytest.param(False, "C1", False, True, True, id="own-channel-thread-is-read"),
    ],
)
async def test_a_hub_read_opens_another_members_provider_thread_as_a_claude_session(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    admin: bool,
    channel: str,
    sealed: bool,
    own: bool,
    seen: bool,
) -> None:
    runtime, auth, journal = await _chat_world(db_session_factory, monkeypatch)
    if sealed:
        async with db_session_factory.begin() as db:
            await set_access_policy(
                db, tenant_id=auth.tenant_id, policy=TenantAccessPolicy(sealed_channel_ids=("C1",))
            )
    at = dt.datetime(2026, 12, 18, tzinfo=dt.UTC)
    thread = mux_state.AgentThread(
        session_id="s9",
        platform="slack",
        channel_id=channel,
        thread_id="T1",
        account_id=str(auth.account_id if own else uuid.uuid4()),
        created_at=at,
        last_appended_at=at,
        state="running",
    )
    # The bindings query itself is a core store read; here only who may read what.
    monkeypatch.setattr(mux_state, "agent_threads", AsyncMock(return_value=[thread]))
    subject = Subject(is_admin=admin, platform_user_id="ann")
    with hub_session_access(subject, "read"):
        listed = [s.id for s in await _list_sessions_impl(runtime, auth)]
        if seen:
            info = await _get_session_impl(runtime, auth, "thread_s9")
            assert (info.id, info.status) == ("thread_s9", "running"), "as its journal stands"
            journal["s9"] = [
                _journal_event(1, "usage.observed", {"observation_id": "r1", "revision": 1})
            ]
            await _usage_row(db_session_factory, auth, "s9", "r1", "0.25")
            cost = await _get_turn_cost_impl(runtime, auth, "thread_s9", at.isoformat(), "")
            assert cost == {"cost_usd": "0.250000", "event_count": 1}, "as a Claude session's"
        else:
            with pytest.raises(ToolError):
                await _get_session_impl(runtime, auth, "thread_s9")
    assert ("thread_s9" in listed) == seen, f"listed {listed}"
    with hub_session_access(subject, "continue"), pytest.raises(ToolError, match="not continued"):
        await hub._verify_account_owns_session(runtime, auth, "thread_s9")  # pyright: ignore[reportPrivateUsage]


async def test_a_chat_starts_as_the_keys_agent_and_a_continue_runs_as_its_sender(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime, auth, _ = await _chat_world(db_session_factory, monkeypatch)
    admitted: list[dict[str, Any]] = []
    fake_admit = chats.admit

    async def spy(deps: Any, **kwargs: Any) -> Admission:
        admitted.append(kwargs)
        return await fake_admit(deps, **kwargs)

    monkeypatch.setattr(chats, "admit", spy)
    engine = runtime.agent_chats
    assert engine is not None, "the world installs an engine"
    handle = (await _start_turn_impl(runtime, auth, "hi"))["handle"]
    await engine.wait()
    assert admitted[-1]["own_agent_id"] == _MA_AGENT_ID, "the key's agent, not a record by name"
    other = replace(auth, platform="discord", platform_user_id="bo")
    await _continue_turn_impl(runtime, other, handle, "again")
    await engine.wait()
    assert (admitted[-1]["platform"], admitted[-1]["external_user_id"]) == ("discord", "bo")


@pytest.mark.parametrize("who", ["other-account", "other-agent", "other-team"])
async def test_a_chat_handle_is_refused_to_every_stranger_on_every_call(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    who: str,
) -> None:
    runtime, auth, _ = await _chat_world(db_session_factory, monkeypatch)
    engine = runtime.agent_chats
    assert engine is not None, "the world installs an engine"
    handle = (await _start_turn_impl(runtime, auth, "hi"))["handle"]
    await engine.wait()
    stranger = {
        "other-account": replace(auth, account_id=uuid.uuid4()),
        "other-agent": replace(auth, agent_id=uuid.uuid4()),
        "other-team": replace(auth, tenant_id=uuid.uuid4()),
    }[who]
    calls = [
        _continue_turn_impl(runtime, stranger, handle, "hi"),
        _cancel_turn_impl(runtime, stranger, handle),
        _archive_my_session_impl(runtime, stranger, handle),
        _list_events_impl(runtime, stranger, handle, None, None, "asc"),
    ]
    for call in calls:
        with pytest.raises(ToolError, match="conversation not found"):
            await call
    row = await engine.get(auth.tenant_id, conversation_of(handle) or uuid.uuid4())
    assert row is not None and row.archived_at is None, "nothing of it was touched"
