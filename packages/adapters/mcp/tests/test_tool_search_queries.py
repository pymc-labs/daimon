"""Authored lexical regression cases through the real platform-scoped tool search.

These cases measure ranking, not conversational model behavior. Whether the
model chooses a target and gives the right handoff is operator QA on staging.
"""

from __future__ import annotations

import re
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from aioresponses import aioresponses
from anthropic import AsyncAnthropic
from cryptography.fernet import Fernet
from daimon.adapters.mcp.middleware.not_offered import NOT_OFFERED
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.config import (
    AnthropicSettings,
    ComputeSettings,
    CryptoSettings,
    DatabaseSettings,
    DiscordSettings,
    GeminiSettings,
    GithubAppSettings,
    McpSettings,
    MicrosoftAccountsSettings,
    NotebookSettings,
    ReportHostSettings,
    Settings,
    SlackSettings,
)
from daimon.core.github_credentials import build_multifernet, encrypt_token
from daimon.core.platform_words import words_for
from daimon.core.scope import TenantScopeRef
from daimon.core.stores.accounts import set_role
from daimon.core.stores.credential_requests import peek_credential_request
from daimon.core.stores.domain import Role
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.core.stores.turn_origins import create_origin
from daimon.testing.asgi import mcp_session
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.pytest_plugin import restoring_structlog_config
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from mux.testing.drivers.anthropic.ma import (
    build_fake_anthropic,
    build_stub_anthropic,
    list_response,
)
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from yarl import URL


@dataclass(frozen=True)
class SearchCase:
    query: str
    top_hit: str | frozenset[str]
    co_surface: frozenset[str] = frozenset()


CASES = [
    SearchCase("give research-bot a Toggl key", "request_agent_key", frozenset([])),
    SearchCase(
        "add the Higgsfield API key so people can try it", "request_agent_key", frozenset([])
    ),
    SearchCase(
        "this platform just launched; give you its API key for everyone here",
        "request_agent_key",
        frozenset([]),
    ),
    SearchCase(
        "connect research-bot to our MCP endpoint with a token",
        "request_mcp_token",
        frozenset(["attach_mcp_server"]),
    ),
    SearchCase("load our .env into research-bot", "request_agent_key", frozenset([])),
    SearchCase("what keys does research-bot have", "list_agent_keys", frozenset(["get_agent"])),
    SearchCase("remove the old Toggl key from research-bot", "remove_agent_key", frozenset([])),
    SearchCase(
        "let research-bot read our private repo github.com/acme/data",
        # The App connection flow grants private repository access.
        "github_connect",
        frozenset([]),
    ),
    SearchCase(
        "install the GitHub app",
        "post_github_app_install_link",
        frozenset(["github_connect"]),
    ),
    SearchCase(
        "install skills from github.com/acme/skills into research-bot",
        "sync_skills",
        frozenset(),
    ),
    SearchCase(
        "the skills repo is private",
        "sync_skills",
        frozenset(["github_connect"]),
    ),
    SearchCase(
        "add the build-models skill to research-bot", "update_agent", frozenset(["remove_skill"])
    ),
    SearchCase(
        "add this pasted SKILL.md to research-bot", "add_skill", frozenset(["remove_skill"])
    ),
    SearchCase(
        "what skills does the data server offer",
        "add_server_skill",
        frozenset(),
    ),
    SearchCase(
        "stop research-bot using the eda skill", "remove_skill", frozenset(["delete_skill"])
    ),
    SearchCase(
        "delete the eda skill from the workspace", "delete_skill", frozenset(["remove_skill"])
    ),
    SearchCase(
        "connect research-bot to Linear", "request_mcp_token", frozenset(["attach_mcp_server"])
    ),
    SearchCase(
        "add the Context7 MCP server to research-bot",
        "attach_mcp_server",
        frozenset(["request_mcp_token"]),
    ),
    SearchCase("disconnect Linear from research-bot", "detach_mcp_server", frozenset([])),
    SearchCase(
        "make churn-explorer answer in #growth",
        "set_agent_default",
        frozenset(["clear_agent_default"]),
    ),
    SearchCase(
        "make research-bot the default for the whole server", "set_agent_default", frozenset([])
    ),
    SearchCase(
        "stop churn-explorer answering in #growth",
        "clear_agent_default",
        frozenset(["set_agent_default"]),
    ),
    SearchCase("who answers in #growth", "explain_agent_resolution", frozenset([])),
    SearchCase("redeem the promo code SPRING-2026", "redeem_promo_code", frozenset([])),
    SearchCase("make a copy of Daimon I can edit", "fork_agent", frozenset([])),
    SearchCase("create an agent called churn-explorer on Opus", "create_agent", frozenset([])),
    SearchCase("switch research-bot to Opus", "update_agent", frozenset([])),
    SearchCase("change research-bot's prompt", "update_agent", frozenset([])),
    SearchCase("what can research-bot access", "get_agent", frozenset(["list_agent_keys"])),
    SearchCase("turn off research-bot's web search", "set_agent_builtin_tool", frozenset([])),
    SearchCase("delete churn-explorer", "archive_agent", frozenset([])),
    SearchCase("have research-bot take over this task", "hand_off_task", frozenset([])),
    SearchCase("let churn-explorer finish this", "hand_off_task", frozenset([])),
    SearchCase("let's start fresh", "start_fresh_task", frozenset([])),
    SearchCase("start over with a clean workspace", "start_fresh_task", frozenset([])),
    SearchCase(
        "cap spending in #growth at $20 a month",
        "set_channel_budget",
        frozenset(["clear_channel_budget"]),
    ),
    SearchCase(
        "how much of its budget has this channel spent", "get_channel_budget", frozenset([])
    ),
    SearchCase("remove the spending limit on #growth", "clear_channel_budget", frozenset([])),
    SearchCase("run #growth in the pymc environment", "set_channel_environment", frozenset([])),
    SearchCase(
        "put #growth back on the default environment", "clear_channel_environment", frozenset([])
    ),
]
# Teams hides these on purpose; tests/parity/test_teams_deliberate_gaps.py records why.
_TEAMS_HIDDEN = frozenset({"get_channel_budget"})


def _make_app(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    platform: str,
    personal: bool = False,
    role: str = "admin",
    tenant_id: uuid.UUID | None = None,
    account_id: uuid.UUID | None = None,
    client: AsyncAnthropic | None = None,
    crypto_keys: tuple[SecretStr, ...] = (),
) -> Starlette:
    return create_mcp_app(
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
            mcp=McpSettings(public_url=HttpUrl("https://example.com/mcp")),
            discord=DiscordSettings(bot_token=SecretStr("test-bot-token")),
            slack=SlackSettings(signing_secret=SecretStr("test"), app_token=SecretStr("xapp-test")),
            github_app=GithubAppSettings(app_slug="test-app"),
            crypto=CryptoSettings(keys=crypto_keys or (SecretStr(Fernet.generate_key().decode()),)),
            gemini=GeminiSettings(api_key=SecretStr("gemini-test")),
            notebook=NotebookSettings(
                host_url=HttpUrl("http://notebook.test:8001"), admin_secret=SecretStr("test")
            ),
            # Search ranks only the tools a deployment offers, so set up every integration:
            # a ranking case then measures the whole catalogue, not a thinner one.
            report_host=ReportHostSettings(
                host_url=HttpUrl("http://report.test:8002"), admin_secret=SecretStr("test")
            ),
            compute=ComputeSettings(
                enabled=True,
                deployment_id="search-test",
                cloud_run_project="search-test",
                cloud_run_service_account="session@search-test.iam.gserviceaccount.com",
            ),
            microsoft_accounts=MicrosoftAccountsSettings(
                client_id="app-1",
                client_secret=SecretStr("app-secret"),
                tenant_id="00000000-0000-4000-8000-0000000000aa",
            ),
        ),
        sessionmaker=sessionmaker,
        anthropic=client if client is not None else build_stub_anthropic(),
        auth=StaticTokenVerifier(
            tokens={
                "test-token": {
                    "sub": str(account_id or uuid.uuid4()),
                    "tenant_id": str(tenant_id or uuid.uuid4()),
                    "role": role,
                    "client_id": "test",
                    **(
                        {"daimon_token_kind": "cli"}
                        if personal
                        else {"chat_session_id": "test-session"}
                    ),
                    "platform": platform,
                    "external_id": "T_TEST" if platform == "slack" else "111",
                    "platform_user_id": "U_TEST" if platform == "slack" else "42",
                }
            }
        ),
    )


def _result_text(response: dict[str, object]) -> str:
    result = response.get("result", response)
    assert isinstance(result, dict), f"expected a tool result, got {response}"
    content = result.get("content", [])
    assert isinstance(content, list), f"expected content blocks, got {result}"
    return "\n".join(str(item.get("text", "")) for item in content if isinstance(item, dict))


pytestmark = pytest.mark.usefixtures("platform_admin_edge")


@pytest.fixture(scope="module")
def search_apps(db_engine: AsyncEngine) -> dict[str, Starlette]:
    """One real MCP app per platform for every ranking case.

    Building an app registers the whole tool catalogue (about half a second); a search
    reads that catalogue and nothing else, so the cases share the apps the way requests
    to a running server do. The sessionmaker draws pooled connections only while a request
    queues its audit row; each case still requests ``db_clean``, so it starts from a wiped
    schema and its teardown checks run as before.

    Building an app sets up production logging for the whole process, and this fixture
    outlives the per-test restore, so it puts structlog back itself: a later test on the
    worker still captures debug events.
    """
    sessionmaker = async_sessionmaker(db_engine, expire_on_commit=False)
    with restoring_structlog_config():
        return {
            platform: _make_app(
                sessionmaker,
                platform=platform,
                personal=True,
                tenant_id=uuid.uuid5(uuid.NAMESPACE_URL, "search-tenant:" + platform),
                account_id=uuid.uuid5(uuid.NAMESPACE_URL, "search-account:" + platform),
            )
            for platform in ("discord", "slack", "teams")
        }


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
@pytest.mark.parametrize("case", CASES, ids=lambda case: case.query)
@pytest.mark.usefixtures("db_clean")
async def test_setup_query_ranks_tool_and_siblings(
    search_apps: dict[str, Starlette],
    db_session: AsyncSession,
    platform: str,
    case: SearchCase,
) -> None:
    tenant = await make_tenant(
        db_session,
        id=uuid.uuid5(uuid.NAMESPACE_URL, "search-tenant:" + platform),
        platform=platform,
        workspace_id="T_TEST" if platform == "slack" else "111",
    )
    account = await make_account(
        db_session, tenant=tenant, id=uuid.uuid5(uuid.NAMESPACE_URL, "search-account:" + platform)
    )
    await make_platform_principal(
        db_session,
        tenant=tenant,
        account=account,
        platform=platform,
        external_id="U_TEST" if platform == "slack" else "42",
    )
    await set_role(db_session, account.id, Role.ADMIN)
    await db_session.commit()
    expected = {case.top_hit} if isinstance(case.top_hit, str) else case.top_hit
    if platform == "teams" and (expected | case.co_surface) & _TEAMS_HIDDEN:
        pytest.skip("the case names a tool Teams hides on purpose")
    response = await mcp_session(
        search_apps[platform],
        token="test-token",
        method="tools/call",
        params={
            "name": "search_tools",
            "arguments": {"query": case.query},
        },
    )
    hits = re.findall(r"^### (\w+)", _result_text(response), re.MULTILINE)
    detail = (
        f"{case.query!r}: expected {expected}, co-surface {case.co_surface}; ordered hits={hits}"
    )
    assert hits and hits[0] in expected, detail
    assert case.co_surface <= set(hits), detail
    assert len(hits) <= 5, f"search window exceeded five: {detail}"


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
async def test_member_cannot_search_or_call_routing_mutation(
    sessionmaker: async_sessionmaker[AsyncSession],
    platform: str,
) -> None:
    app = _make_app(sessionmaker, platform=platform, role="user")
    found = await mcp_session(
        app,
        token="test-token",
        method="tools/call",
        params={
            "name": "search_tools",
            "arguments": {"query": "make research-bot the channel default"},
        },
    )
    assert "### set_agent_default" not in _result_text(found), (
        "member search must hide routing mutation"
    )
    called = await mcp_session(
        app,
        token="test-token",
        method="tools/call",
        params={
            "name": "call_tool",
            "arguments": {"name": "set_agent_default", "arguments": {"agent_name": "research-bot"}},
        },
    )
    text = _result_text(called)
    assert NOT_OFFERED in text, f"hidden routing tool must remain uncallable: {text}"
    assert "/agent-setup" not in text and "DAIMON_" not in text, (
        "refusal must not expose retired paths or settings"
    )


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
async def test_member_default_agent_edit_refuses_with_admin_handoff(
    sessionmaker: async_sessionmaker[AsyncSession],
    platform: str,
) -> None:
    async with sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform=platform)
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, tenant=tenant, account=account, platform=tenant.platform, external_id="U_TEST"
        )
        await set_fields(
            session,
            scope=TenantScopeRef(tenant_id=tenant.id),
            tenant_id=tenant.id,
            agent_name="research-bot",
            mode="agent",
        )
    agent = ma_agent(
        id="ag_research",
        name="research-bot",
        model="claude-sonnet-5",
        metadata={
            "daimon_tenant": str(tenant.id),
            "daimon_name": "research-bot",
            "daimon_account": str(account.id),
        },
    )
    requests: list[httpx.Request] = []

    def transport(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        assert request.method == "GET" and request.url.path == "/v1/agents", (
            "refused edit must not write upstream"
        )
        return list_response([agent.model_dump(mode="json")])

    app = _make_app(
        sessionmaker,
        platform=platform,
        role="user",
        tenant_id=tenant.id,
        account_id=account.id,
        client=build_fake_anthropic(transport),
    )
    found = await mcp_session(
        app,
        token="test-token",
        method="tools/call",
        params={
            "name": "search_tools",
            "arguments": {"query": "change research-bot prompt"},
        },
    )
    assert "### update_agent" in _result_text(found), (
        "direct spec edit remains discoverable for members"
    )
    called = await mcp_session(
        app,
        token="test-token",
        method="tools/call",
        params={
            "name": "call_tool",
            "arguments": {
                "name": "update_agent",
                "arguments": {
                    "name": "research-bot",
                    "system": "a revised prompt",
                    "expected_ma_agent_id": "ag_research",
                },
            },
        },
    )
    text = _result_text(called)
    assert "research-bot" in text and words_for(platform).admin in text, (
        f"handoff must preserve the target and the platform's admin requirement: {text}"
    )
    assert "/agent-setup" not in text and "DAIMON_" not in text, (
        "refusal must not disclose deployment internals"
    )
    assert len(requests) == 1, "refusal must follow lookup without a mutation"


async def test_member_can_request_new_key_on_managed_agent(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    key = SecretStr(Fernet.generate_key().decode())
    fernet = build_multifernet((key.get_secret_value(),))
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id="T_TEST")
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, tenant=tenant, account=account, platform=tenant.platform, external_id="U_TEST"
        )
        await upsert_slack_bot_token(
            session, team_id="T_TEST", encrypted_token=encrypt_token(fernet, "xoxb-test")
        )
        now = datetime.now(UTC)
        origin = await create_origin(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="slack",
            parent_channel_id="C_TEST",
            thread_id="123.000",
            responder_ma_agent_id="ag_daimon",
            responder_name="daimon",
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            role=Role.USER,
            sender_foreign=False,
            shared_channel=False,
            now=now,
            expires_at=now + timedelta(minutes=10),
            chat_session_id="test-session",
        )
    agent = ma_agent(
        id="ag_daimon",
        name="daimon",
        model="claude-sonnet-5",
        metadata={
            "daimon_tenant": str(tenant.id),
            "daimon_name": "daimon",
            "daimon_managed": "true",
        },
    )

    def transport(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET" and request.url.path == "/v1/agents", (
            "request should only resolve its target upstream"
        )
        return list_response([agent.model_dump(mode="json")])

    app = _make_app(
        committing_sessionmaker,
        platform="slack",
        role="user",
        tenant_id=tenant.id,
        account_id=account.id,
        client=build_fake_anthropic(transport),
        crypto_keys=(key,),
    )
    found = await mcp_session(
        app,
        token="test-token",
        method="tools/call",
        params={
            "name": "search_tools",
            "arguments": {"query": "give Daimon a new API key"},
        },
    )
    assert "### request_agent_key" in _result_text(found), "member must discover key enrollment"
    with aioresponses() as slack:
        slack.get(
            re.compile(r"https://slack\.com/api/conversations\.info.*"),
            payload={"ok": True, "channel": {"id": "C_TEST", "is_private": False}},
        )
        slack.get(
            re.compile(r"https://slack\.com/api/users\.info.*"),
            payload={"ok": True, "user": {"id": "U_TEST", "is_restricted": False}},
        )
        slack.post("https://slack.com/api/chat.postMessage", payload={"ok": True, "ts": "123.456"})
        called = await mcp_session(
            app,
            token="test-token",
            method="tools/call",
            params={
                "name": "call_tool",
                "arguments": {
                    "name": "request_agent_key",
                    "arguments": {
                        "agent_name": "daimon",
                        "expected_ma_agent_id": "ag_daimon",
                        "origin_context_id": str(origin.id),
                        "key": "NEW_SERVICE_API_KEY",
                        "purpose": "use the new service",
                        "channel_id": "C_TEST",
                    },
                },
            },
        )
        text = _result_text(called)
        assert "123.456" in text and "NEW_SERVICE_API_KEY" in text, (
            f"member enrollment must actually post: {text}"
        )
        payload = slack.requests[("POST", URL("https://slack.com/api/chat.postMessage"))][0].kwargs[
            "json"
        ]
    token = next(block for block in payload["blocks"] if block["type"] == "actions")["elements"][0][
        "value"
    ]
    async with committing_sessionmaker() as session:
        row = await peek_credential_request(session, token=token)
    assert row is not None and row.target == "NEW_SERVICE_API_KEY", (
        "posted token must identify a persisted request"
    )
    assert row.tenant_id == tenant.id and row.requester_platform_user_id == "U_TEST", (
        "request must stay tenant- and requester-bound"
    )


async def test_member_cannot_attach_mcp_through_token_request_on_managed_default_agent(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    key = SecretStr(Fernet.generate_key().decode())
    fernet = build_multifernet((key.get_secret_value(),))
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id="T_TEST")
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, tenant=tenant, account=account, platform=tenant.platform, external_id="U_TEST"
        )
        await set_fields(
            session,
            scope=TenantScopeRef(tenant_id=tenant.id),
            tenant_id=tenant.id,
            agent_name="daimon",
            mode="agent",
        )
        await upsert_slack_bot_token(
            session, team_id="T_TEST", encrypted_token=encrypt_token(fernet, "xoxb-test")
        )
        now = datetime.now(UTC)
        origin = await create_origin(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="slack",
            parent_channel_id="C_TEST",
            thread_id="123.000",
            responder_ma_agent_id="ag_daimon",
            responder_name="daimon",
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            role=Role.USER,
            sender_foreign=False,
            shared_channel=False,
            now=now,
            expires_at=now + timedelta(minutes=10),
            chat_session_id="test-session",
        )
    agent = ma_agent(
        id="ag_daimon",
        name="daimon",
        model="claude-sonnet-5",
        metadata={
            "daimon_tenant": str(tenant.id),
            "daimon_name": "daimon",
            "daimon_managed": "true",
        },
    )

    def transport(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET" and request.url.path == "/v1/agents", (
            "request should only resolve its target upstream"
        )
        return list_response([agent.model_dump(mode="json")])

    app = _make_app(
        committing_sessionmaker,
        platform="slack",
        role="user",
        tenant_id=tenant.id,
        account_id=account.id,
        client=build_fake_anthropic(transport),
        crypto_keys=(key,),
    )
    found = await mcp_session(
        app,
        token="test-token",
        method="tools/call",
        params={
            "name": "search_tools",
            "arguments": {
                "query": "Connect Daimon to Example Research MCP at https://mcp.example.com/research "
                "using a bearer token. I need a private place to enter it."
            },
        },
    )
    assert "### request_mcp_token" in _result_text(found), (
        "member must discover private MCP enrollment on the built-in default agent"
    )
    with aioresponses() as slack:
        slack.get(
            re.compile(r"https://slack\.com/api/conversations\.info.*"),
            payload={"ok": True, "channel": {"id": "C_TEST", "is_private": False}},
        )
        slack.get(
            re.compile(r"https://slack\.com/api/users\.info.*"),
            payload={"ok": True, "user": {"id": "U_TEST", "is_restricted": False}},
        )
        slack.post("https://slack.com/api/chat.postMessage", payload={"ok": True, "ts": "123.456"})
        called = await mcp_session(
            app,
            token="test-token",
            method="tools/call",
            params={
                "name": "call_tool",
                "arguments": {
                    "name": "request_mcp_token",
                    "arguments": {
                        "agent_name": "daimon",
                        "expected_ma_agent_id": "ag_daimon",
                        "origin_context_id": str(origin.id),
                        "server_name": "Example Research MCP",
                        "url": "https://mcp.example.com/research",
                        "channel_id": "C_TEST",
                    },
                },
            },
        )
        text = _result_text(called)
        assert "admin" in text and "Nothing changed" in text, text
        assert ("POST", URL("https://slack.com/api/chat.postMessage")) not in slack.requests
