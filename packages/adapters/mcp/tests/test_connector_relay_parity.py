"""The connector relay: a provider turn's MCP connectors, called by Daimon, on real Postgres.

The provider sends the turn's own Daimon credential to `/connectors/{key}`; Daimon
scopes the key to the turn's tenant and agent, gates the call, and calls the
connector with the person's token, which the provider never sees.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import functools
import json
import uuid
from collections.abc import AsyncIterator, Iterator, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal, cast
from unittest.mock import AsyncMock, MagicMock
from urllib.parse import parse_qs

import discord
import httpx
import jwt
import pytest
from cryptography.fernet import MultiFernet
from daimon.adapters.mcp import connector_relay
from daimon.adapters.mcp.auth import verifier as auth_verifier
from daimon.adapters.mcp.auth.verifier import (
    CHAT_EXECUTION_CLAIM,
    FOREIGN_HOME_CLAIM,
    TOKEN_JTI_CLAIM,
    TOKEN_LABEL_CLAIM,
    DaimonJWTVerifier,
)
from daimon.adapters.mcp.connector_relay import (
    CONNECTOR_ROUTE,
    FAILED_TEXT,
    GITHUB_TEXT,
    RECONNECT_TEXT,
    REFUSED_TEXT,
    ConnectorRelay,
    LoadHostedAgent,
    PostCard,
    RelayTurn,
    post_connector_card,
    relay_token,
    relay_turn,
    route_github,
    session_credential,
)
from daimon.adapters.mcp.door_relay import SessionRequest
from daimon.adapters.mcp.identity_relay import MAX_BODY_BYTES, SignedServers
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.discord import _switch_card
from daimon.adapters.mcp.tools.slack import _credential_button
from daimon.core import host_calls
from daimon.core.audience_facts import RoomFacts
from daimon.core.authz import Subject
from daimon.core.caller_proof import REFUSE_NO_ELIGIBLE_SPACE, REFUSE_WRITE_NEEDS_PERSON
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    DiscordSettings,
    GithubAppSettings,
    McpIdentitySettings,
    McpOAuthSettings,
    McpSettings,
    Settings,
    SignedIdentityServer,
)
from daimon.core.confirmation import ConfirmationAnswer, ConfirmationPrompt
from daimon.core.connector_relay import (
    Connector,
    ToolsCache,
    connectors_of,
    daimon_destination,
    relay_key,
    relay_url,
    relay_verdict,
    routed_through_app,
)
from daimon.core.evals.eval_tenant import EVAL_TENANT_ID
from daimon.core.github_credentials import encrypt_token
from daimon.core.lead_intake_execution import WorkflowExecution
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import (
    NO_CONFIRMATION_LABEL,
    OPENAI_PINNED_MCP_LABEL,
    ROUTINE_STARTED_PRIVATE_CLAIM,
    mint_agent_mcp_token,
    token_jti,
)
from daimon.core.mcp_hold import HOLD_CLAIM
from daimon.core.mcp_identity import IdentitySigner, generate_signing_key
from daimon.core.mcp_oauth.flow import McpOAuthFlowError
from daimon.core.mcp_server_url import GITHUB_COPILOT_MCP_URL, github_router_url
from daimon.core.mcp_tool_call import (
    INTERACTIVE_LIMITS,
    McpCallError,
    McpToolSession,
    mcp_tool_session,
    pinned_http_client,
)
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import (
    agent_tool_rules,
    connection_moves,
    connections,
    credential_requests,
    mcp_oauth_flows,
)
from daimon.core.stores import connector_tokens as store
from daimon.core.stores.audience_facts import StoredRoom, publish_facts
from daimon.core.stores.domain import FeatureTarget, Role, TenantRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.host_call_cards import HostCallCardRow, list_cards
from daimon.core.stores.mcp_tokens import create_mcp_token_row, get_mcp_token, revoke_mcp_token
from daimon.core.stores.turn_origins import create_origin
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    ResolvedAgentToolRule,
    ToolCall,
    ToolSafetyPolicy,
)
from daimon.core.turn.approvals import (
    RuleLookup,
    agent_rule_lookup,
    interactive_decider,
    unattended_decider,
)
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.shared_connections import moved_row
from daimon.testing.stored_rows import mark_flow_completed, upsert_credential
from daimon.testing.wire import compare_wire, recorded_transport
from fastmcp.server.auth.auth import AccessToken, TokenVerifier
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec, MCPConnection, ToolSpec
from pydantic import HttpUrl, JsonValue, PostgresDsn, SecretStr
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from structlog.testing import capture_logs

from .harness import auth_identity, exact_answer

_SECRET = "s" * 32
_PUBLIC = "https://daimon.example.com/mcp"
# Set up, as far as the relay looks.
_APP = GithubAppSettings().model_copy(update={"app_id": "1", "private_key": SecretStr("key")})
_UP = "https://tools.example.com/mcp"
_TOKEN_URL = "https://auth.example.com/token"
_PUBLIC_IP = "93.184.216.34"
_USER = "7001"
_MA_AGENT = "agent_x"
_MESSAGE = "msg-1"
_KEY = "notes"
_ID = str(uuid.UUID(int=7))
_UPSTREAM_WIRE = [
    json.loads(line)
    for line in Path(__file__).with_name("connector_relay_wire.jsonl").read_text().splitlines()
]
_CALL_WIRE = [
    json.loads(line)
    for line in Path(__file__).with_name("connector_relay_call_wire.jsonl").read_text().splitlines()
]


def _settings(**features: str) -> Settings:
    return Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
        mcp=McpSettings(jwt_secret=SecretStr(_SECRET), public_url=HttpUrl(_PUBLIC)),
        features=features,
    )


async def _public(_host: str, _port: int) -> str:
    return _PUBLIC_IP


@dataclass
class Upstream:
    """A connector's MCP server: what it lists, what it was asked, with which token."""

    tools: list[dict[str, JsonValue]] = field(
        default_factory=lambda: [
            {"name": "read", "inputSchema": {"type": "object"}},
            {
                "name": "write",
                "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}},
            },
        ]
    )
    lists: int = 0
    calls: list[str] = field(default_factory=list[str])
    tokens: set[str] = field(default_factory=set[str])
    raw_requests: list[httpx.Request] = field(default_factory=list[httpx.Request])
    expected_wire: Iterator[dict[str, object]] | None = None

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.tokens.add(request.headers.get("authorization", ""))
        self.raw_requests.append(request)
        message = json.loads(request.content)
        method, rid = message["method"], message.get("id")
        if rid is None:
            return httpx.Response(202)
        result: dict[str, Any] = {}
        if method == "tools/list":
            self.lists += 1
            result = {"tools": self.tools}
        elif method == "tools/call":
            self.calls.append(message["params"]["name"])
            result = {"content": [{"type": "text", "text": "done"}]}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": rid, "result": result})

    def open(self, url: str, token: str | None) -> AbstractAsyncContextManager[McpToolSession]:
        return mcp_tool_session(
            url,
            token,
            resolve=_public,
            transport=(
                recorded_transport(self.handle, self.expected_wire)
                if self.expected_wire is not None
                else httpx.MockTransport(self.handle)
            ),
            limits=INTERACTIVE_LIMITS,
        )


class _Verifier(TokenVerifier):
    """Each bearer names a fixed claim set, as the real verifier returns it."""

    def __init__(self) -> None:
        super().__init__()
        self.claims: dict[str, dict[str, Any]] = {}

    async def verify_token(self, token: str) -> AccessToken | None:
        claims = self.claims.get(token)
        return (
            None
            if claims is None
            else AccessToken(token=token, client_id="c", scopes=[], claims=claims)
        )


@dataclass
class Rig:
    """One thread on a provider turn, with its relay and everything it touched."""

    sessions: async_sessionmaker[AsyncSession]
    tenant: TenantRow
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    agent_id: uuid.UUID
    grant: str
    verifier: _Verifier
    upstream: Upstream
    connectors: dict[str, Connector]
    token: list[str | None]
    posted: list[HostCallCardRow]
    loads: list[tuple[uuid.UUID, uuid.UUID]]
    # Off by default (the provider receives what connectors return); these tests turn it on.
    features: dict[str, str] = field(default_factory=lambda: {"mcp_connector_relay": "on"})
    policy: ToolSafetyPolicy | None = None
    receivers: tuple[dict[str, Any], ...] = ()
    #: `DAIMON_MCP_OAUTH__CLIENTS`: the sign-ins an operator set up by hand.
    oauth_clients: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    #: What the signed handler was given.
    signed: list[SessionRequest] = field(default_factory=list[SessionRequest])

    def claims(self, **changes: Any) -> dict[str, Any]:
        base: dict[str, Any] = {
            "sub": str(self.account_id),
            "tenant_id": str(self.tenant_id),
            "chat_agent_id": str(self.agent_id),
            "chat_session_id": self.grant,
            "platform": "discord",
            CHAT_EXECUTION_CLAIM: True,
            "no_confirmation_surface": True,
        }
        return {**base, **changes}

    def relay(
        self,
        *,
        load_hosted_agent: LoadHostedAgent | None = None,
        signed: SignedServers | None = None,
        post: PostCard | None = None,
    ) -> ConnectorRelay:
        async def load(turn: RelayTurn, _origin: object) -> Mapping[str, Connector]:
            self.loads.append((turn.tenant_id, turn.agent_id))
            return self.connectors

        async def token_for(_turn: RelayTurn, _connector: Connector) -> str | None:
            return self.token[0]

        async def post_card(_turn: RelayTurn, _origin: object, row: HostCallCardRow) -> bool:
            self.posted.append(row)

            async def post(_card: object) -> str:
                return _MESSAGE

            return await host_calls.post_call_card(self.sessions, row, post=post)

        settings = _settings(**self.features)
        if self.policy is not None:
            settings = settings.model_copy(update={"tool_safety": self.policy})
        if self.receivers:
            identity = McpIdentitySettings.model_validate({"servers": list(self.receivers)})
            settings = settings.model_copy(update={"mcp_identity": identity})

        if self.oauth_clients:
            clients = McpOAuthSettings.model_validate({"clients": self.oauth_clients})
            settings = settings.model_copy(update={"mcp_oauth": clients})

        async def signed_door(request: SessionRequest) -> Response:
            self.signed.append(request)
            return JSONResponse({"jsonrpc": "2.0", "id": 1, "result": {"signed": True}})

        return ConnectorRelay(
            auth=self.verifier,
            settings=settings,
            sessionmaker=self.sessions,
            public_url=_PUBLIC,
            load_connectors=load,
            token_for=token_for,
            post_card=post or post_card,
            open_session=self.upstream.open,
            signed_door=signed_door,
            signed=signed,
            load_hosted_agent=load_hosted_agent,
        )

    async def send(
        self,
        method: str,
        params: Mapping[str, Any] | None = None,
        *,
        claims: dict[str, Any] | None = None,
        key: str = _KEY,
        relay: ConnectorRelay | None = None,
        verb: str = "POST",
        valid_credential: bool = True,
        request_id: int | None = None,
    ) -> httpx.Response:
        bearer = f"t-{uuid.uuid4()}"
        if valid_credential:
            self.verifier.claims[bearer] = claims if claims is not None else self.claims()
        handler = (relay or self.relay()).handle
        app = Starlette(routes=[Route(CONNECTOR_ROUTE, handler, methods=["GET", "POST"])])
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="https://daimon.example.com"
        ) as client:
            body: dict[str, Any] = {"jsonrpc": "2.0", "method": method, "params": params or {}}
            if request_id is not None or method != "notifications/initialized":
                body["id"] = 1 if request_id is None else request_id
            return await client.request(
                verb,
                f"/connectors/{key}",
                json=body,
                headers={"authorization": f"Bearer {bearer}"},
            )


async def _make_rig(
    sessions: async_sessionmaker[AsyncSession],
    *,
    attended: bool,
    private: bool = False,
    platform: Literal["discord", "slack"] = "discord",
    place: tuple[str, str, str] = ("guild-1", "channel-1", "thread-1"),
    record_platform: str | None = None,
) -> Rig:
    now = dt.datetime.now(dt.UTC)
    grant = f"grant-{uuid.uuid4()}"
    workspace, channel, thread = place
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform=platform, workspace_id=workspace)
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform=platform, external_id=_USER, tenant=tenant, account=account
        )
        await create_origin(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            platform=record_platform or platform,
            parent_channel_id=channel,
            thread_id="dm:private" if private else thread,
            responder_ma_agent_id=_MA_AGENT,
            responder_name="Researcher",
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            role=Role.USER,
            expires_at=now + dt.timedelta(hours=1),
            now=now,
            sender_foreign=False,
            shared_channel=False,
            chat_session_id=grant,
            attended=attended,
        )
    return Rig(
        sessions=sessions,
        tenant=tenant,
        tenant_id=tenant.id,
        account_id=account.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=_MA_AGENT),
        grant=grant,
        verifier=_Verifier(),
        upstream=Upstream(),
        connectors={_KEY: Connector(_KEY, _UP, "ask", {"read": "auto", "write": "ask"})},
        token=["person-token"],
        posted=[],
        loads=[],
    )


@pytest.fixture
async def rig(committing_sessionmaker: async_sessionmaker[AsyncSession]) -> Rig:
    return await _make_rig(committing_sessionmaker, attended=True)


def _result(response: httpx.Response) -> dict[str, Any]:
    assert response.status_code == 200, f"a JSON-RPC answer: {response.status_code}"
    body = response.json()
    assert "result" in body, f"a result, not an error: {body}"
    return cast("dict[str, Any]", body["result"])


def _text(result: Mapping[str, Any]) -> str:
    return "".join(part.get("text", "") for part in result.get("content", []))


async def _cards(rig: Rig) -> list[HostCallCardRow]:
    async with rig.sessions() as session:
        return await list_cards(session, tenant_id=rig.tenant_id)


# --- the pure part -----------------------------------------------------------------


def test_relay_urls_round_trip_and_only_name_daimons_own_server() -> None:
    """A relay URL names its key; only Daimon's own URLs resolve as Daimon destinations."""
    url = relay_url(_PUBLIC, _KEY)
    assert url == f"{_PUBLIC}/connectors/{_KEY}", f"the relay sits under the MCP URL: {url}"
    assert relay_key(url) == _KEY, "the key is read back from the URL"
    assert relay_key(_UP) is None, "a connector URL is no relay URL"
    assert daimon_destination(url, _PUBLIC) == _PUBLIC, "a relay URL resolves Daimon's credential"
    assert daimon_destination(_PUBLIC, _PUBLIC) == _PUBLIC, "Daimon's own server still does"
    elsewhere = relay_url("https://evil.example.com/mcp", _KEY)
    assert daimon_destination(elsewhere, _PUBLIC) is None, "another host's relay path is refused"


def test_connectors_of_reads_the_agents_own_permissions() -> None:
    """Each user connector with a toolset is relayed with its permission; Daimon's is not."""
    spec = AgentSpec(
        name="a",
        model=ModelRef(provider="anthropic", id="m"),
        tools=(
            ToolSpec(name=_KEY, kind="mcp_toolset", permission="ask"),
            ToolSpec(name=DAIMON_SERVER_NAME, kind="mcp_toolset"),
        ),
        mcp_servers=(
            MCPConnection(name=_KEY, url=_UP),
            MCPConnection(name=DAIMON_SERVER_NAME, url=_PUBLIC),
            MCPConnection(name="bare", url="https://bare.example.com/mcp"),
        ),
    )
    found = connectors_of(spec)
    assert set(found) == {_KEY}, f"only the toolset-backed user connector: {set(found)}"
    assert found[_KEY].permission("anything") == "ask", "the toolset permission applies"


async def test_relay_verdict_cards_ask_and_refuses_it_unattended() -> None:
    """always_ask goes to press-applies; an unattended turn has nobody to press."""
    policy = _settings().tool_safety
    connector = Connector(_KEY, _UP, "ask", {"off": "disabled"})
    call = ToolCall(tool_use_id="t", server_name=_KEY, tool_name="write", input={})
    assert (await relay_verdict(policy, connector, call, attended=True)).verdict == "ask", "a card"
    assert (await relay_verdict(policy, connector, call, attended=False)).verdict == "refuse", (
        "unattended"
    )
    off = ToolCall(tool_use_id="t", server_name=_KEY, tool_name="off", input={})
    assert (await relay_verdict(policy, connector, off, attended=True)).verdict == "refuse", (
        "disabled"
    )


async def _on_claude(policy: ToolSafetyPolicy, rules_for: RuleLookup, *, attended: bool) -> str:
    """What a Claude turn's decider does with a `notes/write` call: 'run', 'ask' or 'refuse'."""
    asked: list[ConfirmationPrompt] = []

    async def confirm(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        asked.append(prompt)
        return "denied"

    decide = (
        interactive_decider(
            policy, requester_platform_user_id=_USER, confirm=confirm, rules_for=rules_for
        )
        if attended
        else unattended_decider(policy, rules_for=rules_for)
    )
    result = await decide(ToolCall(tool_use_id="c", server_name=_KEY, tool_name="write", input={}))
    return "run" if result.allow else "ask" if asked else "refuse"


@pytest.mark.parametrize("attended", [True, False], ids=["chat", "unattended"])
async def test_a_relayed_call_whose_rules_cannot_be_read_is_decided_as_on_claude(
    attended: bool,
) -> None:
    """A failed rule read asks in chat and refuses unattended, on both."""

    async def failed(_call: ToolCall) -> ResolvedAgentToolRule | None:
        raise RuntimeError("database down")

    policy = ToolSafetyPolicy(enabled=True, agent_rules=True)
    call = ToolCall(tool_use_id="t", server_name=_KEY, tool_name="write", input={})
    connector = Connector(_KEY, _UP, "auto")
    relayed = await relay_verdict(policy, connector, call, attended=attended, rules_for=failed)
    expected = "ask" if attended else "refuse"
    assert (relayed.verdict, await _on_claude(policy, failed, attended=attended)) == (
        expected,
        expected,
    )


def test_tools_cache_is_keyed_by_requester_and_token() -> None:
    """One person's catalogue never lists for another; a new credential drops the entry."""
    now = [0.0]
    cache = ToolsCache(clock=lambda: now[0])
    tenant, alice, bob = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    tools: tuple[dict[str, JsonValue], ...] = ({"name": "read"},)
    cache.put(tenant, alice, _UP, "a-token", tools)
    assert cache.get(tenant, alice, _UP, "a-token") == tools, "the owner reads it back"
    assert cache.get(tenant, bob, _UP, "a-token") is None, "another requester never does"
    assert cache.get(uuid.uuid4(), alice, _UP, "a-token") is None, "nor another tenant"
    assert cache.get(tenant, alice, _UP, "rotated") is None, "a changed token misses"
    assert cache.get(tenant, alice, _UP, "a-token") is None, "and dropped the old entry"
    cache.put(tenant, alice, _UP, "a-token", tools)
    now[0] = 301.0
    assert cache.get(tenant, alice, _UP, "a-token") is None, "entries expire after 5 minutes"


# --- the upstream client ---------------------------------------------------------


@pytest.mark.parametrize("token", ["t", None], ids=["key", "no-key"])
async def test_upstream_refuses_private_addresses_and_redirects(token: str | None) -> None:
    """The connector call is pinned to a public address and never follows a redirect."""

    async def private(_host: str, _port: int) -> str:
        raise McpCallError("address")

    def redirect(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(302, headers={"location": "https://169.254.169.254/"})

    with pytest.raises(McpCallError) as refused:
        async with mcp_tool_session(_UP, token, resolve=private, limits=INTERACTIVE_LIMITS):
            pass
    assert refused.value.kind == "address", f"a private address is refused: {refused.value.kind}"
    with pytest.raises(McpCallError) as moved:
        async with mcp_tool_session(
            _UP, token, resolve=_public, transport=httpx.MockTransport(redirect)
        ):
            pass
    assert moved.value.kind == "redirect", f"a redirect is refused: {moved.value.kind}"
    with pytest.raises(McpCallError) as plain:
        async with mcp_tool_session("http://tools.example.com/mcp", token, resolve=_public):
            pass
    assert plain.value.kind == "address", "only https is called"


# --- the route -------------------------------------------------------------------


async def test_tools_list_is_cached_until_the_token_changes(rig: Rig) -> None:
    """A second list reads the cache; a rotated token lists upstream again."""
    rig.upstream.expected_wire = iter(_UPSTREAM_WIRE)
    relay = rig.relay()
    first = _result(await rig.send("tools/list", relay=relay))
    await rig.send("tools/list", relay=relay)
    assert rig.upstream.lists == 1, f"the second list is cached: {rig.upstream.lists}"
    assert [t["name"] for t in first["tools"]] == ["read", "write"], "the connector's tools"
    rig.token[0] = "rotated"
    await rig.send("tools/list", relay=relay)
    assert rig.upstream.lists == 2, "a changed credential drops the cached list"
    assert rig.upstream.tokens == {"Bearer person-token", "Bearer rotated"}, (
        "the connector sees the person's token, never the turn credential"
    )
    assert len(rig.upstream.raw_requests) == len(_UPSTREAM_WIRE)
    for sent, recorded in zip(rig.upstream.raw_requests, _UPSTREAM_WIRE, strict=True):
        compare_wire(sent, recorded)


@pytest.mark.parametrize("held", [False, True])
async def test_a_web_chat_turn_reaches_its_connectors_and_asks_there(
    committing_sessionmaker: async_sessionmaker[AsyncSession], held: bool
) -> None:
    """The record says `web`, the credential the person's chat app. A held turn has no web chat."""
    rig = await _make_rig(committing_sessionmaker, attended=True, record_platform="web")
    claims = rig.claims(**({HOLD_CLAIM: {"channel_id": "channel-1"}} if held else {}))
    listed = await rig.send("tools/list", claims=claims)
    if held:
        assert _result(listed)["tools"] == [], "a hold is for a chat channel, never the web"
        return
    assert [t["name"] for t in _result(listed)["tools"]] == ["read", "write"]
    asked = _result(await rig.send("tools/call", {"name": "write", "arguments": {"text": "hi"}}))
    assert rig.upstream.calls == [], "nothing runs before the press"
    assert [card.platform for card in await _cards(rig)] == ["web"], f"asked in the chat: {asked}"


async def test_an_unknown_tool_lists_once_more_then_refuses(rig: Rig) -> None:
    """A name missing from the list may be new: one fresh list, then a refusal."""
    relay = rig.relay()
    await rig.send("tools/list", relay=relay)
    result = _result(await rig.send("tools/call", {"name": "nope", "arguments": {}}, relay=relay))
    assert _text(result) == REFUSED_TEXT, f"an unknown tool is refused: {result}"
    assert rig.upstream.lists == 2, f"exactly one more list: {rig.upstream.lists}"
    assert rig.upstream.calls == [], "nothing is called upstream"


async def test_always_ask_records_a_card_bound_to_the_relay_and_the_server(rig: Rig) -> None:
    """An ask tool is carded, not run; its digest names both the route and the connector."""
    args = {"text": "hi"}
    result = _result(await rig.send("tools/call", {"name": "write", "arguments": args}))
    assert rig.upstream.calls == [], "an ask tool never runs before the press"
    assert "content" in result and len(rig.posted) == 1, f"the card was posted: {result}"
    [card] = await _cards(rig)
    expected = host_calls.canonical_call_digest(
        route=host_calls.ROUTE_CONNECTOR,
        server=f"{_PUBLIC}/connectors/{_KEY}|{_UP}",
        tool="write",
        args=args,
        executing_agent_id=rig.agent_id,
    )
    assert card.args_digest == expected, "the digest binds the relay route and the server url"
    assert card.reference["server_key"] == _KEY, "the wake runs it through the same relay"


async def _approved_credential(
    rig: Rig, args: dict[str, str]
) -> tuple[dict[str, object], uuid.UUID]:
    """Card `write`, press Approve as the requester, and mint the wake's one-shot claims."""
    await rig.send("tools/call", {"name": "write", "arguments": args})
    [card] = await _cards(rig)

    async def admin(_: str) -> bool:
        return True

    pressed = await host_calls.press_host_call(
        sessionmaker=rig.sessions,
        enabled=True,
        tenant_id=rig.tenant_id,
        card_id=card.id,
        action="approve",
        clicker=_USER,
        message_id=_MESSAGE,
        current_admin=admin,
        now=dt.datetime.now(dt.UTC),
        queue_wake=False,
    )
    assert pressed is not None and pressed.approved, f"the requester approves: {pressed}"
    jti = uuid.uuid4()
    async with rig.sessions.begin() as session:
        await create_mcp_token_row(
            session,
            jti=jti,
            account_id=rig.account_id,
            tenant_id=rig.tenant_id,
            agent_id=str(rig.agent_id),
            label=None,
            created_at=dt.datetime.now(dt.UTC),
        )
    return rig.claims(confirmed_call=str(card.id), **{TOKEN_JTI_CLAIM: str(jti)}), jti


@pytest.mark.parametrize(
    ("platform", "place", "posted_in", "outside"),
    [
        ("discord", ("11", "22", "33"), ["11", "33"], None),
        ("slack", ("T11", "C22", "1700.1"), ["T11", "C22", "1700.1"], None),
        # Marked as another organisation's while the turn runs, and not in the channel.
        ("slack", ("T11", "C22", "1700.1"), None, "T99"),
    ],
)
async def test_the_approve_card_reaches_the_thread_it_was_asked_in(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    platform: Literal["discord", "slack"],
    place: tuple[str, str, str],
    posted_in: list[str] | None,
    outside: str | None,
) -> None:
    """The platform's own poster runs, up to its network client."""
    rig = await _make_rig(committing_sessionmaker, attended=True, platform=platform, place=place)
    posts: list[list[str]] = []

    @asynccontextmanager
    async def discord_client(_token: str) -> AsyncIterator[MagicMock]:
        member = MagicMock(guild_permissions=discord.Permissions.none())
        guild = MagicMock(fetch_member=AsyncMock(return_value=member))
        guild.id = int(place[0])

        async def fetch_channel(channel_id: int) -> MagicMock:
            channel = MagicMock(spec=discord.TextChannel, guild=guild, category_id=None)
            channel.id = channel_id
            channel.permissions_for.return_value = discord.Permissions.all()

            async def send(**_: object) -> SimpleNamespace:
                posts.append([str(guild.id), str(channel_id)])
                return SimpleNamespace(id=99)

            channel.send = send
            return channel

        yield MagicMock(fetch_guild=AsyncMock(return_value=guild), fetch_channel=fetch_channel)

    async def slack_client(_runtime: object, *, team_id: str) -> MagicMock:
        async def post_message(**message: Any) -> dict[str, str]:
            posts.append([team_id, message["channel"], message["thread_ts"]])
            return {"ts": "99"}

        info = {"channel": {"id": place[1], "is_channel": True}}
        return MagicMock(
            users_info=AsyncMock(return_value={"user": {"id": _USER}}),
            conversations_info=AsyncMock(return_value=info),
            conversations_members=AsyncMock(return_value={"members": []}),
            chat_postMessage=post_message,
        )

    monkeypatch.setattr(_switch_card, "rest_client", discord_client)
    monkeypatch.setattr(_credential_button, "slack_web_client", slack_client)
    settings = _settings().model_copy(
        update={"discord": DiscordSettings.model_validate({"bot_token": "bot"})}
    )
    runtime = McpRuntime(
        rig.sessions, MagicMock(), settings, DeploymentDefault(agent_name="a", environment_name="e")
    )
    relay = rig.relay(post=functools.partial(post_connector_card, runtime))

    answer = await rig.send(
        "tools/call",
        {"name": "write", "arguments": {}},
        relay=relay,
        claims=rig.claims(platform=platform, external_id=place[0], **{FOREIGN_HOME_CLAIM: outside}),
    )

    assert posts == ([posted_in] if posted_in else []), "one card, in the asker's own thread"
    waiting = host_calls.waiting_text("the person who asked")
    assert _text(_result(answer)) == (waiting if posted_in else host_calls.NOT_RUN_TEXT)


async def test_an_approved_card_runs_once_under_its_one_shot_credential(rig: Rig) -> None:
    """The wake's confirmed credential runs exactly the carded call, then is revoked."""
    args = {"text": "hi"}
    confirmed, jti = await _approved_credential(rig, args)
    other = {"name": "write", "arguments": {"text": "else"}}
    refused = _result(await rig.send("tools/call", other, claims=confirmed))
    assert _text(refused) == REFUSED_TEXT and rig.upstream.calls == [], "only the carded call"
    ran = _result(
        await rig.send("tools/call", {"name": "write", "arguments": args}, claims=confirmed)
    )
    assert _text(ran) == "done" and rig.upstream.calls == ["write"], f"it ran once: {ran}"
    async with rig.sessions() as session:
        row = await get_mcp_token(session, jti=jti)
    assert row is not None and row.revoked_at is not None, "the one-shot credential is revoked"


@pytest.mark.parametrize("denied", [f"{_KEY}/write", _KEY], ids=["tool", "server"])
async def test_an_approved_card_does_not_run_after_the_operator_denied_the_tool(
    rig: Rig, denied: str
) -> None:
    """The approval does not outlive the operator's deny list: nothing runs, the card closes."""
    args = {"text": "hi"}
    confirmed, _jti = await _approved_credential(rig, args)
    rig.policy = ToolSafetyPolicy(enabled=True, denied=(denied,))
    refused = _result(
        await rig.send("tools/call", {"name": "write", "arguments": args}, claims=confirmed)
    )
    [card] = await _cards(rig)
    assert _text(refused) == f"Refused: an admin does not allow {_KEY}/write. Do not retry it."
    assert rig.upstream.calls == [], "nothing reached the connector"
    assert (card.status, card.outcome) == ("failed", host_calls.TURNED_OFF_TEXT)


async def test_an_approved_card_runs_under_a_deny_while_tool_safety_is_off(rig: Rig) -> None:
    """Another server's entry counts only with tool safety on, as for a call with no card."""
    args = {"text": "hi"}
    confirmed, _jti = await _approved_credential(rig, args)
    rig.policy = ToolSafetyPolicy(enabled=False, denied=(_KEY,))
    ran = _result(
        await rig.send("tools/call", {"name": "write", "arguments": args}, claims=confirmed)
    )
    assert _text(ran) == "done" and rig.upstream.calls == ["write"], f"it ran: {ran}"


async def test_an_approved_card_never_runs_under_another_persons_credential(rig: Rig) -> None:
    """A confirmed credential of someone else leaves the card approved for its own person."""
    args = {"text": "hi"}
    await rig.send("tools/call", {"name": "write", "arguments": args})
    [card] = await _cards(rig)

    async def admin(_: str) -> bool:
        return True

    pressed = await host_calls.press_host_call(
        sessionmaker=rig.sessions,
        enabled=True,
        tenant_id=rig.tenant_id,
        card_id=card.id,
        action="approve",
        clicker=_USER,
        message_id=_MESSAGE,
        current_admin=admin,
        now=dt.datetime.now(dt.UTC),
        queue_wake=False,
    )
    assert pressed is not None and pressed.approved, f"the requester approves: {pressed}"
    async with rig.sessions.begin() as session:
        guest = await make_account(session, tenant=rig.tenant)
    confirmed = rig.claims(sub=str(guest.id), confirmed_call=str(card.id))
    refused = await rig.send("tools/call", {"name": "write", "arguments": args}, claims=confirmed)
    assert _result(refused)["isError"] and not rig.upstream.calls
    [after] = await _cards(rig)
    assert after.status == "approved", f"the card still waits for its own wake: {after.status}"


async def test_a_step_credentials_call_is_decided_by_its_lanes_step(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A provider step's credential names its run and lane: the relay asks that lane's step,
    and with no step running there the call is refused, never decided by base policy."""
    from daimon.adapters.mcp import connector_relay as relay_module

    asked: list[object] = []

    async def no_step(*_a: object, **kw: object) -> None:
        asked.append((kw["run_id"], kw["execution_id"]))

    monkeypatch.setattr(relay_module, "running_step_decider", no_step)
    run, grant = uuid.uuid4(), uuid.uuid4()
    claims = rig.claims(workflow_run_id=str(run), execution_id=str(grant))
    call = {"name": "write", "arguments": {}}
    result = _result(await rig.send("tools/call", call, claims=claims))
    assert _text(result) == REFUSED_TEXT and asked == [(run, grant)], (result, asked)
    assert rig.upstream.calls == [] and rig.posted == [], "no call, no card"


async def test_always_ask_on_an_unattended_turn_is_refused(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Nobody can press a card on an unattended turn: the unattended verdict applies."""
    rig = await _make_rig(committing_sessionmaker, attended=False)
    result = _result(await rig.send("tools/call", {"name": "write", "arguments": {}}))
    assert _text(result) == REFUSED_TEXT, f"refused unattended: {result}"
    assert await _cards(rig) == [] and rig.upstream.calls == [], "no card, no call"


@pytest.mark.parametrize("attended", [True, False], ids=["chat", "unattended"])
@pytest.mark.parametrize("rule", ["deny", "ask", "allow"])
async def test_an_agent_tool_rule_decides_a_relayed_call_as_on_claude(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    rule: Literal["deny", "ask", "allow"],
    attended: bool,
) -> None:
    """OpenAI and Gemini turns relay their connectors: the relay reads the agent's stored rule
    at the turn's channel and gets the outcome a Claude turn there gets."""
    rig = await _make_rig(committing_sessionmaker, attended=attended)
    rig.policy = ToolSafetyPolicy(enabled=True, agent_rules=True)
    rig.connectors = {_KEY: Connector(_KEY, _UP, "auto")}
    async with rig.sessions.begin() as session:
        await agent_tool_rules.set_rule(
            session,
            tenant_id=rig.tenant_id,
            agent_id=_MA_AGENT,
            agent_name="Researcher",
            tool_key=f"{_KEY}/write",
            channel_id="channel-1",
            server_url=_UP,
            rule=rule,
            scope="chat_and_routines",
            set_by="admin",
            actor=Subject(is_admin=True),
        )
    lookup = agent_rule_lookup(
        rig.sessions,
        tenant_id=rig.tenant_id,
        agent_id=_MA_AGENT,
        server_urls={_KEY: _UP},
        channel_id="channel-1",
    )
    expected = await _on_claude(rig.policy, lookup, attended=attended)
    _result(await rig.send("tools/call", {"name": "write", "arguments": {}}))
    relayed = "ask" if rig.posted else "run" if rig.upstream.calls else "refuse"
    assert relayed == expected, f"{rule}: the relay and Claude's decider differ"
    outcomes = {"deny": "refuse", "ask": "ask" if attended else "refuse", "allow": "run"}
    assert expected == outcomes[rule], f"{rule}: a routine-scoped allow runs; nobody answers asks"


async def test_a_held_turn_sees_only_allowlisted_connectors(rig: Rig) -> None:
    """A held turn reaches no connector outside the allowlist, and no token is read."""
    rig.token[0] = None  # nothing else would stop a call without a key
    body = (await rig.send("tools/list", claims=_harness(rig, **{HOLD_CLAIM: "h"}))).json()
    assert body["error"]["message"] == REFUSED_TEXT, f"a held turn is refused: {body}"
    assert rig.upstream.lists == 0, "the connector is never reached"


@pytest.mark.parametrize(
    ("mode", "room_fact", "private", "blocked_on", "blocked_off"),
    [
        ("on", RoomFacts(False, False, team_by_mark=True), False, True, False),
        ("on", RoomFacts(True, False), False, True, True),
        ("on", None, False, True, True),
        ("on", RoomFacts(False, False), False, False, False),
        ("on", RoomFacts(False, False, team_by_mark=True), True, False, False),
        ("shadow", RoomFacts(False, False, team_by_mark=True), False, False, False),
        ("off", RoomFacts(False, False, team_by_mark=True), False, False, False),
    ],
)
async def test_an_existing_provider_turn_loses_its_identity_connector_in_a_team_room(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    mode: str,
    room_fact: RoomFacts | None,
    private: bool,
    blocked_on: bool,
    blocked_off: bool,
) -> None:
    rig = await _make_rig(committing_sessionmaker, attended=True, private=private)
    key = "records"
    rig.connectors[key] = Connector(key, "https://daimon.example.com/mcp-identity/records", "auto")
    now = dt.datetime.now(dt.UTC)
    async with rig.sessions.begin() as session:
        await set_feature_value(
            session, tenant_id=rig.tenant_id, target=FeatureTarget("workspace"),
            key="audience_hold", value=mode, set_by=None, surface="cli",
        )  # fmt: skip
        await publish_facts(
            session, tenant_id=rig.tenant_id, now=now,
            fresh_until=now + dt.timedelta(hours=1),
            rooms={("channel-1" if room_fact else "another-room"): StoredRoom(room_fact or RoomFacts(False, False))},
        )  # fmt: skip

    server = SignedIdentityServer(
        name=key, url="https://records.example.com/mcp", issuer="daimon", audience=key,
        agents=("Researcher",),
    )  # fmt: skip
    client = httpx.AsyncClient(transport=httpx.MockTransport(rig.upstream.handle))
    relay = rig.relay(
        signed=SignedServers(
            servers={key: server},
            sessionmaker=rig.sessions,
            tokens=IdentitySigner(generate_signing_key(), door_names=frozenset()),
            clients={key: client},
            clock=lambda: dt.datetime.now(dt.UTC),
            public_url=_PUBLIC,
        )
    )
    async with rig.sessions.begin() as session:
        await session.execute(
            text("UPDATE turn_origins SET human_invocation = true, platform_message_id = 'm'")
        )
    claims = rig.claims(
        platform_user_id=_USER, external_id="guild-1", **{TOKEN_LABEL_CLAIM: NO_CONFIRMATION_LABEL}
    )
    for spaces in ("off", "on", "off"):
        async with rig.sessions.begin() as session:
            await set_feature_value(
                session, tenant_id=rig.tenant_id, target=FeatureTarget("workspace"),
                key="spaces", value=spaces, set_by=None, surface="cli",
            )  # fmt: skip
        blocked = blocked_on if spaces == "on" else blocked_off
        response = await rig.send("tools/list", key=key, relay=relay, claims=claims)
        assert bool(_result(response)["tools"]) is not blocked
        if blocked:
            refused = _result(
                await rig.send("tools/call", {"name": "read"}, key=key, relay=relay, claims=claims)
            )
            assert refused["isError"] and _text(refused) == REFUSED_TEXT
            assert not rig.upstream.calls
    _result(await rig.send("tools/list"))


async def test_the_data_server_still_serves_a_hosted_turn_in_a_marked_team_room(rig: Rig) -> None:
    from daimon.core.stores.turn_origins import bind_origin_session, get_session_origin

    now = dt.datetime.now(dt.UTC)
    async with rig.sessions.begin() as session:
        for key in ("audience_hold", "spaces"):
            await set_feature_value(
                session, tenant_id=rig.tenant_id, target=FeatureTarget("workspace"),
                key=key, value="on", set_by=None, surface="cli",
            )  # fmt: skip
        await publish_facts(
            session, tenant_id=rig.tenant_id, now=now, fresh_until=now + dt.timedelta(hours=1),
            rooms={"channel-1": StoredRoom(RoomFacts(False, False, team_by_mark=True))},
        )  # fmt: skip
        origin = await get_session_origin(
            session, tenant_id=rig.tenant_id, account_id=rig.account_id, platform="discord",
            chat_session_id=rig.grant, now=now,
        )  # fmt: skip
        assert origin is not None
        rig.grant = str(origin.id)
        await bind_origin_session(session, origin_id=origin.id, chat_session_id=rig.grant)
    rig.receivers = (_receiver("data"),)

    async def load_hosted_agent(_turn: RelayTurn, _origin: object):
        return rig.connectors, ma_agent(id=_MA_AGENT)

    result = await rig.send(
        "tools/list", claims=_signed_claims(rig), key="data",
        relay=rig.relay(load_hosted_agent=load_hosted_agent),
    )  # fmt: skip
    assert _result(result) == {"signed": True}
    assert len(rig.signed) == 1


async def _sign_in(
    rig: Rig,
    *,
    agent_id: uuid.UUID | None = None,
    account_id: uuid.UUID | None = None,
    finished: bool = True,
    url: str = _UP,
) -> None:
    """A sign-in at the connector, by another member unless `account_id` says who."""
    now, flow = dt.datetime.now(dt.UTC), str(uuid.uuid4())
    async with rig.sessions.begin() as session:
        member = account_id or (await make_account(session, tenant=rig.tenant)).id
        agent = agent_id or rig.agent_id
        await _credential_request(session, rig, flow, "mcp_oauth", agent, member, url)
        await mcp_oauth_flows.create_flow(
            session,
            state=flow,
            request_token=flow,
            tenant_id=rig.tenant_id,
            account_id=member,
            agent_id=agent,
            server_name=_KEY,
            mcp_server_url=url,
            redirect_uri="https://daimon.example.com/oauth/mcp/callback",
            code_verifier="v" * 64,
            expires_at=now + dt.timedelta(minutes=15),
        )
        await mcp_oauth_flows.save_flow_client(
            session,
            state=flow,
            client_id="cid",
            client_secret_encrypted=None,
            token_endpoint_auth_method="none",
            token_endpoint=_TOKEN_URL,
            authorization_endpoint="https://auth.example.com/authorize",
            resource=None,
            scope=None,
        )
        if finished:
            await mark_flow_completed(session, state=flow, now=now)


async def _credential_request(
    session: AsyncSession,
    rig: Rig,
    token: str,
    kind: Literal["mcp", "mcp_oauth"],
    agent_id: uuid.UUID,
    account_id: uuid.UUID,
    url: str = _UP,
) -> None:
    await credential_requests.create_credential_request(
        session,
        token=token,
        kind=kind,
        tenant_id=rig.tenant_id,
        agent_id=agent_id,
        account_id=account_id,
        target=_KEY,
        mcp_server_url=url,
        requester_platform_user_id=_USER,
        channel_id="channel-1",
        expires_at=dt.datetime.now(dt.UTC) + dt.timedelta(minutes=15),
        idempotency_key=uuid.uuid4(),
        target_ma_agent_id=_MA_AGENT,
        target_name="Researcher",
        requested_work=None,
    )


async def test_a_missing_token_asks_the_person_to_reconnect(rig: Rig) -> None:
    """No usable sign-in counts as ungranted: the person gets the Reconnect sign-in."""
    await _sign_in(rig)
    rig.token[0] = None
    body = (await rig.send("tools/list", claims=_harness(rig))).json()
    assert body["error"]["message"] == RECONNECT_TEXT, f"reconnect: {body}"
    assert rig.upstream.raw_requests == [], "nothing goes out without a key"


@pytest.mark.parametrize("attended", [True, False], ids=["chat", "routine"])
@pytest.mark.parametrize("carded", [True, False], ids=["provider", "self-hosted"])
@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_a_server_that_needs_no_sign_in_works_without_a_key(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    attended: bool,
    carded: bool,
    platform: Literal["discord", "slack"],
) -> None:
    """Nobody saved a key and nothing says the server needs one: it is asked without one, as
    Claude asks it, and a write still needs its approval."""
    rig = await _make_rig(committing_sessionmaker, attended=attended, platform=platform)
    rig.token[0] = None
    claims = rig.claims(platform=platform) if carded else _harness(rig, platform=platform)
    listed = _result(await rig.send("tools/list", claims=claims))
    assert [tool["name"] for tool in listed["tools"]] == ["read", "write"]
    read = _result(await rig.send("tools/call", {"name": "read"}, claims=claims))
    assert _text(read) == "done" and rig.upstream.calls == ["read"], f"a read runs: {read}"
    write = _result(await rig.send("tools/call", {"name": "write", "arguments": {}}, claims=claims))
    if not attended:
        assert _text(write) == REFUSED_TEXT, "nobody is there to approve a write"
    elif carded:
        assert _text(write) == host_calls.waiting_text("the person who asked")
    assert len(rig.posted) == int(attended and carded), "one Approve card, for a provider's chat"
    assert rig.upstream.calls == ["read", *["write"] * int(attended and not carded)]
    for request in rig.upstream.raw_requests:
        assert not {"authorization", "cookie"} & set(request.headers), "no key goes out"
        assert not any("Bearer" in value for value in request.headers.values())


async def test_an_approved_card_runs_without_a_key_too(rig: Rig) -> None:
    """The pressed call reaches a server that needs no sign-in, once and without a key."""
    rig.token[0] = None
    args = {"text": "hi"}
    confirmed, _ = await _approved_credential(rig, args)
    ran = _result(
        await rig.send("tools/call", {"name": "write", "arguments": args}, claims=confirmed)
    )
    assert _text(ran) == "done" and rig.upstream.calls == ["write"], f"it ran once: {ran}"
    assert rig.upstream.tokens == {""}, "no key goes out"


@pytest.mark.parametrize("status", [401, 403])
@pytest.mark.parametrize("asks_at", ["initialize", "tools/call"])
@pytest.mark.parametrize("carded", [True, False], ids=["provider", "self-hosted"])
async def test_a_server_that_asks_for_a_sign_in_without_a_key_says_reconnect(
    rig: Rig, carded: bool, asks_at: str, status: int
) -> None:
    """The server's own demand for a sign-in reads as a missing sign-in does."""
    rig.token[0] = None
    answer = rig.upstream.handle

    def guarded(request: httpx.Request) -> httpx.Response:
        if json.loads(request.content)["method"] == asks_at:
            return httpx.Response(status, headers={"www-authenticate": "Bearer"})
        return answer(request)

    rig.upstream.handle = guarded  # type: ignore[method-assign]
    claims = rig.claims() if carded else _harness(rig)
    with capture_logs() as logs:
        called = (await rig.send("tools/call", {"name": "read"}, claims=claims)).json()
        listed = (await rig.send("tools/list", claims=claims)).json()
    if carded:
        assert called["result"]["isError"] and _text(called["result"]) == RECONNECT_TEXT
        assert bool(listed["result"]["tools"]) is (asks_at == "tools/call")
        assert {e["reason"] for e in logs if e["event"].endswith("hosted_failure")} == {"no_token"}
    else:
        assert called["error"]["message"] == RECONNECT_TEXT
        assert ("error" in listed) is (asks_at == "initialize")
    needed = [e for e in logs if e["event"] == "connector_relay.reconnect_needed"]
    assert len(needed) == (2 if asks_at == "initialize" else 1), f"logged as today: {logs}"


@pytest.mark.parametrize("carded", [True, False], ids=["provider", "self-hosted"])
@pytest.mark.parametrize(
    "known",
    [
        "signed-in",
        "signed-in-on-another-agent",
        "own-sign-in-refused",
        "client-by-hand",
        "unread-key",
        "removed-key",
    ],
)
async def test_nothing_goes_out_without_a_key_to_a_server_known_to_need_one(
    rig: Rig, known: str, carded: bool
) -> None:
    """Whatever tells Daimon that the server takes a sign-in keeps today's answer."""
    rig.token[0] = None
    if known == "signed-in":
        await _sign_in(rig, url=f"{_UP}/")
    elif known == "signed-in-on-another-agent":
        await _sign_in(rig, agent_id=uuid.uuid4())
    elif known == "own-sign-in-refused":
        await _sign_in(rig, account_id=rig.account_id)
    elif known == "client-by-hand":
        rig.oauth_clients = [
            {"authorization_server_host": "auth.example.com", "mcp_servers": [_UP],
             "client_id": "cid", "client_secret": "cs"}
        ]  # fmt: skip
    elif known == "unread-key":
        async with rig.sessions.begin() as session:
            await upsert_credential(
                session,
                tenant_id=rig.tenant_id,
                agent_id=rig.agent_id,
                mcp_server_url=_UP,
                encrypted_token=encrypt_token(make_fernet(), "key"),
            )
    else:
        async with rig.sessions.begin() as session:
            await _credential_request(session, rig, "r", "mcp", rig.agent_id, rig.account_id)
            await credential_requests.set_credential_request_outcome(
                session, token="r", outcome="applied"
            )
    claims = rig.claims() if carded else _harness(rig)
    called = (await rig.send("tools/call", {"name": "read"}, claims=claims)).json()
    said = _text(called["result"]) if carded else called["error"]["message"]
    assert said == RECONNECT_TEXT, f"the person signs in again: {called}"
    assert rig.upstream.raw_requests == [], "nothing goes out without a key"


async def test_another_workspaces_sign_in_says_nothing_about_this_one(
    rig: Rig, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    """Whether a server takes a sign-in is read from this workspace alone, as on Claude."""
    other = await _make_rig(committing_sessionmaker, attended=True, place=("guild-2", "c", "t"))
    await _sign_in(other)
    rig.token[0] = None
    assert _result(await rig.send("tools/list"))["tools"], "the server is asked without a key"


@pytest.mark.parametrize("state", ["finished", "unfinished", None])
async def test_the_relay_asks_without_a_key_where_claude_does(
    rig: Rig, state: Literal["finished", "unfinished"] | None
) -> None:
    """One member's finished sign-in closes a server to everybody else, on Claude and on the
    relay. One given up does not, though its token may still be stored."""
    from daimon.core.agent_mcp_credentials import resolve_hidden_mcp_server_names

    async with rig.sessions.begin() as session:
        member = await make_account(session, tenant=rig.tenant)
    if state is not None:
        await _sign_in(rig, account_id=member.id, finished=state == "finished")
    if state == "unfinished":
        await _seed_token(rig, make_fernet(), account_id=member.id, access="left-behind")
    rig.token[0] = None
    hidden = await resolve_hidden_mcp_server_names(
        rig.sessions,
        tenant_id=rig.tenant_id,
        agent_id=rig.agent_id,
        account_id=rig.account_id,
        server_urls={_KEY: _UP},
    )
    assert hidden == (frozenset({_KEY}) if state == "finished" else frozenset())
    await rig.send("tools/list")
    assert rig.upstream.lists == (0 if state == "finished" else 1)
    assert rig.upstream.tokens <= {""}, "no key goes out, a member's own least of all"


async def test_a_list_read_without_a_key_is_kept_per_agent(rig: Rig) -> None:
    """One person's two agents never share a cached list, key or no key."""
    rig.token[0] = None
    relay, now = rig.relay(), dt.datetime.now(dt.UTC)
    async with rig.sessions.begin() as session:
        await create_origin(
            session, tenant_id=rig.tenant_id, account_id=rig.account_id, platform="discord",
            parent_channel_id="channel-1", thread_id="thread-2", responder_ma_agent_id="agent_y",
            responder_name="Writer", configuration_target_ma_agent_id=None,
            configuration_target_name=None, role=Role.USER, expires_at=now + dt.timedelta(hours=1),
            now=now, sender_foreign=False, shared_channel=False, chat_session_id="grant-2",
            attended=True,
        )  # fmt: skip
    writer = derive_agent_uuid(tenant_id=rig.tenant_id, ma_agent_id="agent_y")
    for _ in range(2):
        assert _result(await rig.send("tools/list", relay=relay))["tools"]
    assert rig.upstream.lists == 1, "an agent's own second list is cached"
    others = rig.claims(chat_agent_id=str(writer), chat_session_id="grant-2")
    assert _result(await rig.send("tools/list", relay=relay, claims=others))["tools"]
    assert rig.upstream.lists == 2, "another agent's list is read afresh"
    rig.token[0] = "signed-in-since"
    await rig.send("tools/list", relay=relay)
    assert rig.upstream.lists == 3, "a sign-in replaces the list read without one"


@pytest.mark.parametrize(
    "url,with_app,never_dialled",
    [
        (GITHUB_COPILOT_MCP_URL, "https://x/github/mcp", (True, False)),
        ("https://x/github/mcp", "https://x/github/mcp", (True, True)),
        ("https://X/github/mcp/", "https://x/github/mcp", (True, True)),
        (_UP, _UP, (False, False)),
    ],
    ids=["github", "router", "router-other-spelling", "another-server"],
)
def test_only_githubs_calls_go_to_the_router(
    url: str, with_app: str, never_dialled: tuple[bool, bool]
) -> None:
    """Once the App is set up. Without it each address stays as saved. `never_dialled`, with the
    App and without, is what no contained run may dial (`dialled_servers`)."""
    connectors = {"github": Connector("github", url, "auto")}
    for app, routed, closed in zip(
        (_APP, GithubAppSettings()), (with_app, url), never_dialled, strict=True
    ):
        assert route_github(connectors, app, "https://x/mcp")["github"].url == routed
        assert routed_through_app(app, url, "https://x/mcp") is closed


async def test_github_goes_through_the_router_and_never_asks_to_reconnect(rig: Rig) -> None:
    """With the App, `github` calls the router with the turn's own bearer (`TurnRouters`);
    no repository access names GitHub, since a Reconnect cannot grant one."""
    github = Connector("github", GITHUB_COPILOT_MCP_URL, "auto")
    rig.connectors = route_github({"github": github, _KEY: rig.connectors[_KEY]}, _APP, _PUBLIC)
    assert rig.connectors["github"].url == github_router_url(_PUBLIC)
    assert rig.connectors[_KEY].url == _UP, "other connectors keep their own server"
    rig.token[0] = None
    for url in (rig.connectors["github"].url, GITHUB_COPILOT_MCP_URL):
        rig.connectors["github"] = Connector("github", url, "auto")
        body = (await rig.send("tools/list", claims=_harness(rig), key="github")).json()
        assert body["error"]["message"] == GITHUB_TEXT, f"names GitHub: {body}"
    assert rig.upstream.raw_requests == [], "GitHub is never asked without a key"
    await _sign_in(rig)
    body = (await rig.send("tools/list", claims=_harness(rig))).json()
    assert body["error"]["message"] == RECONNECT_TEXT, f"others still reconnect: {body}"


async def test_a_failing_connector_answers_a_plain_failure(rig: Rig) -> None:
    """A redirecting connector is never followed; the model gets the plain failure."""
    rig.upstream.handle = lambda _request: httpx.Response(302, headers={"location": _PUBLIC})  # type: ignore[method-assign]
    body = (await rig.send("tools/list", claims=_harness(rig))).json()
    assert body["error"]["message"] == FAILED_TEXT, f"a plain failure: {body}"


@pytest.mark.parametrize("method", ["tools/list", "tools/call"])
@pytest.mark.parametrize("error", [McpOAuthFlowError, httpx.ConnectError])
async def test_refresh_failure_has_the_same_reply_as_a_connector_failure(
    rig: Rig, monkeypatch: pytest.MonkeyPatch, method: str, error: type[Exception]
) -> None:
    relay = rig.relay()

    async def fail_refresh(_turn: RelayTurn, _connector: Connector) -> str:
        raise error("refresh failed")

    monkeypatch.setattr(relay, "_token_for", fail_refresh)
    response = await rig.send(method, claims=_harness(rig), relay=relay)
    body = response.json()
    if method == "tools/list":
        assert body["error"]["message"] == FAILED_TEXT
    else:
        assert body["result"]["content"][0]["text"] == FAILED_TEXT


async def test_http_failure_after_token_retrieval_reports_transport(
    rig: Rig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    relay = rig.relay()
    kinds: list[str] = []

    async def fail_list(*_args: object) -> None:
        raise httpx.CloseError("upstream close failed")

    def record(_turn: RelayTurn, _code: str, _key: str, kind: str) -> None:
        kinds.append(kind)

    monkeypatch.setattr(relay, "_list", fail_list)
    monkeypatch.setattr(relay, "_report", record)
    assert (await rig.send("tools/list", claims=_harness(rig), relay=relay)).json()["error"][
        "message"
    ] == FAILED_TEXT
    assert kinds == ["transport"]


async def test_server_keys_resolve_only_in_the_turns_tenant_and_agent(rig: Rig) -> None:
    """Another agent's or tenant's credential, an unknown key, or MA's own credential fail."""
    other_agent = rig.claims(chat_agent_id=str(uuid.uuid4()))
    assert _result(await rig.send("tools/list", claims=other_agent)) == {"tools": []}, "agent"
    other_tenant = rig.claims(tenant_id=str(uuid.uuid4()))
    assert _result(await rig.send("tools/list", claims=other_tenant)) == {"tools": []}, "tenant"
    assert _result(await rig.send("tools/list", key="other")) == {"tools": []}, "unknown key"
    # Managed Agents turns can show cards and call connectors natively: no relay.
    native = _on_claude_claims(rig)
    assert _result(await rig.send("tools/list", claims=native)) == {"tools": []}, "MA gets none"
    assert "error" in (await rig.send("tools/call", {"name": "read"}, claims=native)).json()
    malformed = rig.claims(requester_account_id="not-a-uuid")
    assert _result(await rig.send("tools/list", claims=malformed)) == {"tools": []}, "malformed"
    assert set(rig.loads) == {(rig.tenant_id, rig.agent_id)}, "only this agent's spec loads"


def _harness(rig: Rig, **changes: Any) -> dict[str, Any]:
    """A self-hosted harness's credential: no card surface, asks the person itself."""
    return rig.claims(no_confirmation_surface=False, anthropic_disabled=True, **changes)


async def test_a_self_hosted_harness_runs_its_own_asks_without_a_card(rig: Rig) -> None:
    """The harness asked in-process before the call: Daimon runs it, posts no card."""
    rig.upstream.expected_wire = iter(_CALL_WIRE)
    result = _result(
        await rig.send("tools/call", {"name": "write", "arguments": {}}, claims=_harness(rig))
    )
    assert _text(result) == "done" and rig.upstream.calls == ["write"], f"ran: {result}"
    assert len(rig.upstream.raw_requests) == len(_CALL_WIRE)
    for sent, recorded in zip(rig.upstream.raw_requests, _CALL_WIRE, strict=True):
        compare_wire(sent, recorded)
    assert await _cards(rig) == [] and rig.posted == [], "no card for a harness ask"
    confirmed = _harness(rig, confirmed_call=str(uuid.uuid4()))
    assert (await rig.send("tools/list", claims=confirmed)).status_code == 403, "no pressed call"


async def test_a_self_hosted_harness_ask_is_refused_unattended(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Nobody is there to answer the harness: the unattended refusal still applies."""
    rig = await _make_rig(committing_sessionmaker, attended=False)
    sent = await rig.send("tools/call", {"name": "write", "arguments": {}}, claims=_harness(rig))
    assert _text(_result(sent)) == REFUSED_TEXT and rig.upstream.calls == [], "refused"


async def test_a_self_hosted_record_serves_only_its_daimon_signed_connectors(rig: Rig) -> None:
    """A record's relay connectors skip the operator's own credentials, fit the credential
    kind and the record's own identity."""
    from daimon.adapters.mcp.connector_relay import record_connectors
    from daimon.core.mux_backend import resource_scope
    from daimon.core.stores.domain import TurnOriginRow
    from daimon.core.stores.selfhosted_resources import SelfHostedAgents

    agent = await SelfHostedAgents(rig.sessions).create(
        resource_scope(tenant_id=str(rig.tenant_id), account_id=str(rig.account_id)),
        AgentSpec(
            name="harness",
            model=ModelRef(provider="selfhosted", id="m"),
            tools=(
                ToolSpec(name=_KEY, kind="mcp_toolset", permission="ask"),
                ToolSpec(name="bound", kind="mcp_toolset"),
            ),
            mcp_servers=(
                MCPConnection(name=_KEY, url=_UP),
                MCPConnection(
                    name="bound",
                    url="https://bound.example/mcp",
                    credential_ref="HARNESS_MCP_CRED_B",
                ),
            ),
        ),
        key="harness",
    )
    origin = cast("TurnOriginRow", type("Origin", (), {"responder_ma_agent_id": agent.ref.id}))
    own = derive_agent_uuid(tenant_id=rig.tenant_id, ma_agent_id=agent.ref.id)
    turn = replace(_turn(rig, None), agent_id=own, carded=False)
    served = await record_connectors(rig.sessions, turn, origin)
    assert set(served) == {_KEY}, f"Daimon-signed connectors only: {set(served)}"
    assert served[_KEY].permission("write") == "ask", "the harness's own permission applies"
    carded = replace(turn, carded=True)
    assert await record_connectors(rig.sessions, carded, origin) == {}, "a card turn is not its own"
    pressed = replace(carded, confirmed_call_id=uuid.uuid4())
    assert set(await record_connectors(rig.sessions, pressed, origin)) == {_KEY}, "a pressed card"
    other = replace(turn, agent_id=rig.agent_id)
    assert await record_connectors(rig.sessions, other, origin) == {}, "another identity gets none"


async def test_the_relay_stays_closed_when_turned_off(rig: Rig) -> None:
    """The switch removes the tools from a running provider turn."""
    rig.features = {"mcp_connector_relay": "off"}
    assert _result(await rig.send("tools/list")) == {"tools": []}
    assert rig.upstream.lists == 0, "and reaches no connector"
    rig.features = {}
    assert _result(await rig.send("tools/list"))["tools"]


# --- tokens ------------------------------------------------------------------------


def _turn(rig: Rig, requester: uuid.UUID | None) -> RelayTurn:
    return RelayTurn(
        tenant_id=rig.tenant_id,
        account_id=rig.account_id,
        agent_id=rig.agent_id,
        chat_session_id=rig.grant,
        platform="discord",
        external_id="guild-1",
        requester_account_id=requester,
        held=False,
        confirmed_call_id=None,
        token_jti=None,
    )


async def _seed_token(
    rig: Rig,
    fernet: MultiFernet,
    *,
    account_id: uuid.UUID | None,
    access: str,
    expires_in: dt.timedelta = dt.timedelta(hours=1),
    holder: uuid.UUID | None = None,
) -> None:
    now = dt.datetime.now(dt.UTC)
    async with rig.sessions.begin() as session:
        await store.upsert_connector_token(
            session,
            tenant_id=rig.tenant_id,
            account_id=account_id,
            agent_id=holder or rig.agent_id,
            server_url=_UP,
            access_token_encrypted=encrypt_token(fernet, access),
            refresh_token_encrypted=encrypt_token(fernet, "rt-1"),
            token_endpoint=_TOKEN_URL,
            client_id="cid",
            client_secret_encrypted=None,
            token_endpoint_auth_method="none",
            scope="read",
            resource=_UP,
            expires_at=now + expires_in,
            refresh_owner="daimon",
            now=now,
        )


async def test_a_shared_thread_sees_only_agent_wide_credentials(rig: Rig) -> None:
    """Someone else asking in a shared thread never borrows the owner's personal sign-in."""
    fernet = make_fernet()
    async with rig.sessions.begin() as session:
        guest = await make_account(session, tenant=rig.tenant)
    await _seed_token(rig, fernet, account_id=rig.account_id, access="owner-at")
    connector = rig.connectors[_KEY]
    shared = _turn(rig, guest.id)
    assert shared.shared, "a requester other than the owner is a shared thread"
    assert await relay_token(rig.sessions, fernet, shared, connector) is None, (
        "the owner's personal token is hidden from the guest"
    )
    await _seed_token(rig, fernet, account_id=None, access="agent-at")
    assert await relay_token(rig.sessions, fernet, shared, connector) == "agent-at", (
        "the agent-wide sign-in is what a shared thread uses"
    )
    own = await relay_token(rig.sessions, fernet, _turn(rig, None), connector)
    assert own == "owner-at", f"the owner's own turn uses their personal sign-in: {own}"


async def test_a_shared_threads_credential_hides_even_the_askers_personal_sign_in(
    rig: Rig,
) -> None:
    """A shared thread's provider credential signs its asker, so personal sign-ins stay hidden."""
    fernet = make_fernet()
    await _seed_token(rig, fernet, account_id=rig.account_id, access="owner-at")
    turn = relay_turn(rig.claims(requester_account_id=str(rig.account_id)))
    assert turn is not None and turn.shared, f"the signed asker marks a shared thread: {turn}"
    token = await relay_token(rig.sessions, fernet, turn, rig.connectors[_KEY])
    assert token is None, f"no personal sign-in reaches a shared thread: {token}"


async def test_a_running_turn_keeps_a_server_that_became_a_connection(rig: Rig) -> None:
    now = dt.datetime.now(dt.UTC)
    toolset = {
        "default_config": {"permission_policy": {"type": "always_ask"}},
        "configs": [{"name": "read", "permission_policy": {"type": "always_allow"}}],
    }
    async with rig.sessions.begin() as session:
        conn = await connections.create_connection(
            session,
            tenant_id=rig.tenant_id,
            key=_KEY,
            name=_KEY,
            url=_UP,
            sign_in="person",
            signed_server=None,
            added_by=None,
            preapproved=True,
        )
        row = moved_row(
            tenant_id=rig.tenant_id,
            agent_id=_MA_AGENT,
            name=_KEY,
            url=_UP,
            entry={"toolsets": [toolset]},
            connection_id=conn.id,
            moved_at=now + dt.timedelta(seconds=5),
        )
        await connection_moves.save(session, row)
    rig.connectors = {}  # it left the definition
    assert _result(await rig.send("tools/list"))["tools"], "the turn finishes with what it had"

    fernet = make_fernet()
    moved = replace(Connector(_KEY, _UP, "ask"), moved_to=(conn.id,))
    await _seed_token(rig, fernet, account_id=None, access="agent-at")
    assert await relay_token(rig.sessions, fernet, _turn(rig, None), moved) == "agent-at"
    await _seed_token(rig, fernet, account_id=rig.account_id, access="person-at", holder=conn.id)
    own = await relay_token(rig.sessions, fernet, _turn(rig, None), moved)
    assert own == "person-at", "their sign-in is found where it went"


async def test_concurrent_relay_calls_refresh_the_token_once(rig: Rig) -> None:
    """Calls racing on an expiring sign-in spend its refresh token once."""
    fernet = make_fernet()
    await _seed_token(
        rig, fernet, account_id=None, access="old-at", expires_in=dt.timedelta(seconds=10)
    )
    forms: list[dict[str, list[str]]] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        forms.append(parse_qs(request.content.decode()))
        await asyncio.sleep(0.2)  # hold the claim while the others arrive
        return httpx.Response(
            200, json={"access_token": "new-at", "refresh_token": "rt-2", "expires_in": 3600}
        )

    def http() -> httpx.AsyncClient:
        return pinned_http_client(resolve=_public, transport=httpx.MockTransport(handler))

    turn = _turn(rig, None)
    tokens = await asyncio.gather(
        *(
            relay_token(rig.sessions, fernet, turn, rig.connectors[_KEY], http_factory=http)
            for _ in range(4)
        )
    )
    assert len(forms) == 1, f"one token-endpoint call: {len(forms)}"
    assert set(tokens) == {"new-at"}, f"every call gets the refreshed token: {tokens}"


async def test_an_agent_origin_harness_reply_acts_as_its_own_agent(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """An agent answering on its own self-hosted pick: the credential the harness gets
    names that agent, as its origin does, so origin-bound tools accept it and the relay
    serves that agent's own connectors, not the shared harness record's."""
    from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
    from daimon.adapters.mcp.connector_relay import record_connectors
    from daimon.adapters.mcp.tools._channel_policy import get_verified_origin
    from daimon.core.mux_backend import resource_scope
    from daimon.core.stores.selfhosted_resources import SelfHostedAgents
    from daimon.core.turn.selfhosted_tools import mint_turn_mcp_authorization
    from daimon.core.turn_origin import current_execution_origin_id
    from mux.contracts.ids import Scope

    sessions = committing_sessionmaker
    rig = await _make_rig(sessions, attended=True)
    records = SelfHostedAgents(sessions)
    scope = resource_scope(tenant_id=str(rig.tenant_id), account_id=str(rig.account_id))
    harness = await records.create(
        scope,
        AgentSpec(name="harness", model=ModelRef(provider="selfhosted", id="m")),
        key="harness",
    )
    own = await records.create(
        scope,
        AgentSpec(
            name="researcher",
            model=ModelRef(provider="openai", id="gpt-5"),
            tools=(ToolSpec(name=_KEY, kind="mcp_toolset", permission="ask"),),
            mcp_servers=(MCPConnection(name=_KEY, url=_UP),),
        ),
        key="researcher",
    )
    now = dt.datetime.now(dt.UTC)
    async with sessions.begin() as session:
        origin = await create_origin(
            session,
            tenant_id=rig.tenant_id,
            account_id=rig.account_id,
            platform="discord",
            parent_channel_id="channel-1",
            thread_id="thread-2",
            responder_ma_agent_id=own.ref.id,
            responder_name="researcher",
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            role=Role.USER,
            expires_at=now + dt.timedelta(hours=1),
            now=now,
            sender_foreign=False,
            shared_channel=False,
            attended=True,
        )
    reset = current_execution_origin_id.set(origin.id)
    try:
        minted = await mint_turn_mcp_authorization(
            sessions,
            scope=Scope(
                tenant_id=str(rig.tenant_id),
                account_id=str(rig.account_id),
                principal_id=_USER,
                authorization_id="admitted",
            ),
            agent=harness.ref,
            agents=records,
            secret=_SECRET.encode(),
            deadline_s=300,
            now=now,
            answering_agent_id=own.ref.id,
        )
    finally:
        current_execution_origin_id.reset(reset)
    bearer = minted.header.get_secret_value().removeprefix("Bearer ")
    verifier = DaimonJWTVerifier(secret=_SECRET.encode(), sessionmaker=sessions)
    access = await verifier.verify_token(bearer)
    assert access is not None, "the harness credential verifies"
    turn = relay_turn(access.claims)
    assert turn is not None and not turn.carded, "an uncarded harness credential"
    assert turn.agent_id == derive_agent_uuid(tenant_id=rig.tenant_id, ma_agent_id=own.ref.id), (
        "the credential names the answering agent, not the harness record"
    )
    identity = auth_identity(
        rig.account_id,
        rig.tenant_id,
        role=Role.USER,
        platform="discord",
        chat_agent_id=turn.agent_id,
        chat_session_id=turn.chat_session_id,
        anthropic_disabled=True,
    )
    runtime = cast("McpRuntime", type("Runtime", (), {"session_factory": sessions}))
    verified = await get_verified_origin(runtime, identity, str(origin.id))
    assert verified is not None and verified.id == origin.id, "origin-bound tools accept it"

    async def load(relayed: RelayTurn, at: Any) -> Mapping[str, Connector]:
        return await record_connectors(sessions, relayed, at)

    relay = ConnectorRelay(
        auth=verifier,
        settings=_settings(**rig.features),
        sessionmaker=sessions,
        public_url=_PUBLIC,
        load_connectors=load,
        token_for=lambda _turn, _connector: asyncio.sleep(0, "person-token"),
        post_card=_no_card,
        open_session=rig.upstream.open,
    )
    app = Starlette(routes=[Route(CONNECTOR_ROUTE, relay.handle, methods=["GET", "POST"])])
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://daimon.example.com"
    ) as client:
        listed = await client.post(
            f"/connectors/{_KEY}",
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
            headers={"authorization": f"Bearer {bearer}"},
        )
    tools = _result(listed)["tools"]
    assert [tool["name"] for tool in tools] == ["read", "write"], f"its own connector: {tools}"


async def _no_card(_turn: RelayTurn, _origin: object, _row: HostCallCardRow) -> bool:
    return False


# --- a declared signed receiver ----------------------------------------------------


def _receiver(name: str = _KEY, **changes: Any) -> dict[str, Any]:
    return {
        "name": name,
        "audience": name,
        "issuer": "example",
        "url": "https://receiver.example.com/mcp",
        "agents": ["Researcher"],
        "workspaces": ["discord:guild-1"],
        "channel_scoped": False,
        "door": {"tools": [["read", "read"]]},
        **changes,
    }


@pytest.fixture
def discovery_app() -> Starlette:
    sessions = async_sessionmaker()

    async def unreachable(*args: object) -> Any:
        pytest.fail("Discovery without verified authority reached a connector or receiver")

    identity = McpIdentitySettings.model_validate({"servers": [_receiver()]})
    settings = _settings().model_copy(update={"mcp_identity": identity})
    relay = ConnectorRelay(
        auth=DaimonJWTVerifier(secret=_SECRET.encode(), sessionmaker=sessions),
        settings=settings,
        sessionmaker=sessions,
        public_url=_PUBLIC,
        load_connectors=unreachable,
        token_for=unreachable,
        post_card=unreachable,
        signed_door=unreachable,
    )
    return Starlette(
        routes=[Route("/mcp" + CONNECTOR_ROUTE, relay.handle, methods=["GET", "POST"])]
    )


@pytest.mark.parametrize("declared", [True, False], ids=["declared", "ordinary"])
@pytest.mark.parametrize(
    "case",
    [
        "openai-unbound",
        "openai-pinned-unbound",
        "openai-bound",
        "openai-non-provider",
        "gemini-unbound",
        "gemini-bound",
        "forged",
        "revoked",
        "rejected",
        "practice",
        "anonymous",
    ],
)
async def test_openai_template_initialize_waits_for_a_turn(
    rig: Rig, declared: bool, case: str, monkeypatch: pytest.MonkeyPatch
):
    # Keep the literal independent of the production constant so label drift fails this test.
    openai_label = "openai-agent-turn"
    rig.receivers = (_receiver("data"),)
    key = "data" if declared else _KEY
    relay = rig.relay()
    verifier = DaimonJWTVerifier(secret=_SECRET.encode(), sessionmaker=rig.sessions)
    relay._auth = verifier
    now = dt.datetime.now(dt.UTC)
    label = (
        OPENAI_PINNED_MCP_LABEL
        if case.startswith("openai-pinned")
        else NO_CONFIRMATION_LABEL
        if case.startswith("gemini-") or case == "forged"
        else openai_label
    )
    if case == "rejected":
        bearer = "invalid"
    elif case == "anonymous":
        bearer = None
    else:
        async with rig.sessions.begin() as session:
            if case == "practice":
                tenant = await make_tenant(session, id=EVAL_TENANT_ID)
                account = await make_account(session, tenant=tenant)
                tenant_id, account_id = tenant.id, account.id
            else:
                tenant_id, account_id = rig.tenant_id, rig.account_id
            bearer = await mint_agent_mcp_token(
                session,
                account_id=account_id,
                tenant_id=tenant_id,
                agent_id=rig.agent_id,
                label=label,
                secret=_SECRET.encode(),
                now=now,
                ttl_days=0.005,  # pyright: ignore[reportArgumentType]
                chat_execution=True,
                surface=None if case == "openai-non-provider" else "provider_turn",
                template_turn=not case.startswith("openai-pinned"),
            )
            if case == "revoked":
                await revoke_mcp_token(session, jti=token_jti(bearer), now=now)
        if case in {"openai-bound", "gemini-bound", "forged"}:
            claims = jwt.decode(bearer, _SECRET, algorithms=["HS256"])
            if case == "forged":
                claims[TOKEN_LABEL_CLAIM] = openai_label
            else:
                claims["chat_session_id"] = rig.grant
            bearer = jwt.encode(claims, _SECRET, algorithm="HS256")
        if case not in {"revoked", "rejected"}:
            access = await verifier.verify_receiver_token(bearer, receiver=key)
            assert access is not None
            assert access.claims[TOKEN_LABEL_CLAIM] == label
            assert access.claims["no_confirmation_surface"] is (case != "openai-non-provider")

    app = Starlette(routes=[Route("/mcp" + CONNECTOR_ROUTE, relay.handle, methods=["POST"])])
    headers = {"Authorization": f"Bearer {bearer}"} if bearer is not None else {}
    events = []
    monkeypatch.setattr(
        connector_relay, "report_ops_event", lambda *args, **kwargs: events.append(args)
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://daimon.example.com"
    ) as client:

        async def send(method: str, **fields: JsonValue) -> httpx.Response:
            return await client.post(
                f"/mcp/connectors/{key}",
                headers=headers,
                json={"jsonrpc": "2.0", "id": 9, "method": method, **fields},
            )

        with capture_logs() as logs:
            initialized = await send("initialize")
        if case in {"openai-unbound", "openai-pinned-unbound"}:
            assert initialized.status_code == 401
            error = initialized.json()
            assert error["error"] == "invalid_token"
            assert initialized.headers["www-authenticate"] == (
                f'Bearer error="invalid_token", error_description="{error["error_description"]}"'
            )
            assert [entry for entry in logs if entry["event"] == "door.hosted_request_refused"] == [
                {
                    "event": "door.hosted_request_refused",
                    "log_level": "info",
                    "server": key,
                    "method": "initialize",
                    "reason": "turn_unbound",
                }
            ]
            assert not any(entry["event"] == "connector_relay.hosted_failure" for entry in logs)
            assert not events
        elif not declared and case == "openai-non-provider":
            assert (initialized.status_code, initialized.content) == (403, b"")
        elif not declared and case in {"revoked", "rejected", "anonymous"}:
            assert (initialized.status_code, initialized.content) == (401, b"")
        else:
            assert _result(initialized)["serverInfo"]["name"] == key
        assert not rig.loads and not rig.signed and not rig.upstream.raw_requests

        if case in {"openai-unbound", "openai-pinned-unbound", "gemini-unbound", "forged"}:
            assert _result(await send("tools/list")) == {"tools": []}
            called = _result(await send("tools/call", params={"name": "read", "arguments": {}}))
            assert called["isError"] is True
            assert not rig.loads and not rig.signed and not rig.upstream.raw_requests
        elif case == "revoked":
            listed = await send("tools/list")
            if declared:
                assert _result(listed) == {"tools": []}
            else:
                assert (listed.status_code, listed.content) == (401, b"")
            assert (
                await send("tools/call", params={"name": "read", "arguments": {}})
            ).status_code == 401
            assert not rig.loads and not rig.signed and not rig.upstream.raw_requests


@pytest.mark.parametrize("declared", [True, False], ids=["declared", "ordinary"])
async def test_a_content_free_credential_reaches_no_connector(rig: Rig, declared: bool) -> None:
    """A mail-deciding step's credential is answered as an invalid one is, at a declared
    receiver too, whose own token check does not go through `verify_token`."""
    rig.receivers = (_receiver("data"),) if declared else ()
    key = "data" if declared else _KEY
    relay = rig.relay()
    relay._auth = DaimonJWTVerifier(secret=_SECRET.encode(), sessionmaker=rig.sessions)
    now = dt.datetime.now(dt.UTC)
    bearers: list[str] = []
    async with rig.sessions.begin() as session:
        for content_free in (True, False):
            minted = await mint_agent_mcp_token(
                session,
                account_id=rig.account_id,
                tenant_id=rig.tenant_id,
                agent_id=rig.agent_id,
                label=NO_CONFIRMATION_LABEL,
                secret=_SECRET.encode(),
                now=now,
                ttl_days=0.005,  # pyright: ignore[reportArgumentType]
                chat_execution=True,
                surface="provider_turn",
                workflow_execution=WorkflowExecution(uuid.uuid4(), uuid.uuid4()),
                content_free=content_free,
                template_turn=True,
            )
            claims = jwt.decode(minted, _SECRET, algorithms=["HS256"])
            bearers.append(
                jwt.encode({**claims, "chat_session_id": rig.grant}, _SECRET, algorithm="HS256")
            )
    marked, unmarked = bearers
    app = Starlette(routes=[Route("/mcp" + CONNECTOR_ROUTE, relay.handle, methods=["POST"])])
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://daimon.example.com"
    ) as client:

        async def send(bearer: str, method: str) -> httpx.Response:
            return await client.post(
                f"/mcp/connectors/{key}",
                headers={"Authorization": f"Bearer {bearer}"},
                json={"jsonrpc": "2.0", "id": 9, "method": method}
                | ({"params": {"name": "read", "arguments": {}}} if "call" in method else {}),
            )

        for method in ("initialize", "tools/list", "tools/call"):
            refused, invalid = await send(marked, method), await send("not-a-token", method)
            assert exact_answer(refused) == exact_answer(invalid)
        assert exact_answer(refused) == (401, [(b"content-length", b"0")], b"")
        assert not rig.loads and not rig.signed and not rig.upstream.raw_requests
        served = await send(unmarked, "tools/list")
    assert [tool["name"] for tool in _result(served)["tools"]] == (
        [] if declared else ["read", "write"]
    )
    assert rig.loads == [(rig.tenant_id, rig.agent_id)], "the unmarked twin is the agent's turn"


@pytest.mark.parametrize(
    ("path", "verb", "method", "status"),
    [
        (_KEY, "POST", "tools/list", 200),
        (_KEY, "POST", "initialize", 200),
        (_KEY, "POST", "ping", 200),
        (_KEY, "POST", "notifications/initialized", 202),
        (_KEY, "POST", "tools/call", 500),
        (_KEY, "POST", "oversize", 500),
        (_KEY, "GET", "tools/list", 500),
        (f"{_KEY}?other=1", "POST", "tools/list", 500),
        ("%6eotes", "POST", "tools/list", 500),
        ("ordinary", "POST", "tools/list", 500),
    ],
)
@pytest.mark.parametrize("failure", ["database", "timeout"])
async def test_receiver_discovery_during_verifier_failure(
    discovery_app: Starlette,
    monkeypatch: pytest.MonkeyPatch,
    path: str,
    verb: str,
    method: str,
    status: int,
    failure: str,
) -> None:
    async def unavailable(*args: object, **kwargs: object) -> None:
        if failure == "database":
            raise OperationalError(None, None, ConnectionError())
        raise TimeoutError

    monkeypatch.setattr(auth_verifier, "get_account_with_tenant", unavailable)
    bearer = jwt.encode({"sub": _ID}, _SECRET, algorithm="HS256")
    headers = {"Authorization": f"Bearer {bearer}"}
    if method == "oversize":
        headers["Content-Length"] = str(MAX_BODY_BYTES + 1)
        method = "tools/list"
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=discovery_app, raise_app_exceptions=False),
        base_url="https://daimon.example.com",
    ) as client:
        response = await client.request(
            verb,
            f"/mcp/connectors/{path}",
            headers=headers,
            json={"jsonrpc": "2.0", "method": method}
            | ({} if method.startswith("notifications/") else {"id": 9}),
        )
    assert response.status_code == status
    if status == 200:
        assert response.json()["id"] == 9
        if method == "tools/list":
            assert _result(response) == {"tools": []}
        elif method == "ping":
            assert _result(response) == {}
        else:
            assert _result(response)["capabilities"] == {"tools": {}}


@pytest.mark.parametrize("bearer", [None, "invalid", "unknown-account"])
async def test_receiver_discovery_keeps_rejected_credential_responses(
    discovery_app: Starlette, monkeypatch: pytest.MonkeyPatch, bearer: str | None
) -> None:
    async def unknown_account(*args: object, **kwargs: object) -> None:
        return None

    monkeypatch.setattr(auth_verifier, "get_account_with_tenant", unknown_account)
    if bearer == "unknown-account":
        bearer = jwt.encode({"sub": _ID}, _SECRET, algorithm="HS256")
    headers = {} if bearer is None else {"Authorization": f"Bearer {bearer}"}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=discovery_app), base_url="https://daimon.example.com"
    ) as client:
        body = {"jsonrpc": "2.0", "id": 9, "method": "tools/list"}
        response = await client.post(f"/mcp/connectors/{_KEY}", headers=headers, json=body)
        assert response.json() == {"jsonrpc": "2.0", "id": 9, "result": {"tools": []}}
        response = await client.post("/mcp/connectors/ordinary", headers=headers, json=body)
        assert (response.status_code, response.content) == (401, b"")
        body["method"] = "tools/call"
        response = await client.post(f"/mcp/connectors/{_KEY}", headers=headers, json=body)
        assert (response.status_code, response.content) == (401, b"")


@pytest.mark.parametrize("case", ["valid", "malformed", "declared-size", "streamed-size"])
async def test_receiver_request_body_is_bounded(discovery_app: Starlette, case: str) -> None:
    received = []
    headers = {}
    chunks = [b'{"jsonrpc":"2.0",', b'"id":9,"method":"tools/list"}']
    if case == "malformed":
        chunks = [b'{"method":"tools/list","method":"tools/call"}']
    elif case == "declared-size":
        headers["Content-Length"] = str(MAX_BODY_BYTES + 1)
    elif case == "streamed-size":
        chunks = [b" " * MAX_BODY_BYTES, b"x"]

    async def stream():
        for chunk in chunks:
            received.append(len(chunk))
            yield chunk

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=discovery_app),
        base_url="https://daimon.example.com",
    ) as client:
        response = await client.post(f"/mcp/connectors/{_KEY}", headers=headers, content=stream())

    if case == "valid":
        assert response.json() == {"jsonrpc": "2.0", "id": 9, "result": {"tools": []}}
    elif case == "malformed":
        assert response.json()["error"]["code"] == -32700
    else:
        assert (response.status_code, response.content) == (413, b"")
    assert received == ([] if case == "declared-size" else list(map(len, chunks)))


def _signed_claims(rig: Rig, **changes: Any) -> dict[str, Any]:
    return rig.claims(
        external_id="guild-1",
        platform_user_id=_USER,
        exp=int(dt.datetime.now(dt.UTC).timestamp()) + 600,
        **{TOKEN_JTI_CLAIM: str(uuid.uuid4())},
        **changes,
    )


def _on_claude_claims(rig: Rig, **changes: Any) -> dict[str, Any]:
    return _signed_claims(rig, no_confirmation_surface=False, **changes)


@pytest.mark.parametrize("features", [{"mcp_connector_relay": "on"}, {}], ids=["on", "off"])
@pytest.mark.parametrize("connected", [True, False], ids=["own-connector", "no-connector"])
@pytest.mark.parametrize(
    "changes",
    [
        {"no_confirmation_surface": False, "anthropic_disabled": True},
        {"no_confirmation_surface": False, "anthropic_disabled": True, "confirmed_call": _ID},
    ],
    ids=["self-hosted", "self-hosted-card"],
)
async def test_a_turn_that_is_not_claudes_answers_as_before_a_receiver(
    rig: Rig, changes: dict[str, Any], connected: bool, features: dict[str, str]
) -> None:
    claims = _signed_claims(rig) | changes
    rig.features = features
    if not connected:
        rig.connectors = {}
    seen: list[list[tuple[int, bytes]]] = []
    for receivers in ((), (_receiver(),)):
        rig.receivers = receivers
        seen.append(
            [
                (answer.status_code, answer.content)
                for answer in (
                    await rig.send("initialize", claims=claims),
                    await rig.send("tools/list", claims=claims),
                    await rig.send("tools/call", {"name": "read"}, claims=claims),
                )
            ]
        )
    assert seen[0] == seen[1] and not rig.signed


HOSTED_WRITE_REFUSAL = (
    "I can read company data, but I can’t make changes or save Gmail drafts here."
)


async def test_a_hosted_private_turn_gets_no_draft_from_the_receiver(committing_sessionmaker):
    rig = await _make_rig(committing_sessionmaker, attended=True, private=True)
    rig.receivers = (_receiver(door={"tools": [["read", "read"], ["google_mail_draft", "write"]]}),)
    rig.connectors = {}
    assert _result(await rig.send("tools/list")) == {"tools": []}
    result = _result(
        await rig.send(
            "tools/call",
            {"name": "google_mail_draft", "arguments": {}},
            claims=_signed_claims(rig),
        )
    )
    assert result["isError"] is True and _text(result) == HOSTED_WRITE_REFUSAL
    assert not rig.signed and not rig.upstream.calls and not rig.posted


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({}, "origin_grant_mismatch"),
        ({"chat_session_id": "missing-origin"}, "origin_missing"),
        ({"chat_session_id": None}, "turn_unbound"),
    ],
    ids=["bound", "missing-origin", "unbound"],
)
async def test_hosted_receiver_discovery_and_refusal(
    rig: Rig, changes: dict[str, Any], reason: str
) -> None:
    # OpenAI and Gemini use the same verified provider-turn claims.
    rig.receivers = (_receiver("data", door={"tools": [["read", "read"], ["write", "write"]]}),)
    claims = _signed_claims(rig) | changes
    relay = rig.relay()
    for method in ("initialize", "ping"):
        _result(await rig.send(method, claims=claims, key="data", relay=relay))
    note = await rig.send("notifications/initialized", claims=claims, key="data", relay=relay)
    assert (note.status_code, note.content) == (202, b"")
    assert not rig.loads

    with capture_logs() as logs:
        listed = await rig.send("tools/list", claims=claims, key="data", relay=relay)
        called = await rig.send(
            "tools/call",
            {"name": "read", "arguments": {"query": "private"}},
            claims=claims,
            key="data",
            relay=relay,
        )
    assert [entry for entry in logs if entry["event"] == "door.hosted_request_refused"] == [
        {
            "event": "door.hosted_request_refused",
            "log_level": "info",
            "server": "data",
            "method": method,
            "reason": reason,
        }
        for method in ("tools/list", "tools/call")
    ]
    assert not any(entry["event"] == "connector_relay.hosted_failure" for entry in logs)
    assert _result(listed) == {"tools": []}
    result = _result(called)
    assert result["isError"] is True
    assert _text(result) == REFUSE_NO_ELIGIBLE_SPACE
    refused = _result(
        await rig.send("tools/call", {"name": "write"}, claims=claims, key="data", relay=relay)
    )
    assert refused["isError"] and _text(refused) == HOSTED_WRITE_REFUSAL
    assert not rig.signed and not rig.upstream.raw_requests

    assert (await rig.send("tools/list", claims=claims, key="data", verb="GET")).status_code == 405


@pytest.mark.parametrize(
    ("failure", "key"),
    [
        ("unbound", "removed"),
        ("missing-origin", "removed"),
        ("removed", "removed"),
        ("database", "removed"),
        ("relay-off", "removed"),
        ("relay-off", "data"),
    ],
)
async def test_verified_provider_turn_keeps_its_mcp_session(
    rig: Rig, monkeypatch: pytest.MonkeyPatch, failure: str, key: str
):
    claims = _signed_claims(rig)
    rig.receivers = (_receiver("data"),)
    if failure == "unbound":
        claims["chat_session_id"] = None
    elif failure == "missing-origin":
        claims["chat_session_id"] = "missing-origin"
    elif failure == "database":

        async def unavailable(*args, **kwargs):
            raise OperationalError(None, None, ConnectionError())

        monkeypatch.setattr(connector_relay, "get_session_origin", unavailable)
    elif failure == "relay-off":
        rig.features = {"mcp_connector_relay": "off"}

    relay = rig.relay()
    initialized = await rig.send("initialize", claims=claims, key=key, relay=relay)
    assert _result(initialized)["serverInfo"]["name"] == key
    assert initialized.json()["id"] == 1
    assert _result(await rig.send("ping", claims=claims, key=key, relay=relay)) == {}
    notified = await rig.send("notifications/initialized", claims=claims, key=key, relay=relay)
    assert (notified.status_code, notified.content) == (202, b"")
    assert _result(await rig.send("tools/list", claims=claims, key=key, relay=relay)) == {
        "tools": []
    }
    call = await rig.send("tools/call", {"name": "read"}, claims=claims, key=key, relay=relay)
    assert _result(call) == {
        "isError": True,
        "content": [{"type": "text", "text": "I couldn’t use this data server. Please try again."}],
    }
    if key == "removed":
        for method in (
            "initialize",
            "ping",
            "notifications/initialized",
            "tools/list",
            "tools/call",
        ):
            denied = await rig.send(method, key=key, relay=relay, valid_credential=False)
            assert denied.status_code == 401
    assert not rig.signed and not rig.upstream.raw_requests and not rig.posted


_HOSTED_UNAVAILABLE = "I couldn’t use this data server. Please try again."
_UNKNOWN_RESULT = "I couldn't confirm whether this finished. Check before asking again."


@pytest.mark.parametrize(
    ("case", "method"),
    [
        (case, method)
        for case in (
            "origin-raises",
            "origin-times-out",
            "origin-missing",
            "origin-database-declared",
            "hosted-agent-raises",
            "hosted-agent-times-out",
            "hosted-agent-missing",
            "removed-load-raises",
            "removed-load-times-out",
            "removed-load-empty",
            "older-turn",
            "relay-off",
            "relay-off-declared",
            "hold-rpc-error",
            "reconnect-rpc-error",
            "signed-rpc-error",
            "signed-http-error",
            "signed-accepted",
            "signed-no-content",
            "signed-empty",
            "signed-non-json",
            "signed-non-object",
            "signed-no-result",
            "signed-wrong-version",
            "signed-wrong-id",
            "signed-raises",
            "token-raises",
            "needs-sign-in-raises",
        )
        for method in ("tools/list", "tools/call")
    ]
    + [
        ("upstream-rpc-error", "tools/list"),
        ("confirmed-exception", "tools/call"),
        ("unsupported", "resources/list"),
        ("unsupported", "prompts/list"),
        ("unsupported", "notifications/initialized"),
        ("unsupported-declared", "resources/list"),
    ],
)
async def test_hosted_relay_failures_have_normal_mcp_answers(
    rig: Rig, monkeypatch: pytest.MonkeyPatch, case: str, method: str
) -> None:
    claims = _signed_claims(rig)
    args = {"text": "hi"}
    key = "removed" if case.startswith(("removed-load-", "older-turn")) else _KEY
    name = "read"
    if case.startswith(("hosted-agent-", "signed-")) or case.endswith("-declared"):
        rig.receivers = (_receiver(),)
    if case.startswith("relay-off"):
        rig.features = {"mcp_connector_relay": "off"}
    if case == "hold-rpc-error":
        claims[HOLD_CLAIM] = "h"
    if case == "reconnect-rpc-error":
        await _sign_in(rig)
        rig.token[0] = None
    if case == "confirmed-exception":
        claims, _ = await _approved_credential(rig, args)
        name = "write"

    relay = rig.relay()
    origin = await relay._origin(cast(RelayTurn, relay_turn(claims)), include_hosted_receivers=True)
    assert origin is not None
    expected_text = _HOSTED_UNAVAILABLE
    settlements: list[uuid.UUID] = []
    events: list[connector_relay.OpsEvent] = []
    refusals: list[tuple[str, str, str]] = []

    async def fail_discovery(*_args: object, **_kwargs: object) -> None:
        if case == "origin-database-declared":
            raise OperationalError(None, None, ConnectionError())
        elif case.endswith("-times-out"):
            await asyncio.sleep(0)
            pytest.fail("discovery should have hit its deadline at the first suspension")
        elif case.endswith("-raises"):
            raise RuntimeError("discovery failed")

    async def found_origin(*_args: object, **_kwargs: object):
        return origin

    if case.startswith("origin-"):
        monkeypatch.setattr(relay, "_origin", fail_discovery)
    elif case.startswith(("hosted-agent-", "removed-load-")):
        # With an immediate timer, the injected wait must be the first suspension.
        monkeypatch.setattr(relay, "_origin", found_origin)
        if case.startswith("hosted-agent-"):
            monkeypatch.setattr(relay, "_load_hosted_agent", fail_discovery)
        elif case.endswith("-empty"):
            rig.connectors = {}
        else:
            monkeypatch.setattr(relay, "_load", fail_discovery)
    if case.endswith("-times-out"):
        monkeypatch.setattr(connector_relay, "FACTS_WAIT_S", 0)

    if case.startswith("signed-"):
        claims["chat_session_id"] = str(origin.id)
        monkeypatch.setattr(connector_relay, "FACTS_WAIT_S", 0)

        async def load_hosted_agent(*_args: object):
            return {}, object()

        async def signed_door(req: SessionRequest) -> Response:
            # Discovery's immediate deadline must be gone when execution suspends.
            await asyncio.sleep(0)
            rig.signed.append(req)
            if case == "signed-http-error":
                return Response(status_code=503)
            if case == "signed-accepted":
                return JSONResponse({"jsonrpc": "2.0", "id": 1, "result": {}}, status_code=202)
            if case == "signed-no-content":
                return Response(status_code=204)
            if case == "signed-empty":
                return Response()
            if case == "signed-non-json":
                return Response("Upstream unavailable")
            if case == "signed-non-object":
                return JSONResponse([])
            if case == "signed-no-result":
                return JSONResponse({"jsonrpc": "2.0", "id": 1})
            if case == "signed-wrong-version":
                return JSONResponse({"jsonrpc": "1.0", "id": 1, "result": {}})
            if case == "signed-wrong-id":
                return JSONResponse({"jsonrpc": "2.0", "id": 2, "result": {}})
            if case == "signed-raises":
                raise RuntimeError("answer lost")
            return JSONResponse(
                {"jsonrpc": "2.0", "id": 1, "error": {"code": -32000, "message": REFUSED_TEXT}}
            )

        monkeypatch.setattr(relay, "_origin", found_origin)
        monkeypatch.setattr(relay, "_load_hosted_agent", load_hosted_agent)
        monkeypatch.setattr(relay, "_signed_door", signed_door)
        if case == "signed-rpc-error":
            expected_text = REFUSED_TEXT
    if case == "hold-rpc-error":
        expected_text = REFUSED_TEXT
    if case == "reconnect-rpc-error":
        expected_text = RECONNECT_TEXT
    if case == "upstream-rpc-error":
        rig.upstream.handle = lambda _request: httpx.Response(503)  # type: ignore[method-assign]
    if case == "token-raises":
        monkeypatch.setattr(relay, "_token_for", fail_discovery)
    if case == "needs-sign-in-raises":
        rig.token[0] = None
        monkeypatch.setattr(relay, "_needs_sign_in", fail_discovery)
    if case == "confirmed-exception":
        upstream_handle = rig.upstream.handle
        finish = connector_relay.cards.finish

        def lost_reply(request: httpx.Request) -> httpx.Response:
            response = upstream_handle(request)
            if rig.upstream.calls:
                raise httpx.CloseError("upstream closed after accepting the call")
            return response

        async def finish_once(session: AsyncSession, **kwargs: Any) -> None:
            settlements.append(kwargs["card_id"])
            await finish(session, **kwargs)

        rig.upstream.handle = lost_reply  # type: ignore[method-assign]
        monkeypatch.setattr(connector_relay.cards, "finish", finish_once)
        expected_text = _UNKNOWN_RESULT

    monkeypatch.setattr(
        connector_relay, "report_ops_event", lambda _sm, event, **_kw: events.append(event)
    )
    monkeypatch.setattr(
        connector_relay,
        "log_hosted_refusal",
        lambda server, method, reason: refusals.append((server, method, reason)),
    )
    with capture_logs() as logs:
        response = await rig.send(
            method,
            {"name": name, "arguments": args},
            claims=claims,
            key=key,
            relay=relay,
            request_id=1,
        )
    errors = [log for log in logs if log["log_level"] == "error"]
    if case.startswith("unsupported"):
        assert response.status_code == 200
        assert response.json() == {
            "jsonrpc": "2.0",
            "id": 1,
            "error": {"code": -32601, "message": "Method not found"},
        }
        assert not errors and not events and not refusals
        assert not rig.loads and not rig.signed and not rig.upstream.raw_requests
        return
    expected = (
        {"tools": []}
        if method == "tools/list"
        else {"isError": True, "content": [{"type": "text", "text": expected_text}]}
    )
    assert _result(response) == expected
    assert response.json() == {"jsonrpc": "2.0", "id": 1, "result": expected}
    if case == "relay-off-declared":
        assert refusals == [(key, method, "relay_disabled")]
        assert not errors and not events
        assert not rig.upstream.calls
        return
    assert not refusals
    [operation] = events
    [error] = errors
    assert error["event"] == "connector_relay.hosted_failure"
    assert error["method"] == method
    expected_reason = {
        "origin-database-declared": "origin_lookup_unavailable",
        "hosted-agent-times-out": "agent_lookup_timeout",
        "hosted-agent-missing": "saved_agent_unavailable",
    }.get(case)
    if expected_reason is not None:
        assert error["reason"] == operation.reason == expected_reason
        assert operation.code == "connector.call_failed"
    if case.endswith("-times-out"):
        assert error["error_type"] == "TimeoutError"
    if case == "needs-sign-in-raises":
        assert not rig.upstream.raw_requests, "nothing goes out while Daimon can't tell"
    if case.endswith("-rpc-error") and case != "upstream-rpc-error":
        assert error["status"] == 200 and isinstance(error["rpc_error_code"], int)
    if case == "confirmed-exception":
        [card] = await _cards(rig)
        assert rig.upstream.calls == ["write"] and settlements == [card.id]
        assert (card.status, card.outcome) == ("failed", host_calls.CRASHED_TEXT)
    else:
        assert not rig.upstream.calls and not settlements


async def test_removed_hosted_receiver_fails_closed_using_the_bound_origin(rig: Rig) -> None:
    from daimon.core.stores.turn_origins import bind_origin_session, get_session_origin

    async with rig.sessions.begin() as session:
        origin = await get_session_origin(
            session,
            tenant_id=rig.tenant_id,
            account_id=rig.account_id,
            platform="discord",
            chat_session_id=rig.grant,
            now=dt.datetime.now(dt.UTC),
        )
        assert origin is not None
        await bind_origin_session(
            session, origin_id=origin.id, chat_session_id=rig.grant, hosted_receivers=("data",)
        )
    claims = _signed_claims(rig)
    relay = rig.relay()
    assert _result(await rig.send("tools/list", claims=claims, key="data", relay=relay)) == {
        "tools": []
    }
    call = await rig.send("tools/call", {"name": "read"}, claims=claims, key="data", relay=relay)
    assert _result(call)["isError"] is True
    assert not rig.loads and not rig.signed and not rig.upstream.raw_requests

    assert _result(await rig.send("tools/list", claims=claims, relay=relay))["tools"]
    assert rig.loads == [(rig.tenant_id, rig.agent_id)]
    assert _result(await rig.send("tools/list", claims=claims, key="other", relay=relay)) == {
        "tools": []
    }


@pytest.mark.parametrize(
    "key", [_KEY, "data", "removed"], ids=["own-connector", "receiver-only", "undeclared"]
)
async def test_a_practice_run_never_uses_a_receiver_or_a_real_connector(rig: Rig, key: str) -> None:
    # Its recorded world answers every method; without one, all are refused.
    rig.receivers = (_receiver(), _receiver("data"))
    claims = _signed_claims(rig, tenant_id=str(EVAL_TENANT_ID), no_confirmation_surface=True)
    for method, params in (
        ("initialize", {}),
        ("ping", {}),
        ("tools/list", {}),
        ("tools/call", {"name": "read"}),
    ):
        answer = await rig.send(method, params, claims=claims, key=key)
        result = _result(answer)
        if method == "initialize":
            assert result["serverInfo"]["name"] == key
        elif method == "ping":
            assert result == {}
        elif method == "tools/list":
            assert result == {"tools": []}
        else:
            assert result["isError"] and _text(result) == _HOSTED_UNAVAILABLE
    notified = await rig.send("notifications/initialized", claims=claims, key=key)
    assert (notified.status_code, notified.content) == (202, b"")
    assert not rig.loads and not rig.signed and not rig.upstream.raw_requests


async def test_hosted_receiver_keeps_the_agents_own_connector(rig: Rig) -> None:
    rig.receivers = (_receiver(door={"tools": [["read", "read"], ["write", "write"]]}),)
    rig.policy = ToolSafetyPolicy(enabled=False)
    rig.connectors = {_KEY: Connector(_KEY, _UP, "auto")}
    listed = _result(await rig.send("tools/list"))
    assert [tool["name"] for tool in listed["tools"]] == ["read", "write"]
    result = _result(await rig.send("tools/call", {"name": "write", "arguments": {}}))
    assert _text(result) == "done"
    assert rig.upstream.calls == ["write"] and not rig.signed


async def test_refused_callers_cannot_distinguish_receiver_writes(rig: Rig) -> None:
    rig.receivers = (
        _receiver(
            workspaces=["discord:other"], door={"tools": [["read", "read"], ["write", "write"]]}
        ),
    )
    rig.connectors = {}
    for claims in ({}, _on_claude_claims(rig), _signed_claims(rig)):
        read, write = [
            await rig.send("tools/call", {"name": tool}, claims=claims)
            for tool in ("read", "write")
        ]
        assert (read.status_code, read.content) == (write.status_code, write.content)
    assert not rig.signed and not rig.upstream.calls


async def test_a_managed_session_without_room_authority_gets_the_write_refusal(rig: Rig) -> None:
    from daimon.core.mcp_identity import SESSION_KIND_CLAIM

    rig.receivers = (_receiver(door={"tools": [["read", "read"], ["write", "write"]]}),)
    hold = {"platform": "discord", "channel_id": "channel-1", "client": False}
    for changes in (
        {SESSION_KIND_CLAIM: "private", HOLD_CLAIM: hold},
        {SESSION_KIND_CLAIM: "room", HOLD_CLAIM: hold},
    ):
        claims = _on_claude_claims(rig, **changes)
        response = await rig.send("tools/call", {"name": "write"}, claims=claims)
        result = _result(response)
        assert result["isError"] and _text(result) == REFUSE_WRITE_NEEDS_PERSON
    assert not rig.signed and not rig.loads


async def test_claudes_list_and_call_go_to_the_declared_receiver(rig: Rig) -> None:
    """Whatever the connectors' own switch says, and with the credential's own facts."""
    rig.receivers, rig.features = (_receiver(),), {}
    hold = {HOLD_CLAIM: {"platform": "discord", "channel_id": "channel-1", "client": False}}
    for claims in (_on_claude_claims(rig), _on_claude_claims(rig, **hold)):
        for method in ("tools/list", "tools/call"):
            assert _result(await rig.send(method, claims=claims)) == {"signed": True}
            sent = rig.signed.pop()
            assert (sent.declaration.name, sent.body["method"]) == (_KEY, method) and not rig.signed
            assert sent.raw_body == httpx.Response(200, json=sent.body).content
            credential = sent.credential
            assert (credential.tenant_id, credential.account_id, credential.agent_id) == (
                rig.tenant_id,
                rig.account_id,
                rig.agent_id,
            )
            assert credential.grant == rig.grant and credential.asker_user_id == _USER
            assert str(credential.jti) == claims[TOKEN_JTI_CLAIM]
            assert int(credential.expires_at.timestamp()) == claims["exp"]
            assert (credential.hold is not None) == (HOLD_CLAIM in claims)
    assert not rig.loads and not rig.upstream.calls, "no connector of the agent is read"


@pytest.mark.parametrize(
    "case",
    ["declared", "another-workspace", "scoped", "write-only", "another-name", "none", "eval"],
)
async def test_claude_connects_whatever_is_declared(rig: Rig, case: str) -> None:
    """A refused handshake would cost the session its tools for that turn."""
    receiver = {
        "another-workspace": _receiver(workspaces=["discord:guild-2"]),
        "scoped": _receiver(channel_scoped=True),
        "write-only": _receiver(door={"tools": [["add", "write"]]}),
        "another-name": _receiver("other"),
    }.get(case, _receiver())
    rig.receivers = () if case == "none" else (receiver,)
    claims = _on_claude_claims(rig)
    if case == "eval":
        claims["tenant_id"] = str(EVAL_TENANT_ID)
    connected = _result(await rig.send("initialize", claims=claims))
    assert connected["capabilities"] == {"tools": {}}
    assert _result(await rig.send("ping", claims=claims)) == {}
    assert not rig.signed
    if case != "declared":
        assert _result(await rig.send("tools/list", claims=claims)) == {"tools": []}
        refused = await rig.send("tools/call", {"name": "read"}, claims=claims)
        if case == "another-workspace":
            assert _result(refused) == {
                "isError": True,
                "content": [{"type": "text", "text": REFUSED_TEXT}],
            }
        else:
            assert refused.json()["error"]["message"] == REFUSED_TEXT
        assert not rig.signed


@pytest.mark.parametrize(
    "changes",
    [
        {"chat_session_id": None},
        {CHAT_EXECUTION_CLAIM: False},
        {"requester_account_id": _ID},
        {"confirmed_call": _ID},
        {"exp": None},
        {TOKEN_JTI_CLAIM: None},
        {HOLD_CLAIM: {"platform": "discord"}},
        {"workflow_run_id": "not-an-id"},
    ],
    ids=["session", "chat", "requester", "card", "expiry", "token", "hold", "binding"],
)
async def test_a_credential_of_no_claude_session_is_refused(
    rig: Rig, changes: dict[str, Any]
) -> None:
    rig.receivers = (_receiver(),)
    claims = _on_claude_claims(rig) | changes
    assert _result(await rig.send("initialize", claims=claims))["capabilities"] == {"tools": {}}
    assert _result(await rig.send("tools/list", claims=claims)) == {"tools": []}
    answer = await rig.send("notifications/initialized", claims=claims)
    assert (answer.status_code, answer.content) == (202, b"")
    answer = await rig.send("tools/call", claims=claims)
    assert (answer.status_code, answer.content) == (401, b"")
    answer = await rig.send("tools/list", claims=claims, key="undeclared")
    assert (answer.status_code, answer.content) == (403, b"")
    assert not rig.signed


def test_session_credential_keeps_only_a_complete_routine_claim() -> None:
    routine, execution = uuid.uuid4(), uuid.uuid4()
    claims = {
        "sub": str(uuid.uuid4()),
        "tenant_id": str(uuid.uuid4()),
        "chat_agent_id": str(uuid.uuid4()),
        "chat_session_id": "session-grant",
        "platform": "discord",
        "exp": 2_000_000_000,
        CHAT_EXECUTION_CLAIM: True,
        TOKEN_JTI_CLAIM: str(uuid.uuid4()),
    }
    complete = {"routine_id": str(routine), "execution_id": str(execution)}
    for ordinary_claims in (
        claims,
        claims | {"workflow_run_id": str(uuid.uuid4()), "execution_id": str(execution)},
    ):
        ordinary = session_credential(ordinary_claims)
        assert ordinary is not None and ordinary.routine_execution is None
    credential = session_credential(claims | complete)
    assert credential is not None and credential.routine_execution == (routine, execution)
    assert credential.routine_started_private is None
    for kind in (True, False):
        credential = session_credential(claims | complete | {ROUTINE_STARTED_PRIVATE_CLAIM: kind})
        assert credential is not None and credential.routine_started_private is kind
    for partial in (
        {"routine_id": str(routine)},
        {"execution_id": str(execution)},
        complete | {"workflow_run_id": str(uuid.uuid4())},
        complete | {"routine_id": "invalid"},
        *(complete | {ROUTINE_STARTED_PRIVATE_CLAIM: kind} for kind in ("true", 1, None)),
        {"execution_id": str(execution), ROUTINE_STARTED_PRIVATE_CLAIM: True},
    ):
        assert session_credential(claims | partial) is None
