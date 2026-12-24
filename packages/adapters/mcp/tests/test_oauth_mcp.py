"""`/oauth/mcp/start` and `/oauth/mcp/callback` against real Postgres, a mocked
authorization server and a fake Managed Agents.

The request rows are seeded without a posted card on purpose: the callback's
card edit would otherwise try to log the mcp process into Discord, and the
card's words are covered by the posted-controls suites.
"""

from __future__ import annotations

import json
import re
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
from anthropic.types.beta.vaults import BetaManagedAgentsCredential
from daimon.adapters.mcp.oauth_mcp import _success_page, build_oauth_mcp_routes
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.discord._credential_button import (
    edit_card_state,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    DoorServer,
    McpIdentitySettings,
    McpOAuthClientSettings,
    McpOAuthSettings,
    McpSettings,
    Settings,
)
from daimon.core.connections import connect
from daimon.core.connections import sign_in as connection_sign_in
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.here import Here
from daimon.core.connections.model import Actor, Deps, Person
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from daimon.core.continuity.messages import ConfigurationChange
from daimon.core.credential_requests import mint_request_token
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_oauth import begin_mcp_oauth_flow
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import connection_consents
from daimon.core.stores import connections as connections_store
from daimon.core.stores import connector_tokens as connector_tokens_store
from daimon.core.stores import credential_requests as requests_store
from daimon.core.stores import mcp_oauth_flows as flows_store
from daimon.core.stores.accounts import set_role
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.domain import (
    ConnectorTokenRow,
    CredentialRequestRow,
    McpOAuthFlowRow,
    Role,
)
from daimon.testing.connection_server import public_address, ready_turns
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    build_fake_anthropic,
    json_body,
    list_response,
)
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.routing import Route

_NOW = datetime(2026, 9, 15, 12, 0, tzinfo=UTC)
_MCP_URL = "https://mcp.notion.com/mcp"
_ROOT = "https://daimon.example"
_AS = {
    "issuer": "https://mcp.notion.com",
    "authorization_endpoint": "https://mcp.notion.com/authorize",
    "token_endpoint": "https://mcp.notion.com/token",
    "registration_endpoint": "https://mcp.notion.com/register",
    "token_endpoint_auth_methods_supported": ["none"],
}


@pytest.mark.parametrize(
    ("platform", "name", "url"),
    [
        ("discord", "Discord", "https://discord.com/app"),
        ("slack", "Slack", "https://app.slack.com/client/"),
        ("teams", "Teams", "https://teams.microsoft.com/"),
    ],
)
def test_oauth_success_returns_to_platform(platform: str, name: str, url: str) -> None:
    page = _success_page(server_name="Research API", agent_name="ResearchBot", platform=platform)
    body = page.body.decode()
    assert f'href="{url}"' in body
    assert f"Back to {name}" in body
    assert body.count('class="gh-primary"') == 1
    if platform == "discord":
        assert 'class="web-icon web-icon--discord"' in body
    if platform == "teams":
        assert 'class="web-icon web-icon--teams"' not in body


_CONFIGURED_CLIENT = McpOAuthClientSettings(
    authorization_server_host="mcp.notion.com",
    mcp_servers=[_MCP_URL],
    client_id="app-id",
    client_secret=SecretStr("app-secret"),
)


def _settings(
    clients: list[McpOAuthClientSettings] | None = None,
    identity: McpIdentitySettings | None = None,
) -> Settings:
    return Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
        mcp=McpSettings(jwt_secret=SecretStr("x" * 32), public_url=HttpUrl(f"{_ROOT}/mcp")),
        mcp_oauth=McpOAuthSettings(clients=clients or []),
        mcp_identity=identity or McpIdentitySettings(),
    )


def _notion(
    token_forms: list[dict[str, list[str]]],
    *,
    registrations: list[str] | None = None,
    token_body: dict[str, str] | None = None,
    token_status: int = 200,
    metadata: dict[str, object] | None = None,
    resource_scopes: list[str] | None = None,
) -> httpx.MockTransport:
    """The authorization server: discovery, registration and the token endpoint."""
    registered = registrations if registrations is not None else []

    def handler(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        if req.method == "POST" and path == "/mcp":
            return httpx.Response(401, headers={"WWW-Authenticate": "Bearer"})
        if path == "/.well-known/oauth-protected-resource/mcp":
            return httpx.Response(404)
        if path == "/.well-known/oauth-protected-resource":
            return httpx.Response(
                200,
                json={
                    "resource": "https://mcp.notion.com",
                    "authorization_servers": [_AS["issuer"]],
                }
                | ({"scopes_supported": resource_scopes} if resource_scopes else {}),
            )
        if path == "/.well-known/oauth-authorization-server":
            return httpx.Response(200, json=_AS | (metadata or {}))
        if req.method == "POST" and path == "/register":
            registered.append(f"cid{len(registered) + 1}")
            return httpx.Response(
                201, json={"client_id": registered[-1], "token_endpoint_auth_method": "none"}
            )
        if req.method == "POST" and path == "/token":
            token_forms.append(parse_qs(req.content.decode()))
            body = (
                token_body
                if token_body is not None
                else {"access_token": "at", "refresh_token": "rt"}
            )
            return httpx.Response(token_status, json=body)
        return httpx.Response(404)

    return httpx.MockTransport(handler)


def _fake_ma(
    tenant_id: uuid.UUID,
    *,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    agent_present: bool = True,
    update_status: int = 200,
) -> tuple[Any, list[dict[str, Any]], list[dict[str, Any]]]:
    created: list[dict[str, Any]] = []
    updates: list[dict[str, Any]] = []
    vault_id = "vlt_me"
    agent = ma_agent(
        id="ag_oauth",
        name="daimon",
        tenant_id=tenant_id,
        tools=[
            {
                "type": "agent_toolset_20260401",
                "configs": [],
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            }
        ],
    )
    router = MARouter()
    router.add(
        "GET",
        r"/v1/vaults",
        lambda _r, _m: list_response(
            [
                {
                    "id": vault_id,
                    "type": "vault",
                    "display_name": f"daimon-mcp:{account_id}:{agent_id}",
                    "metadata": None,
                    "archived_at": None,
                    "created_at": "2026-09-01T00:00:00Z",
                }
            ]
        ),
    )
    chat_credential = {
        "id": "vcrd_jwt",
        "type": "vault_credential",
        "vault_id": vault_id,
        "auth": {"type": "static_bearer", "mcp_server_url": f"{_ROOT}/mcp"},
        "created_at": "2026-09-01T00:00:00Z",
        "updated_at": "2026-09-01T00:00:00Z",
        "archived_at": None,
        "display_name": None,
        "metadata": {"daimon_chat_identity": str(agent_id)},
    }
    router.add(
        "GET",
        rf"/v1/vaults/{vault_id}/credentials",
        lambda _r, _m: list_response([chat_credential]),
    )

    def on_refresh(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        # Renewal precedes the OAuth grant write and does not attach a server.
        chat_credential["metadata"] = json_body(req)["metadata"]
        chat_credential["updated_at"] = _NOW.isoformat()
        response = BetaManagedAgentsCredential.model_validate(chat_credential)
        return httpx.Response(200, json=response.model_dump(mode="json"))

    router.add("POST", rf"/v1/vaults/{vault_id}/credentials/vcrd_jwt", on_refresh)

    def on_create(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        created.append(json_body(req))
        return httpx.Response(
            200,
            json={
                "id": "vcrd_oauth",
                "type": "vault_credential",
                "vault_id": vault_id,
                "auth": {"type": "mcp_oauth", "mcp_server_url": _MCP_URL},
                "created_at": "2026-09-15T12:00:00Z",
                "updated_at": "2026-09-15T12:00:00Z",
                "archived_at": None,
                "display_name": None,
                "metadata": None,
            },
        )

    router.add("POST", rf"/v1/vaults/{vault_id}/credentials", on_create)
    if agent_present:
        router.add_agent_list(agent)
        router.add_agent(agent)
    else:
        router.add_agent_list()

    def on_update(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        # Every attach attempt, refused or not.
        updates.append(json_body(req))
        if update_status != 200:
            return httpx.Response(update_status, json={"error": {"type": "api_error"}})
        return httpx.Response(200, json=agent.model_dump(mode="json"))

    router.add("POST", r"/v1/agents/ag_oauth", on_update)
    return build_fake_anthropic(router.dispatch), created, updates


async def _seed_flow(
    session: AsyncSession,
    *,
    admin: bool = False,
    with_origin: bool = False,
    target: str = "notion",
) -> tuple[McpOAuthFlowRow, uuid.UUID]:
    tenant = await make_tenant(session)
    account = await make_account(session, tenant=tenant)
    await make_platform_principal(
        session, tenant=tenant, account=account, platform=tenant.platform, external_id="requester-1"
    )
    if admin:
        await set_role(session, account.id, Role.ADMIN)
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_oauth")
    request = await requests_store.create_credential_request(
        session,
        token=mint_request_token(),
        kind="mcp_oauth",
        tenant_id=tenant.id,
        agent_id=agent_id,
        account_id=account.id,
        target=target,
        mcp_server_url=_MCP_URL,
        requester_platform_user_id="requester-1",
        channel_id="thread-1" if with_origin else "chan-1",
        platform="discord" if with_origin else None,
        parent_channel_id="chan-1" if with_origin else None,
        origin_thread_id="thread-1" if with_origin else None,
        posted_message_id="posted-1" if with_origin else None,
        expires_at=_NOW + timedelta(minutes=30),
        idempotency_key=uuid.uuid4(),
        target_ma_agent_id="ag_oauth",
        target_name="daimon",
        requested_work=None,
    )
    flow = await begin_mcp_oauth_flow(
        session, request=request, app_root_url=_ROOT, now=_NOW, state="st_" + uuid.uuid4().hex
    )
    return flow, tenant.id


async def _grants(
    sessionmaker: async_sessionmaker[AsyncSession], flow: McpOAuthFlowRow
) -> tuple[ConnectorTokenRow, ...]:
    """The requester's grants Daimon holds: a sign-in stores none in a vault."""
    async with sessionmaker() as session:
        return await connector_tokens_store.list_connector_tokens(
            session, tenant_id=flow.tenant_id, agent_id=flow.agent_id, account_id=flow.account_id
        )


def _app(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    anthropic: Any,
    transport: httpx.MockTransport,
    now: datetime = _NOW,
    deployment_default: DeploymentDefault | None = None,
    clients: list[McpOAuthClientSettings] | None = None,
    identity: McpIdentitySettings | None = None,
    connections: CallDeps | None = None,
) -> Starlette:
    runtime = McpRuntime(
        session_factory=sessionmaker,
        client=anthropic,
        settings=_settings(clients, identity),
        deployment_default=deployment_default or DeploymentDefault(),
        fernet=make_fernet(),
        connections=connections,
    )
    assert runtime.fernet is not None
    start, callback = build_oauth_mcp_routes(
        runtime=runtime,
        fernet=runtime.fernet,
        http_client_factory=lambda: httpx.AsyncClient(transport=transport),
        now=lambda: now,
    )
    return Starlette(
        routes=[
            Route("/oauth/mcp/start", start, methods=["GET"]),
            Route("/oauth/mcp/callback", callback, methods=["GET"]),
        ]
    )


async def test_start_registers_a_client_and_redirects_to_the_authorization_server(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    flow, tenant_id = await _seed_flow(db_session)
    await db_session.commit()
    anthropic, _created, _updates = _fake_ma(
        tenant_id, account_id=flow.account_id, agent_id=flow.agent_id
    )
    app = _app(db_session_factory, anthropic=anthropic, transport=_notion([]))

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        r = await client.get(f"/oauth/mcp/start?state={flow.state}")

    assert r.status_code == 302, f"start must redirect; got {r.status_code}: {r.text}"
    location = urlparse(r.headers["location"])
    assert location.path == "/authorize" and location.netloc == "mcp.notion.com"
    query = parse_qs(location.query)
    assert query["client_id"] == ["cid1"] and query["state"] == [flow.state]
    assert query["redirect_uri"] == [f"{_ROOT}/oauth/mcp/callback"]
    async with db_session_factory() as session:
        saved = await flows_store.get_flow(session, state=flow.state)
    assert saved is not None and saved.client_id == "cid1", "the registered client is on the row"


async def test_reserved_flow_stops_start_and_rolls_back_callback_consumption(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    flow, tenant_id = await _seed_flow(db_session, target="orchard-ledger")
    await db_session.commit()
    anthropic, created, updates = _fake_ma(
        tenant_id, account_id=flow.account_id, agent_id=flow.agent_id
    )
    door = DoorServer(
        name="orchard-ledger",
        url="https://orchard.example/mcp",
        issuer="daimon",
        audience="orchard-ledger",
        workspaces=["discord:1"],
        door={"tools": []},
    )

    def forbidden_request(_request: httpx.Request) -> httpx.Response:
        raise AssertionError("the reserved flow contacted its server")

    app = _app(
        db_session_factory,
        anthropic=anthropic,
        transport=httpx.MockTransport(forbidden_request),
        identity=McpIdentitySettings(servers=[door]),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        start = await client.get(f"/oauth/mcp/start?state={flow.state}")
        callback = await client.get(f"/oauth/mcp/callback?state={flow.state}&code=synthetic")
    assert start.status_code == callback.status_code == 422
    assert "This connection isn’t ready yet. Nothing was changed." in start.text
    assert "This connection isn’t ready yet. Nothing was changed." in callback.text
    async with db_session_factory() as session:
        saved = await flows_store.get_flow(session, state=flow.state)
    assert saved is not None and saved.used_at is None
    assert created == [] and updates == []
    assert await _grants(db_session_factory, flow) == ()


async def test_start_answers_an_unknown_or_spent_state_with_the_expired_page(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    flow, tenant_id = await _seed_flow(db_session)
    await flows_store.consume_flow(db_session, state=flow.state, now=_NOW)
    await db_session.commit()
    anthropic, _c, _u = _fake_ma(tenant_id, account_id=flow.account_id, agent_id=flow.agent_id)
    app = _app(db_session_factory, anthropic=anthropic, transport=_notion([]))

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        spent = await client.get(f"/oauth/mcp/start?state={flow.state}")
        unknown = await client.get("/oauth/mcp/start?state=nope")

    assert spent.status_code == 400 and "expired" in spent.text
    assert unknown.status_code == 400, "an unknown state must not leak whether it ever existed"


async def test_callback_stores_the_grant_attaches_the_server_and_is_single_use(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    flow, tenant_id = await _seed_flow(db_session, admin=True)
    await db_session.commit()
    anthropic, created, updates = _fake_ma(
        tenant_id, account_id=flow.account_id, agent_id=flow.agent_id
    )
    token_forms: list[dict[str, list[str]]] = []
    app = _app(db_session_factory, anthropic=anthropic, transport=_notion(token_forms))

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get(f"/oauth/mcp/start?state={flow.state}")
        done = await client.get(f"/oauth/mcp/callback?code=code123&state={flow.state}")
        replay = await client.get(f"/oauth/mcp/callback?code=code123&state={flow.state}")

    assert done.status_code == 200 and "Connected notion" in done.text, done.text
    assert token_forms[0]["code"] == ["code123"], "the callback's code is exchanged"
    (grant,) = await _grants(db_session_factory, flow)
    assert grant.server_url == _MCP_URL and created == [], "Daimon holds the grant, no vault"
    assert [s["name"] for s in updates[0]["mcp_servers"]] == ["notion"], "the server is attached"
    assert replay.status_code == 400, "a replayed callback finds the flow already spent"
    async with db_session_factory() as session:
        request = await requests_store.peek_credential_request(session, token=flow.request_token)
    assert request is not None and request.outcome == "applied", "the request records its outcome"


async def test_callback_with_a_provider_error_declines_without_touching_ma(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    flow, tenant_id = await _seed_flow(db_session)
    await db_session.commit()
    anthropic, created, updates = _fake_ma(
        tenant_id, account_id=flow.account_id, agent_id=flow.agent_id
    )
    app = _app(db_session_factory, anthropic=anthropic, transport=_notion([]))

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        r = await client.get(f"/oauth/mcp/callback?error=access_denied&state={flow.state}")

    assert r.status_code == 200 and "cancelled" in r.text
    assert not await _grants(db_session_factory, flow) and created == [] and updates == [], (
        "a declined sign-in stores and attaches nothing"
    )
    body = json.dumps({"created": created})
    assert "mcp_oauth" not in body
    async with db_session_factory() as session:
        request = await requests_store.peek_credential_request(session, token=flow.request_token)
    assert request is not None and request.outcome == "declined", "the card does not stay pending"


async def test_callback_for_a_deleted_agent_stores_the_grant_but_says_nothing_was_attached(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    flow, tenant_id = await _seed_flow(db_session)
    await db_session.commit()
    anthropic, _created, updates = _fake_ma(
        tenant_id, account_id=flow.account_id, agent_id=flow.agent_id, agent_present=False
    )
    app = _app(db_session_factory, anthropic=anthropic, transport=_notion([]))

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get(f"/oauth/mcp/start?state={flow.state}")
        r = await client.get(f"/oauth/mcp/callback?code=code123&state={flow.state}")

    assert r.status_code == 200 and "agent is gone" in r.text, r.text
    assert "Connected notion" not in r.text, "no success page for a server nothing uses"
    assert len(await _grants(db_session_factory, flow)) == 1 and updates == [], (
        "the grant is kept; there is no agent to attach"
    )
    async with db_session_factory() as session:
        request = await requests_store.peek_credential_request(session, token=flow.request_token)
    assert request is not None and request.outcome == "write_failed"


async def test_editing_the_card_without_a_discord_bot_token_does_not_raise(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The grant is stored before the card is edited; a deployment whose mcp
    process has no Discord token must not turn that into a failed callback."""
    runtime = McpRuntime(
        session_factory=db_session_factory,
        client=build_fake_anthropic(MARouter().dispatch),
        settings=_settings(),
        deployment_default=DeploymentDefault(),
        fernet=make_fernet(),
    )
    assert runtime.settings.discord is None, "the mcp process here has no Discord token"
    row = CredentialRequestRow(
        token="crq_x",
        kind="mcp_oauth",
        tenant_id=uuid.uuid4(),
        agent_id=uuid.uuid4(),
        account_id=uuid.uuid4(),
        target="notion",
        mcp_server_url=_MCP_URL,
        requester_platform_user_id="1",
        channel_id="2",
        platform="discord",
        origin_thread_id="2",
        posted_message_id="3",
        idempotency_key=uuid.uuid4(),
        created_at=_NOW,
        expires_at=_NOW + timedelta(minutes=30),
        used_at=_NOW,
    )
    await edit_card_state(
        runtime,
        row=row,
        state="applied",
        outcome=ConfigurationChange(
            target_name="daimon", kind="mcp", availability="next_message", detail="notion"
        ),
    )


async def test_opening_the_start_link_twice_registers_one_client(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The code the provider issues must be exchanged as the client that asked for it."""
    flow, tenant_id = await _seed_flow(db_session)
    await db_session.commit()
    anthropic, _c, _u = _fake_ma(tenant_id, account_id=flow.account_id, agent_id=flow.agent_id)
    registrations: list[str] = []
    app = _app(
        db_session_factory, anthropic=anthropic, transport=_notion([], registrations=registrations)
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        first = await client.get(f"/oauth/mcp/start?state={flow.state}")
        second = await client.get(f"/oauth/mcp/start?state={flow.state}")

    assert registrations == ["cid1"], "the second open registers nothing new"
    ids = [parse_qs(urlparse(r.headers["location"]).query)["client_id"] for r in (first, second)]
    assert ids == [["cid1"], ["cid1"]], "both redirects carry the same client"


async def test_callback_with_an_unusable_token_body_settles_the_card_instead_of_crashing(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    flow, tenant_id = await _seed_flow(db_session)
    await db_session.commit()
    anthropic, _created, _u = _fake_ma(
        tenant_id, account_id=flow.account_id, agent_id=flow.agent_id
    )
    app = _app(
        db_session_factory,
        anthropic=anthropic,
        transport=_notion([], token_body={"token_type": "bearer"}),
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get(f"/oauth/mcp/start?state={flow.state}")
        r = await client.get(f"/oauth/mcp/callback?code=code123&state={flow.state}")

    assert r.status_code == 502 and "did not complete" in r.text, r.text
    assert not await _grants(db_session_factory, flow), "nothing is stored without an access token"
    async with db_session_factory() as session:
        request = await requests_store.peek_credential_request(session, token=flow.request_token)
    assert request is not None and request.outcome == "write_failed", "the card is not left pending"


async def test_callback_settles_the_card_when_managed_agents_refuses_the_attach(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """An MA blip after the exchange is the exchange_failed page, not a traceback."""
    flow, tenant_id = await _seed_flow(db_session, admin=True)
    await db_session.commit()
    anthropic, created, updates = _fake_ma(
        tenant_id, account_id=flow.account_id, agent_id=flow.agent_id, update_status=503
    )
    app = _app(db_session_factory, anthropic=anthropic, transport=_notion([]))

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get(f"/oauth/mcp/start?state={flow.state}")
        r = await client.get(f"/oauth/mcp/callback?code=code123&state={flow.state}")

    assert r.status_code == 502 and "did not complete" in r.text, r.text
    assert created == [], "nothing was written to a vault"
    assert updates, "the attach was tried (and refused), not skipped"
    async with db_session_factory() as session:
        request = await requests_store.peek_credential_request(session, token=flow.request_token)
    assert request is not None and request.outcome == "write_failed", "the card is not left pending"


@pytest.mark.parametrize("requester_is_admin", [False, True], ids=["member", "admin"])
async def test_a_pin_added_between_the_click_and_the_callback_stops_the_connection(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    requester_is_admin: bool,
) -> None:
    """The flow was started for an unpinned agent; by the callback it is pinned to a
    channel the request didn't come from. No grant, no attach, unless an admin."""
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.core.stores.access_policy import set_access_policy
    from daimon.core.stores.accounts import set_role
    from daimon.core.stores.domain import Role

    flow, tenant_id = await _seed_flow(db_session)
    await db_session.commit()
    anthropic, _created, updates = _fake_ma(
        tenant_id, account_id=flow.account_id, agent_id=flow.agent_id
    )
    app = _app(db_session_factory, anthropic=anthropic, transport=_notion([]))

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get(f"/oauth/mcp/start?state={flow.state}")
        async with db_session_factory.begin() as session:
            await set_access_policy(
                session,
                tenant_id=tenant_id,
                policy=TenantAccessPolicy(agent_channel_pins={"daimon": ("C_PINNED",)}),
            )
            if requester_is_admin:
                await set_role(session, flow.account_id, Role.ADMIN)
        done = await client.get(f"/oauth/mcp/callback?code=code123&state={flow.state}")

    if requester_is_admin:
        assert done.status_code == 200 and "Connected notion" in done.text, done.text
        assert await _grants(db_session_factory, flow) and updates
    else:
        assert done.status_code == 403 and "runs only in certain channels" in done.text, done.text
        assert not await _grants(db_session_factory, flow), "no grant is stored"
        assert updates == [], "nothing is attached"


async def test_a_pin_added_during_the_code_exchange_stores_no_grant(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Model gap G_oauth_check_before_write: the access rule is asked again after
    the token exchange and before anything reaches the vault, so a pin that lands
    while the exchange is in flight stores no grant and attaches nothing."""
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.core.stores.access_policy import set_access_policy

    flow, tenant_id = await _seed_flow(db_session)
    await db_session.commit()
    anthropic, _created, updates = _fake_ma(
        tenant_id, account_id=flow.account_id, agent_id=flow.agent_id
    )
    inner = _notion([])

    async def pin_during_exchange(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path == "/token":
            async with db_session_factory.begin() as session:
                await set_access_policy(
                    session,
                    tenant_id=tenant_id,
                    policy=TenantAccessPolicy(agent_channel_pins={"daimon": ("C_PINNED",)}),
                )
        return await inner.handle_async_request(req)

    app = _app(
        db_session_factory, anthropic=anthropic, transport=httpx.MockTransport(pin_during_exchange)
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get(f"/oauth/mcp/start?state={flow.state}")
        done = await client.get(f"/oauth/mcp/callback?code=code123&state={flow.state}")

    assert done.status_code == 403 and "runs only in certain channels" in done.text, done.text
    assert not await _grants(db_session_factory, flow), "no grant is stored"
    assert updates == [], "nothing is attached"


@pytest.mark.parametrize(
    ("clients", "kept"),
    [(None, "read"), ([_CONFIGURED_CLIENT], "read offline_access")],
    ids=["registered", "configured"],
)
async def test_only_a_configured_client_keeps_offline_access_in_the_refresh_scope(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    clients: list[McpOAuthClientSettings] | None,
    kept: str,
) -> None:
    flow, tenant_id = await _seed_flow(db_session, admin=True)
    await db_session.commit()
    anthropic, _created, _u = _fake_ma(
        tenant_id, account_id=flow.account_id, agent_id=flow.agent_id
    )
    transport = _notion(
        [],
        token_body={"access_token": "at", "refresh_token": "rt", "scope": "read"},
        metadata={
            "scopes_supported": ["read", "offline_access"],
            "token_endpoint_auth_methods_supported": ["none", "client_secret_post"],
        },
        resource_scopes=["read", "offline_access"],
    )
    app = _app(db_session_factory, anthropic=anthropic, transport=transport, clients=clients)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get(f"/oauth/mcp/start?state={flow.state}")
        done = await client.get(f"/oauth/mcp/callback?code=code123&state={flow.state}")

    assert done.status_code == 200, done.text
    (grant,) = await _grants(db_session_factory, flow)
    assert grant.scope == kept, (
        "a registered client stores the scope the server granted, byte for byte; only a "
        "configured client keeps the offline_access its sign-in asked for"
    )


async def test_a_configured_client_with_a_wrong_secret_sends_the_person_to_the_operator(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    flow, tenant_id = await _seed_flow(db_session)
    await db_session.commit()
    anthropic, _created, updates = _fake_ma(
        tenant_id, account_id=flow.account_id, agent_id=flow.agent_id
    )
    transport = _notion(
        [],
        token_status=401,
        token_body={"error": "invalid_client", "error_description": "bad secret"},
    )
    app = _app(
        db_session_factory, anthropic=anthropic, transport=transport, clients=[_CONFIGURED_CLIENT]
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get(f"/oauth/mcp/start?state={flow.state}")
        r = await client.get(f"/oauth/mcp/callback?code=code123&state={flow.state}")

    assert r.status_code == 502 and "not set up correctly" in r.text, r.text
    assert "Ask the operator" in r.text, "retrying cannot fix a wrong secret"
    assert not await _grants(db_session_factory, flow) and updates == [], (
        "a refused client stores and attaches nothing"
    )
    async with db_session_factory() as session:
        request = await requests_store.peek_credential_request(session, token=flow.request_token)
    assert request is not None and request.outcome == "write_failed", "the card is not left pending"


@pytest.mark.parametrize(
    ("clients", "page"),
    [(None, "cancelled"), ([_CONFIGURED_CLIENT], "not set up correctly")],
    ids=["registered", "configured"],
)
async def test_an_authorization_server_error_names_the_configuration_only_for_a_configured_client(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    clients: list[McpOAuthClientSettings] | None,
    page: str,
) -> None:
    flow, tenant_id = await _seed_flow(db_session)
    await db_session.commit()
    anthropic, _created, _u = _fake_ma(
        tenant_id, account_id=flow.account_id, agent_id=flow.agent_id
    )
    app = _app(db_session_factory, anthropic=anthropic, transport=_notion([]), clients=clients)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get(f"/oauth/mcp/start?state={flow.state}")
        r = await client.get(f"/oauth/mcp/callback?error=invalid_request&state={flow.state}")

    assert page in r.text, f"expected the {page!r} page; got {r.text}"
    assert not await _grants(db_session_factory, flow), (
        "nothing is stored when the authorization server refuses"
    )


async def test_start_names_the_configuration_when_a_configured_client_does_not_fit(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    flow, tenant_id = await _seed_flow(db_session)
    await db_session.commit()
    anthropic, _c, _u = _fake_ma(tenant_id, account_id=flow.account_id, agent_id=flow.agent_id)
    transport = _notion([], metadata={"token_endpoint": "https://elsewhere.example.com/token"})
    app = _app(
        db_session_factory, anthropic=anthropic, transport=transport, clients=[_CONFIGURED_CLIENT]
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        r = await client.get(f"/oauth/mcp/start?state={flow.state}")

    assert r.status_code == 502 and "not set up correctly" in r.text, (
        "a token endpoint off the configured host is the operator's to fix, not a server "
        f"that cannot do sign-in; got {r.text}"
    )


async def _seed_connection_flow(session: AsyncSession) -> tuple[McpOAuthFlowRow, uuid.UUID]:
    tenant = await make_tenant(session)
    account = await make_account(session, tenant=tenant)
    conn = await connections_store.create_connection(
        session,
        tenant_id=tenant.id,
        key="docs",
        name="Docs",
        url=_MCP_URL,
        sign_in="person",
        signed_server=None,
        added_by=None,
    )
    link = await connection_sign_in.begin(
        session, Person(tenant.id, account.id, "discord", "requester-1", "g-1"), conn, _ROOT, _NOW
    )
    flow = await flows_store.get_flow(session, state=parse_qs(urlparse(link).query)["state"][0])
    assert flow is not None
    return flow, conn.id


async def test_a_connection_sign_in_finishes_under_an_agent_pin_and_touches_no_agent(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A pin rule has no agent to judge here (it would refuse every member), and a connection
    attaches nothing: the grant is stored for the person and Managed Agents is never called."""
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.core.stores.access_policy import set_access_policy

    flow, _ = await _seed_connection_flow(db_session)
    await set_access_policy(
        db_session,
        tenant_id=flow.tenant_id,
        policy=TenantAccessPolicy(agent_channel_pins={"daimon": ("C_PINNED",)}),
    )
    await db_session.commit()
    app = _app(
        db_session_factory,
        anthropic=build_fake_anthropic(MARouter().dispatch),
        transport=_notion([]),
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get(f"/oauth/mcp/start?state={flow.state}")
        done = await client.get(f"/oauth/mcp/callback?code=code123&state={flow.state}")

    assert done.status_code == 200 and "Signed in to Docs" in done.text, done.text
    (grant,) = await _grants(db_session_factory, flow)
    assert grant.server_url == _MCP_URL and grant.agent_id == flow.agent_id


async def test_a_connection_removed_while_signing_in_stores_no_grant(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    flow, connection_id = await _seed_connection_flow(db_session)
    await connections_store.delete_connection(
        db_session, tenant_id=flow.tenant_id, connection_id=connection_id
    )
    await db_session.commit()
    app = _app(
        db_session_factory,
        anthropic=build_fake_anthropic(MARouter().dispatch),
        transport=_notion([]),
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get(f"/oauth/mcp/start?state={flow.state}")
        done = await client.get(f"/oauth/mcp/callback?code=code123&state={flow.state}")

    assert "Nothing was signed in" in done.text, done.text
    assert not await _grants(db_session_factory, flow), "no grant is stored"


@pytest.mark.parametrize("answer", ["code=code123", "error=access_denied"])
async def test_the_card_that_connects_a_server_goes_on_after_the_sign_in(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], answer: str
) -> None:
    """The agent may use it there, and the work starts, when they come back; neither when they
    decline."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    anthropic, _, _ = _fake_ma(tenant.id, account_id=account.id, agent_id=uuid.uuid4())
    changes = Deps(
        sessions=db_session_factory, client=anthropic, fernet=make_fernet(),
        identity=McpIdentitySettings(), public_url=None, clock=lambda: _NOW,
    )  # fmt: skip
    upstream = UpstreamDeps(
        sessions=db_session_factory, fernet=changes.fernet, identity=changes.identity,
        clock=lambda: _NOW, resolve=public_address, wire=_notion([]),
    )  # fmt: skip
    deps = CallDeps(
        upstream=upstream, settings=_settings(), tools=ToolsCache(), app_root_url=_ROOT,
        changes=changes,
    )  # fmt: skip
    asker = Actor(Person(tenant.id, account.id, "discord", "requester-1", "g-1"), admin=True)
    agent = await anthropic.beta.agents.retrieve("ag_oauth")
    card = await connect.propose(deps, asker, url=_MCP_URL, name=None, here=Here("dm:1"))
    assert isinstance(card, connect.Proposed), card
    async with db_session_factory.begin() as session:
        row = await requests_store.create_credential_request(
            session, token=mint_request_token(), kind="connect", tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent.id),
            account_id=account.id, target=card.name, mcp_server_url=card.url,
            shown=card.shown.model_dump(mode="json"), own_turn=True,
            requester_platform_user_id="requester-1", channel_id="thread-1", platform="discord",
            parent_channel_id="chan-1", origin_thread_id="thread-1",
            expires_at=_NOW + timedelta(minutes=30), idempotency_key=uuid.uuid4(),
            target_ma_agent_id=agent.id, target_name="daimon", requested_work="file this bug",
        )  # fmt: skip
    pressed = await connect.press(deps, asker, row.token, choice="me")
    assert pressed.kind == "link" and pressed.link is not None
    state = parse_qs(urlparse(pressed.link).query)["state"][0]
    app = _app(db_session_factory, anthropic=anthropic, transport=_notion([]), connections=deps)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get(f"/oauth/mcp/start?state={state}")
        page = await client.get(f"/oauth/mcp/callback?{answer}&state={state}")

    async with db_session_factory() as session:
        yes = ConsentKey(tenant.id, account.id, agent.id, "discord", "dm:1")
        allowed = await connection_consents.held(session, yes, now=datetime.now(UTC))
        works = [work for _, _, work in await ready_turns(session)]
        after = await requests_store.peek_credential_request(session, token=row.token)
    assert after is not None
    if answer.startswith("code"):
        assert "Signed in to" in page.text and "go back to your chat" in page.text, page.text
        assert len(allowed) == 1 and works == ["file this bug"] and after.outcome == "applied"
    else:
        assert "cancelled" in page.text and (allowed, works, after.outcome) == ({}, [], "declined")
