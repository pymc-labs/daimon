"""`/oauth/mcp/start` and `/oauth/mcp/callback` against real Postgres, a mocked
authorization server and a fake Managed Agents.

The request rows are seeded without a posted card on purpose: the callback's
card edit would otherwise try to log the mcp process into Discord, and the
card's words are covered by the posted-controls suites.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
from daimon.adapters.mcp.oauth_mcp import build_oauth_mcp_routes
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.discord._credential_button import (
    edit_card_state,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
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
from daimon.core.credential_requests import mint_request_token
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_oauth import begin_mcp_oauth_flow
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import connection_consents
from daimon.core.stores import connections as connections_store
from daimon.core.stores import connector_tokens as connector_tokens_store
from daimon.core.stores import credential_requests as requests_store
from daimon.core.stores import mcp_oauth_flows as flows_store
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.domain import (
    ConnectorTokenRow,
    CredentialRequestRow,
    McpOAuthFlowRow,
)
from daimon.core.stores.platform_names import KnownName, upsert_user_names
from daimon.core.stores.workspace_members import replace_members
from daimon.testing.connection_server import public_address, ready_turns
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    build_fake_anthropic,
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


_CONFIGURED_CLIENT = McpOAuthClientSettings(
    authorization_server_host="mcp.notion.com",
    mcp_servers=[_MCP_URL],
    client_id="app-id",
    client_secret=SecretStr("app-secret"),
)


def _settings(
    clients: list[McpOAuthClientSettings] | None = None,
) -> Settings:
    return Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
        mcp=McpSettings(jwt_secret=SecretStr("x" * 32), public_url=HttpUrl(f"{_ROOT}/mcp")),
        mcp_oauth=McpOAuthSettings(clients=clients or []),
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


def _fake_ma(tenant_id: uuid.UUID) -> Any:
    router = MARouter()
    router.add_agent(ma_agent(id="ag_oauth", name="daimon", tenant_id=tenant_id))
    return build_fake_anthropic(router.dispatch)


async def _seed_old_flow(session: AsyncSession) -> McpOAuthFlowRow:
    """The flow of a link made while a server still went on an agent itself."""
    tenant = await make_tenant(session)
    account = await make_account(session, tenant=tenant)
    request = await requests_store.create_credential_request(
        session,
        token=mint_request_token(),
        kind="mcp_oauth",
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_oauth"),
        account_id=account.id,
        target="notion",
        mcp_server_url=_MCP_URL,
        requester_platform_user_id="requester-1",
        channel_id="chan-1",
        expires_at=_NOW + timedelta(minutes=30),
        idempotency_key=uuid.uuid4(),
        target_ma_agent_id="ag_oauth",
        target_name="daimon",
        requested_work=None,
    )
    return await begin_mcp_oauth_flow(
        session, request=request, app_root_url=_ROOT, now=_NOW, state="st_" + uuid.uuid4().hex
    )


async def _seed_connection_flow(
    session: AsyncSession, *, person: str | None = None, workspace: str | None = None
) -> tuple[McpOAuthFlowRow, uuid.UUID]:
    """A sign-in link for a connection; `person` and `workspace` are the names chat has stored."""
    tenant = await make_tenant(session)
    account = await make_account(session, tenant=tenant)
    if person is not None:
        await make_platform_principal(
            session, platform="discord", external_id="requester-1", tenant=tenant, account=account
        )
        await upsert_user_names(
            session,
            tenant_id=tenant.id,
            platform="discord",
            names={"requester-1": KnownName(display_name=person)},
        )
    if workspace is not None:
        await replace_members(
            session, tenant_id=tenant.id, members={}, workspace_name=workspace, now=_NOW
        )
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
    transport: httpx.MockTransport,
    now: datetime = _NOW,
    clients: list[McpOAuthClientSettings] | None = None,
    connections: CallDeps | None = None,
    anthropic: Any = None,
) -> Starlette:
    runtime = McpRuntime(
        session_factory=sessionmaker,
        client=anthropic or build_fake_anthropic(MARouter().dispatch),
        settings=_settings(clients),
        deployment_default=DeploymentDefault(),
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
            Route("/oauth/mcp/start", start, methods=["GET", "POST"]),
            Route("/oauth/mcp/callback", callback, methods=["GET"]),
        ]
    )


async def test_start_registers_a_client_and_redirects_to_the_authorization_server(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    flow, _ = await _seed_connection_flow(db_session)
    await db_session.commit()
    app = _app(db_session_factory, transport=_notion([]))

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        r = await client.post(f"/oauth/mcp/start?state={flow.state}")

    assert r.status_code == 303, f"start must redirect; got {r.status_code}: {r.text}"
    location = urlparse(r.headers["location"])
    assert location.path == "/authorize" and location.netloc == "mcp.notion.com"
    query = parse_qs(location.query)
    assert query["client_id"] == ["cid1"] and query["state"] == [flow.state]
    assert query["redirect_uri"] == [f"{_ROOT}/oauth/mcp/callback"]
    async with db_session_factory() as session:
        saved = await flows_store.get_flow(session, state=flow.state)
    assert saved is not None and saved.client_id == "cid1", "the registered client is on the row"


async def test_opening_the_start_link_shows_whose_it_is_and_changes_nothing(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A link passed to someone else, or fetched by a preview, must not sign in to anything."""
    flow, _ = await _seed_connection_flow(db_session, person="Ada", workspace="Acme")
    await db_session.commit()
    registrations: list[str] = []
    app = _app(
        db_session_factory,
        transport=_notion(
            [],
            registrations=registrations,
            metadata={"authorization_endpoint": "https://login.notion.example/authorize"},
        ),
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        for _ in range(2):
            page = await client.get(f"/oauth/mcp/start?state={flow.state}")
        started = await client.post(f"/oauth/mcp/start?state={flow.state}")

    assert page.status_code == 200 and "location" not in page.headers, "it asks, it does not go"
    for said in (
        "Connect Docs",
        "Ada's Daimon in Acme",
        "Server: mcp.notion.com",
        "sign in at: login.notion.example",
        "Continue",
        "Not you? Close this page.",
    ):
        assert said in page.text, f"{said!r} missing from {page.text}"
    assert f'action="/oauth/mcp/start?state={flow.state}"' in page.text and "post" in page.text
    assert registrations == ["cid1"], "only Continue registered a client, and only once"
    assert started.status_code == 303 and "login.notion.example" in started.headers["location"]


async def test_the_start_page_names_the_platform_when_chat_has_no_names_stored(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    flow, _ = await _seed_connection_flow(db_session)
    await db_session.commit()
    app = _app(db_session_factory, transport=_notion([]))

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        page = await client.get(f"/oauth/mcp/start?state={flow.state}")

    assert "this account's Daimon in Discord server" in page.text, page.text


@pytest.mark.parametrize("method", ["get", "post"])
async def test_a_start_link_that_is_spent_or_unknown_says_what_it_said_before(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], method: str
) -> None:
    flow, _ = await _seed_connection_flow(db_session)
    await flows_store.consume_flow(db_session, state=flow.state, now=_NOW)
    await db_session.commit()
    app = _app(db_session_factory, transport=_notion([]))

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        pages = [
            await client.request(method.upper(), f"/oauth/mcp/start?state={state}")
            for state in (flow.state, "nope")
        ]

    assert [(p.status_code, "expired" in p.text) for p in pages] == [(400, True)] * 2


@pytest.mark.parametrize(
    ("sender", "signed_in"),
    [
        ("https://mcp.notion.com", True),
        ("https://honest.example.org", False),
        ("https://mcp.notion.com/", False),
        ("", False),
    ],
    ids=["its-own", "another-provider", "slash-added", "empty"],
)
async def test_a_callback_that_names_another_sender_is_refused(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    sender: str,
    signed_in: bool,
) -> None:
    """RFC 9207: the answer's `iss` must be the issuer the person was sent to."""
    flow, _ = await _seed_connection_flow(db_session)
    await db_session.commit()
    token_forms: list[dict[str, list[str]]] = []
    app = _app(db_session_factory, transport=_notion(token_forms))

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.post(f"/oauth/mcp/start?state={flow.state}")
        r = await client.get(
            "/oauth/mcp/callback", params={"code": "c", "state": flow.state, "iss": sender}
        )

    assert ("Signed in to" in r.text) is signed_in, r.text
    assert bool(token_forms) is signed_in, "the code goes to the token endpoint only if it is ours"
    assert bool(await _grants(db_session_factory, flow)) is signed_in
    if not signed_in:
        assert r.status_code == 400 and "another server" in r.text, r.text


async def test_a_link_from_before_connections_answers_plainly_and_connects_nothing(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    flow = await _seed_old_flow(db_session)
    await db_session.commit()

    def nobody(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"an old link asked {request.url}")

    app = _app(db_session_factory, transport=httpx.MockTransport(nobody))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        start = await client.get(f"/oauth/mcp/start?state={flow.state}")
        back = await client.get(f"/oauth/mcp/callback?state={flow.state}&code=code123")
    for page in (start, back):
        assert page.status_code == 200 and "no longer used" in page.text, page.text
        assert "add the server as a connection" in page.text, "it says what to do instead"
    assert await _grants(db_session_factory, flow) == ()


async def test_start_answers_an_unknown_or_spent_state_with_the_expired_page(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    flow, _ = await _seed_connection_flow(db_session)
    await flows_store.consume_flow(db_session, state=flow.state, now=_NOW)
    await db_session.commit()
    app = _app(db_session_factory, transport=_notion([]))

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        spent = await client.get(f"/oauth/mcp/start?state={flow.state}")
        unknown = await client.get("/oauth/mcp/start?state=nope")

    assert spent.status_code == 400 and "expired" in spent.text
    assert unknown.status_code == 400, "an unknown state must not leak whether it ever existed"


async def test_callback_with_a_provider_error_declines(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    flow, _ = await _seed_connection_flow(db_session)
    await db_session.commit()
    app = _app(db_session_factory, transport=_notion([]))

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        r = await client.get(f"/oauth/mcp/callback?error=access_denied&state={flow.state}")

    assert r.status_code == 200 and "cancelled" in r.text
    assert not await _grants(db_session_factory, flow), "a declined sign-in stores nothing"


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
        state="refused",
        refusal="sign_in_declined",
    )


async def test_opening_the_start_link_twice_registers_one_client(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The code the provider issues must be exchanged as the client that asked for it."""
    flow, _ = await _seed_connection_flow(db_session)
    await db_session.commit()
    registrations: list[str] = []
    app = _app(db_session_factory, transport=_notion([], registrations=registrations))

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        first = await client.post(f"/oauth/mcp/start?state={flow.state}")
        second = await client.post(f"/oauth/mcp/start?state={flow.state}")

    assert registrations == ["cid1"], "the second open registers nothing new"
    ids = [parse_qs(urlparse(r.headers["location"]).query)["client_id"] for r in (first, second)]
    assert ids == [["cid1"], ["cid1"]], "both redirects carry the same client"


async def test_callback_with_an_unusable_token_body_answers_instead_of_crashing(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    flow, _ = await _seed_connection_flow(db_session)
    await db_session.commit()
    app = _app(
        db_session_factory,
        transport=_notion([], token_body={"token_type": "bearer"}),
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.post(f"/oauth/mcp/start?state={flow.state}")
        r = await client.get(f"/oauth/mcp/callback?code=code123&state={flow.state}")

    assert r.status_code == 502 and "did not complete" in r.text, r.text
    assert not await _grants(db_session_factory, flow), "nothing is stored without an access token"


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
    flow, _ = await _seed_connection_flow(db_session)
    await db_session.commit()
    transport = _notion(
        [],
        token_body={"access_token": "at", "refresh_token": "rt", "scope": "read"},
        metadata={
            "scopes_supported": ["read", "offline_access"],
            "token_endpoint_auth_methods_supported": ["none", "client_secret_post"],
        },
        resource_scopes=["read", "offline_access"],
    )
    app = _app(db_session_factory, transport=transport, clients=clients)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.post(f"/oauth/mcp/start?state={flow.state}")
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
    flow, _ = await _seed_connection_flow(db_session)
    await db_session.commit()
    transport = _notion(
        [],
        token_status=401,
        token_body={"error": "invalid_client", "error_description": "bad secret"},
    )
    app = _app(db_session_factory, transport=transport, clients=[_CONFIGURED_CLIENT])

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.post(f"/oauth/mcp/start?state={flow.state}")
        r = await client.get(f"/oauth/mcp/callback?code=code123&state={flow.state}")

    assert r.status_code == 502 and "not set up correctly" in r.text, r.text
    assert "Ask the operator" in r.text, "retrying cannot fix a wrong secret"
    assert not await _grants(db_session_factory, flow), "a refused client stores nothing"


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
    flow, _ = await _seed_connection_flow(db_session)
    await db_session.commit()
    app = _app(db_session_factory, transport=_notion([]), clients=clients)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.post(f"/oauth/mcp/start?state={flow.state}")
        r = await client.get(f"/oauth/mcp/callback?error=invalid_request&state={flow.state}")

    assert page in r.text, f"expected the {page!r} page; got {r.text}"
    assert not await _grants(db_session_factory, flow), (
        "nothing is stored when the authorization server refuses"
    )


async def test_start_names_the_configuration_when_a_configured_client_does_not_fit(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    flow, _ = await _seed_connection_flow(db_session)
    await db_session.commit()
    transport = _notion([], metadata={"token_endpoint": "https://elsewhere.example.com/token"})
    app = _app(db_session_factory, transport=transport, clients=[_CONFIGURED_CLIENT])

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        r = await client.post(f"/oauth/mcp/start?state={flow.state}")

    assert r.status_code == 502 and "not set up correctly" in r.text, (
        "a token endpoint off the configured host is the operator's to fix, not a server "
        f"that cannot do sign-in; got {r.text}"
    )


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
    token_forms: list[dict[str, list[str]]] = []
    app = _app(db_session_factory, transport=_notion(token_forms))

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.post(f"/oauth/mcp/start?state={flow.state}")
        done = await client.get(f"/oauth/mcp/callback?code=code123&state={flow.state}")

        replay = await client.get(f"/oauth/mcp/callback?code=code123&state={flow.state}")

    assert replay.status_code == 400, "a replayed callback finds the flow already spent"
    assert [form["code"] for form in token_forms] == [["code123"]], "the code is exchanged once"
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
        transport=_notion([]),
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.post(f"/oauth/mcp/start?state={flow.state}")
        done = await client.get(f"/oauth/mcp/callback?code=code123&state={flow.state}")

    assert "Nothing was signed in" in done.text, done.text
    assert not await _grants(db_session_factory, flow), "no grant is stored"


@pytest.mark.parametrize(
    ("answer", "token_body", "outcome"),
    [
        ("code=code123", None, "applied"),
        ("error=access_denied", None, "declined"),
        ("code=code123", {"token_type": "bearer"}, "write_failed"),
    ],
    ids=["signed-in", "declined", "unusable-answer"],
)
async def test_the_card_that_connects_a_server_goes_on_after_the_sign_in(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    answer: str,
    token_body: dict[str, str] | None,
    outcome: str,
) -> None:
    """The agent may use it there, and the work starts, when they come back; neither when they
    decline or it fails, and the card is never left pending."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    anthropic = _fake_ma(tenant.id)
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
    app = _app(
        db_session_factory,
        transport=_notion([], token_body=token_body),
        connections=deps,
        anthropic=anthropic,
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.post(f"/oauth/mcp/start?state={state}")
        page = await client.get(f"/oauth/mcp/callback?{answer}&state={state}")

    async with db_session_factory() as session:
        yes = ConsentKey(tenant.id, account.id, agent.id, "discord", "dm:1")
        allowed = await connection_consents.held(session, yes, now=datetime.now(UTC))
        works = [work for _, _, work in await ready_turns(session)]
        after = await requests_store.peek_credential_request(session, token=row.token)
    assert after is not None and after.outcome == outcome
    if outcome == "applied":
        assert "Signed in to" in page.text and "go back to your chat" in page.text, page.text
        assert len(allowed) == 1 and works == ["file this bug"]
    else:
        assert (allowed, works) == ({}, [])
        said = "cancelled" if outcome == "declined" else "did not complete"
        assert said in page.text, page.text
