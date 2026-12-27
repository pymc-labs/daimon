"""The hub sign-in as the server mounts it: register, allow access, get tokens, call a tool."""

from __future__ import annotations

import base64
import hashlib
import re
from contextlib import asynccontextmanager
from functools import partial
from urllib.parse import parse_qs, urlsplit

import httpx
import httpx2
import jwt
import pytest
from daimon.adapters.mcp.hub import app as hub_app
from daimon.adapters.mcp.hub.storage import asyncpg_dsn, build_hub_kv_base, hub_kv_for
from daimon.adapters.mcp.tools import hub as hub_tools
from daimon.core.config import DatabaseSettings, HubSettings
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_tenant
from fastmcp.server.auth.oauth_proxy import upstream as oauth_upstream
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy import text
from starlette.applications import Starlette
from starlette.routing import Mount

from .test_app import _runtime, _settings
from .test_sign_in_addresses import ACCEPTED

ROOT = "https://login.example.test/base"
REDIRECT = "http://localhost:8123/callback"
OUTSIDE_REDIRECT = "https://outside.example.test/callback"
SIGNING = base64.urlsafe_b64encode(b"0" * 32)
FERNET = make_fernet()
PROOF = "client-proof-" * 5
CHALLENGE = base64.urlsafe_b64encode(hashlib.sha256(PROOF.encode()).digest()).decode().rstrip("=")


class PlatformHTTP:
    """Discord and Slack as the sign-in calls them, for one person."""

    def __init__(self):
        self.guilds = [{"id": "19", "name": "Workspace 19"}]
        self.slack_team: dict[str, str | None] = {"id": "T19", "name": "Workspace 19"}
        self.refresh_lifetime = {"refresh_expires_in": 86400}
        self.user_status = 200  # how Discord answers who a token belongs to

    async def dispatch(self, request):
        status, body = self.reply(request.url.path)
        return httpx.Response(status, json=body)

    async def dispatch2(self, request):
        """The same answers for the sign-in's own token client, which speaks httpx2."""
        status, body = self.reply(request.url.path)
        return httpx2.Response(status, json=body)

    def reply(self, path):
        if path.endswith("/users/@me") and self.user_status != 200:
            return self.user_status, {"message": "no"}
        return 200, self.answer(path)

    def answer(self, path):
        if path == "/api/oauth2/token":
            body = {
                "access_token": "user-one",
                "refresh_token": "refresh-one",
                "expires_in": 3600,
                **self.refresh_lifetime,
                "scope": "identify guilds",
                "token_type": "Bearer",
            }
        elif path == "/api/oauth.v2.access":
            body = {
                "ok": True,
                "team": self.slack_team,
                "authed_user": {"id": "U71", "access_token": "user-one", "scope": "channels:read"},
            }
        elif path == "/api/auth.test":
            body = {"ok": True, "user_id": "U71", "team_id": "T19"}
        elif path.endswith("/users/@me"):
            body = {"id": "71", "username": "user-1"}
        elif path.endswith("/users/@me/guilds"):
            body = self.guilds
        elif path == "/api/oauth2/@me":
            body = {
                "application": {"id": "application-1"},
                "user": {"id": "71"},
                "scopes": ["identify", "guilds"],
            }
        else:
            pytest.fail(f"unexpected upstream endpoint {path}")
        return body


@pytest.fixture
async def hub(committing_sessionmaker, db_engine, db_session, db_schema, monkeypatch):
    upstream = PlatformHTTP()
    transport = httpx.MockTransport(upstream.dispatch)
    token_transport = httpx2.MockTransport(upstream.dispatch2)
    original = oauth_upstream.AsyncOAuth2Client.__init__

    def inject_transport(self, *args, **kwargs):
        original(self, *args, **kwargs)
        self._client = httpx2.AsyncClient(transport=token_transport, timeout=kwargs.get("timeout"))

    monkeypatch.setattr(oauth_upstream.AsyncOAuth2Client, "__init__", inject_transport)
    url = db_engine.url.render_as_string(hide_password=False)
    settings = _settings(
        HubSettings(
            discord_client_id="application-1",
            discord_client_secret=SecretStr("application-secret"),
            slack_client_id="application-1",
            slack_client_secret=SecretStr("application-secret"),
            public_url=HttpUrl(ROOT),
            jwt_signing_key=SecretStr(SIGNING.decode()),
        )
    ).model_copy(
        update={
            "database": DatabaseSettings(
                url=PostgresDsn(f"{url}?options=-csearch_path%3D{db_schema}")
            )
        }
    )

    # The test enters this itself: the app's lifespan must close in the task that opened it.
    @asynccontextmanager
    async def serve():
        app = Starlette()
        mounted = hub_app.mount_hub_apps(
            app,
            settings=settings,
            runtime=_runtime(committing_sessionmaker, settings),
            sessionmaker=committing_sessionmaker,
            billing_config=None,
            fernet=FERNET,
        )
        assert mounted == ["slack", "discord"]
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app, root_path="/base"),
                base_url="https://login.example.test",
            ) as client,
        ):
            yield client

    async with httpx.AsyncClient(transport=transport) as http:
        build = partial(hub_app._platform_provider, http_client=http)

        def provider(**kwargs):
            built = build(**kwargs)
            if kwargs["platform"] == "discord":
                # FastMCP checks a Discord token on an httpx2 client of its own.
                built._token_validator._http_client = httpx2.AsyncClient(transport=token_transport)
            return built

        monkeypatch.setattr(hub_app, "_platform_provider", provider)
        yield serve, upstream


@pytest.fixture
def register_earlier(hub, committing_sessionmaker, db_engine, db_schema):
    """Store a client that registered while the list still held its address."""

    async def stored(platform, redirect):
        dsn = asyncpg_dsn(db_engine.url.render_as_string(hide_password=False))
        store, base = build_hub_kv_base(
            database_url=f"{dsn}?options=-csearch_path%3D{db_schema}", fernet=FERNET
        )
        settings = _settings(
            HubSettings(
                discord_client_id="application-1",
                discord_client_secret=SecretStr("application-secret"),
                slack_client_id="application-1",
                slack_client_secret=SecretStr("application-secret"),
                public_url=HttpUrl(ROOT),
                jwt_signing_key=SecretStr(SIGNING.decode()),
                allowed_client_redirect_uris=[redirect],
            )
        )
        async with store:
            provider = hub_app._platform_provider(
                settings=settings,
                sessionmaker=committing_sessionmaker,
                storage=hub_kv_for(base, platform=platform),
                signing_key=SIGNING,
                app_root_url=ROOT,
                platform=platform,
            )
            earlier = Starlette(
                routes=[Mount(f"/{platform}", routes=provider.get_routes(mcp_path="/mcp"))]
            )
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=earlier, root_path="/base"),
                base_url="https://login.example.test",
            ) as client:
                registered = await register(client, platform, [redirect])
                assert registered.status_code == 201, registered.text
                return registered.json()["client_id"]

    return stored


async def register(client, platform, redirects):
    return await client.post(
        f"/base/{platform}/register",
        json={
            "redirect_uris": redirects,
            "token_endpoint_auth_method": "none",
            "grant_types": ["authorization_code", "refresh_token"],
        },
    )


async def authorize(client, platform, client_id, redirect, *, resource=None):
    form = {
        "client_id": client_id,
        "response_type": "code",
        "code_challenge": CHALLENGE,
        "code_challenge_method": "S256",
    }
    if redirect is not None:
        form["redirect_uri"] = redirect
    if resource is not None:
        form["resource"] = resource
    return await client.get(f"/base/{platform}/authorize", params=form)


async def authorization_code(client, platform, *, redirect=REDIRECT, sent=True, resource=None):
    registered = await register(client, platform, [redirect])
    assert registered.status_code == 201, registered.text
    client_id = registered.json()["client_id"]
    start = await authorize(
        client, platform, client_id, redirect if sent else None, resource=resource
    )
    consent = await client.get(start.headers["location"])
    csrf = re.search(r'name="csrf_token" value="([^"]+)"', consent.text)
    assert csrf is not None, "the consent page must provide its form token"
    txn = parse_qs(urlsplit(start.headers["location"]).query)["txn_id"][0]
    approved = await client.post(
        f"/base/{platform}/consent",
        data={"txn_id": txn, "csrf_token": csrf[1], "action": "approve"},
    )
    query = parse_qs(urlsplit(approved.headers["location"]).query)
    callback = await client.get(
        query["redirect_uri"][0], params={"state": query["state"][0], "code": "upstream-code"}
    )
    assert callback.status_code == 302, callback.text
    assert callback.headers["location"].startswith(redirect + "?")
    code = parse_qs(urlsplit(callback.headers["location"]).query)["code"][0]
    return client_id, code


async def sign_in(client, platform, *, redirect=REDIRECT, sent=True, resource=None):
    """The client's id and its first tokens."""
    client_id, code = await authorization_code(
        client, platform, redirect=redirect, sent=sent, resource=resource
    )
    granted = await client.post(
        f"/base/{platform}/token",
        data={
            "client_id": client_id,
            "grant_type": "authorization_code",
            "code": code,
            "redirect_uri": redirect,
            "code_verifier": PROOF,
            **({"resource": resource} if resource is not None else {}),
        },
    )
    assert granted.status_code == 200, granted.text
    return client_id, granted.json()


async def refresh(client, platform, client_id, token, *, resource=None):
    renewed = await client.post(
        f"/base/{platform}/token",
        data={
            "client_id": client_id,
            "grant_type": "refresh_token",
            "refresh_token": token,
            **({"resource": resource} if resource is not None else {}),
        },
    )
    assert renewed.status_code == 200, renewed.text
    return renewed.json()


async def list_daimons(client, platform, token):
    return await client.post(
        f"/base/{platform}/mcp",
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "list_daimons", "arguments": {}},
        },
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/json, text/event-stream",
        },
    )


@pytest.fixture
def asked(monkeypatch):
    """The workspaces each ``list_daimons`` call looked in."""
    calls = []

    async def list_agents(_client, *, tenant_ids, records):
        calls.append(set(tenant_ids))
        return {tenant_id: [] for tenant_id in tenant_ids}

    monkeypatch.setattr(hub_tools, "list_agents_by_tenants", list_agents)
    return calls


@pytest.mark.parametrize(("platform", "workspace"), [("discord", "19"), ("slack", "T19")])
async def test_a_sign_in_reaches_the_persons_workspace(
    hub, asked, committing_sessionmaker, platform, workspace
):
    serve, _ = hub
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform=platform, workspace_id=workspace)
    async with serve() as client:
        _, tokens = await sign_in(client, platform)
        response = await list_daimons(client, platform, tokens["access_token"])
    assert response.status_code == 200, response.text
    assert asked == [{tenant.id}]


async def test_hub_token_endpoint_keeps_cors_and_requires_the_code_verifier(hub):
    serve, _ = hub
    url = "/base/discord/token"
    origin = {"Origin": "https://client.example.test"}
    async with serve() as client:
        preflight = await client.options(
            url,
            headers={
                **origin,
                "Access-Control-Request-Method": "POST",
                "Access-Control-Request-Headers": "MCP-Protocol-Version",
            },
        )
        assert preflight.status_code == 200
        assert preflight.headers["access-control-allow-origin"] == "*"
        malformed = await client.post(url, json={}, headers=origin)
        assert malformed.status_code == 401
        assert malformed.json()["error"] == "invalid_client"
        client_id, code = await authorization_code(client, "discord")
        denied = await client.post(
            url,
            data={
                "client_id": client_id,
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": REDIRECT,
                "code_verifier": "wrong",
            },
            headers=origin,
        )
        assert denied.status_code == 401
        assert denied.json() == {
            "error": "invalid_grant",
            "error_description": "incorrect code_verifier",
        }
        assert denied.headers["cache-control"] == "no-store"
        assert denied.headers["pragma"] == "no-cache"
        assert denied.headers["access-control-allow-origin"] == "*"


@pytest.mark.parametrize(
    ("platform", "workspace", "user", "fallback"),
    [("discord", "19", "71", "Server"), ("slack", "T19", "U71", "T19")],
)
async def test_hub_resource_variants_keep_the_canonical_audience(
    hub, committing_sessionmaker, platform, workspace, user, fallback
):
    serve, upstream = hub
    upstream.guilds = [{"id": "19", "name": None}]
    upstream.slack_team["name"] = None
    audience = f"{ROOT}/{platform}/mcp"
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform=platform, workspace_id=workspace)
    async with serve() as client:
        for resource in (
            None,
            audience,
            audience + "?kb_name=X",
            audience + "/",
            audience + "#app",
        ):
            client_id, tokens = await sign_in(client, platform, resource=resource)
            claims = jwt.decode(tokens["access_token"], options={"verify_signature": False})
            assert claims["aud"] == audience
            identity = claims["upstream_claims"]
            assert identity["platform"] == platform
            assert identity["platform_user_id"] == user
            assert len(identity["tenants"]) == 1
            reached = identity["tenants"][0]
            assert reached["tenant_id"] == str(tenant.id)
            assert reached["workspace_id"] == workspace
            assert reached["workspace_name"] == fallback
            if platform == "discord":
                renewed = await refresh(
                    client, platform, client_id, tokens["refresh_token"], resource=resource
                )
                claims = jwt.decode(renewed["access_token"], options={"verify_signature": False})
                assert claims["aud"] == audience


@pytest.mark.parametrize("grant", ["authorization_code", "refresh_token"])
async def test_a_token_discord_refuses_ends_the_sign_in_with_401(hub, grant):
    serve, upstream = hub
    async with serve() as client:
        if grant == "refresh_token":
            client_id, first = await sign_in(client, "discord")
            proof = {"refresh_token": first["refresh_token"]}
        else:
            client_id, code = await authorization_code(client, "discord")
            proof = {"code": code, "redirect_uri": REDIRECT, "code_verifier": PROOF}
        upstream.user_status = 401
        form = {"client_id": client_id, "grant_type": grant, **proof}
        refused = await client.post("/base/discord/token", data=form)
    assert refused.status_code == 401, refused.text
    assert refused.json()["error"] == "invalid_grant"


@pytest.mark.parametrize("status", [429, 503])
async def test_a_discord_outage_does_not_end_the_sign_in(hub, status):
    serve, upstream = hub
    async with serve() as client:
        client_id, first = await sign_in(client, "discord")
        form = {
            "client_id": client_id,
            "grant_type": "refresh_token",
            "refresh_token": first["refresh_token"],
        }
        upstream.user_status = status
        # Raised, so a server answers 500 and the client keeps its sign-in.
        with pytest.raises(httpx.HTTPStatusError, match=str(status)):
            await client.post("/base/discord/token", data=form)


async def test_refresh_lasts_thirty_days_when_discord_names_no_lifetime(hub, db_session):
    serve, upstream = hub
    upstream.refresh_lifetime = {}
    async with serve() as client:
        client_id, first = await sign_in(client, "discord")
        renewed = await refresh(client, "discord", client_id, first["refresh_token"])
    for tokens in (first, renewed):
        claims = jwt.decode(tokens["refresh_token"], options={"verify_signature": False})
        assert claims["exp"] - claims["iat"] == pytest.approx(30 * 24 * 60 * 60, abs=5)
    rows = (
        await db_session.execute(text("SELECT collection, value::text FROM hub_oauth_kv"))
    ).all()
    assert {
        "discord__mcp-oauth-proxy-clients",
        "discord__mcp-upstream-tokens",
        "discord__mcp-jti-mappings",
        "discord__mcp-refresh-tokens",
    } <= {collection for collection, _ in rows}
    assert all("user-one" not in value and "refresh-one" not in value for _, value in rows)


async def test_a_person_in_a_hundred_workspaces_reaches_them_all(
    hub, asked, committing_sessionmaker
):
    serve, upstream = hub
    guilds = [str(1_200_000_000_000_000_000 + n) for n in range(100)]
    upstream.guilds = [{"id": guild, "name": f"Workspace {guild}"} for guild in guilds]
    async with committing_sessionmaker.begin() as session:
        tenants = {
            (await make_tenant(session, platform="discord", workspace_id=guild)).id
            for guild in guilds
        }
    async with serve() as client:
        client_id, first = await sign_in(client, "discord")
        renewed = await refresh(client, "discord", client_id, first["refresh_token"])
        for tokens in (first, renewed):
            response = await list_daimons(client, "discord", tokens["access_token"])
            assert response.status_code == 200, response.text
            assert len(tokens["access_token"]) < 1_000
            assert '"isError":true' not in response.text, response.text
        assert asked == [tenants, tenants]

        async with committing_sessionmaker.begin() as session:
            await session.execute(
                text("DELETE FROM hub_oauth_kv WHERE collection = 'discord__daimon-hub-claims'")
            )
        gone = await list_daimons(client, "discord", renewed["access_token"])
        assert gone.status_code == 401, "the client must be told to sign in or refresh"


@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_registration_refuses_return_addresses_outside_the_allowed_list(hub, platform):
    serve, _ = hub
    async with serve() as client:
        for addresses in ([OUTSIDE_REDIRECT], [REDIRECT, OUTSIDE_REDIRECT]):
            response = await register(client, platform, addresses)
            assert response.status_code == 400, response.text
            assert response.json()["error"] == "invalid_redirect_uri"


@pytest.mark.parametrize("platform", ["discord", "slack"])
@pytest.mark.parametrize("sent", [None, OUTSIDE_REDIRECT], ids=["omitted", "sent"])
async def test_sign_in_refuses_return_addresses_outside_the_allowed_list(
    hub, register_earlier, platform, sent
):
    serve, _ = hub
    client_id = await register_earlier(platform, OUTSIDE_REDIRECT)
    async with serve() as client:
        response = await authorize(client, platform, client_id, sent)
    assert response.status_code == 400, response.headers.get("location")
    assert "location" not in response.headers
    assert "does not match allowed patterns" in response.text


@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_sign_in_returns_to_each_address_on_the_default_list(hub, platform):
    serve, _ = hub
    async with serve() as client:
        for address in ACCEPTED:
            await sign_in(client, platform, redirect=address)


@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_sign_in_returns_to_the_registered_address_when_none_is_sent(hub, platform):
    serve, _ = hub
    async with serve() as client:
        await sign_in(client, platform, sent=False)


@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_the_consent_page_keeps_its_state_per_platform_and_per_page(hub, platform):
    serve, _ = hub
    async with serve() as client:
        registered = await register(client, platform, [REDIRECT])
        client_id = registered.json()["client_id"]
        names = []
        for _ in range(2):
            start = await authorize(client, platform, client_id, REDIRECT)
            page = await client.get(start.headers["location"])
            (cookie,) = page.headers.get_list("set-cookie")
            names.append(cookie.split("=", 1)[0])
        other = "slack" if platform == "discord" else "discord"
    prefix = f"__Host-{platform.upper()}_MCP_CONSENT_STATE_"
    assert all(name.startswith(prefix) for name in names), "each cookie names its platform"
    assert not any(other.upper() in name for name in names), "and only its own"
    assert len(set(names)) == 2, "each page gets its own cookie, so two open pages do not collide"


@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_approving_without_the_pages_own_cookie_signs_nobody_in(hub, platform):
    serve, _ = hub
    async with serve() as client:
        registered = await register(client, platform, [REDIRECT])
        start = await authorize(client, platform, registered.json()["client_id"], REDIRECT)
        page = await client.get(start.headers["location"])
        csrf = re.search(r'name="csrf_token" value="([^"]+)"', page.text)
        txn = parse_qs(urlsplit(start.headers["location"]).query)["txn_id"][0]
        client.cookies.clear()
        approved = await client.post(
            f"/base/{platform}/consent",
            data={"txn_id": txn, "csrf_token": csrf[1], "action": "approve"},
        )
    assert approved.status_code in (400, 403), "the approval is refused"
    assert "location" not in approved.headers, "and the browser is sent nowhere"


@pytest.mark.parametrize("platform", ["discord", "slack"])
@pytest.mark.parametrize("how", ["header", "body"])
async def test_a_hub_turns_the_stateless_revision_back_to_initialize(hub, platform, how):
    serve, _ = hub
    call = {"jsonrpc": "2.0", "id": 5, "method": "tools/list", "params": {}}
    headers = {"Accept": "application/json, text/event-stream"}
    if how == "header":
        headers["MCP-Protocol-Version"] = "2026-07-28"
    else:
        call["params"] = {
            "_meta": {
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientCapabilities": {},
            }
        }
    async with serve() as client:
        response = await client.post(f"/base/{platform}/mcp", json=call, headers=headers)
    assert response.status_code == 400, response.text
    error = response.json()["error"]
    assert error["code"] == -32022 and "2025-11-25" in error["data"]["supported"], error
    assert response.json()["id"] == 5
