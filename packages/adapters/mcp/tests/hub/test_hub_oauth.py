"""The hub sign-in as the server mounts it: register, allow access, get tokens, call a tool."""

from __future__ import annotations

import base64
import hashlib
import re
from contextlib import asynccontextmanager
from functools import partial
from urllib.parse import parse_qs, urlsplit

import httpx
import jwt
import pytest
from authlib.integrations.httpx_client import AsyncOAuth2Client
from daimon.adapters.mcp.hub import app as hub_app
from daimon.adapters.mcp.tools import hub as hub_tools
from daimon.core.config import DatabaseSettings, HubSettings
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_tenant
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy import text
from starlette.applications import Starlette

from .test_app import _runtime, _settings

ROOT = "https://login.example.test/base"
REDIRECT = "http://localhost:8123/callback"
PROOF = "client-proof-" * 5
CHALLENGE = base64.urlsafe_b64encode(hashlib.sha256(PROOF.encode()).digest()).decode().rstrip("=")


class PlatformHTTP:
    """Discord and Slack as the sign-in calls them, for one person."""

    def __init__(self):
        self.guilds = [{"id": "19", "name": "Workspace 19"}]
        self.slack_team: dict[str, str | None] = {"id": "T19", "name": "Workspace 19"}
        self.refresh_lifetime = {"refresh_expires_in": 86400}

    async def dispatch(self, request):
        path = request.url.path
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
        return httpx.Response(200, json=body)


@pytest.fixture
async def hub(committing_sessionmaker, db_engine, db_session, db_schema, monkeypatch):
    upstream = PlatformHTTP()
    transport = httpx.MockTransport(upstream.dispatch)
    original = AsyncOAuth2Client.__init__

    def inject_transport(self, *args, **kwargs):
        original(self, *args, **kwargs, transport=transport)

    monkeypatch.setattr(AsyncOAuth2Client, "__init__", inject_transport)
    url = db_engine.url.render_as_string(hide_password=False)
    settings = _settings(
        HubSettings(
            discord_client_id="application-1",
            discord_client_secret=SecretStr("application-secret"),
            slack_client_id="application-1",
            slack_client_secret=SecretStr("application-secret"),
            public_url=HttpUrl(ROOT),
            jwt_signing_key=SecretStr(base64.urlsafe_b64encode(b"0" * 32).decode()),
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
            fernet=make_fernet(),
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
        monkeypatch.setattr(
            hub_app, "_platform_provider", partial(hub_app._platform_provider, http_client=http)
        )
        yield serve, upstream


async def authorization_code(client, platform, *, resource=None):
    registered = await client.post(
        f"/base/{platform}/register",
        json={
            "redirect_uris": [REDIRECT],
            "token_endpoint_auth_method": "none",
            "grant_types": ["authorization_code", "refresh_token"],
        },
    )
    assert registered.status_code == 201, registered.text
    client_id = registered.json()["client_id"]
    start = await client.get(
        f"/base/{platform}/authorize",
        params={
            "client_id": client_id,
            "response_type": "code",
            "redirect_uri": REDIRECT,
            "code_challenge": CHALLENGE,
            "code_challenge_method": "S256",
            **({"resource": resource} if resource is not None else {}),
        },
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
    assert callback.headers["location"].startswith(REDIRECT + "?")
    code = parse_qs(urlsplit(callback.headers["location"]).query)["code"][0]
    return client_id, code


async def sign_in(client, platform, *, resource=None):
    """The client's id and its first tokens."""
    client_id, code = await authorization_code(client, platform, resource=resource)
    granted = await client.post(
        f"/base/{platform}/token",
        data={
            "client_id": client_id,
            "grant_type": "authorization_code",
            "code": code,
            "redirect_uri": REDIRECT,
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
