"""Full OAuth requests use the same address for authorization, grants and bearer checks."""

from __future__ import annotations

import base64
import hashlib
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from urllib.parse import parse_qs, urlencode, urlsplit

import httpx
import pytest
from authlib.integrations.httpx_client import AsyncOAuth2Client
from daimon.adapters.mcp.hub.discord_provider import DaimonDiscordProvider
from daimon.adapters.mcp.hub.slack_provider import SlackHubProvider
from daimon.adapters.mcp.hub.storage import asyncpg_dsn, build_hub_kv_base, hub_kv_for
from daimon.core.config import HubSettings
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from pydantic import HttpUrl, SecretStr
from starlette.applications import Starlette
from starlette.responses import Response
from starlette.routing import Mount

from .test_app import _settings
from .test_personal import ACCOUNT, CLAIMS, D19, D20, DA, DO, ROOT, S19, S20, SO, TENANT

REDIRECT = "http://localhost:8123/callback"
PROOF = "client-proof-" * 5
CHALLENGE = base64.urlsafe_b64encode(hashlib.sha256(PROOF.encode()).digest()).decode().rstrip("=")
SIGNING = base64.urlsafe_b64encode(b"0" * 32)
INVALID_TARGET = {
    "error": "invalid_target",
    "error_description": "Resource does not match this server",
}
INVALID_GRANT = {"error": "invalid_grant", "error_description": "Sign in to Daimon again."}
INVALID_CODE = {"error": "invalid_grant", "error_description": "authorization code does not exist"}
INVALID_REFRESH = {"error": "invalid_grant", "error_description": "refresh token does not exist"}
INVALID_VERIFIER = {"error": "invalid_grant", "error_description": "incorrect code_verifier"}
ACCESS_UNAVAILABLE = "Daimon can’t check your access right now. Try again later."
IDENTITY_FAILURES = {
    "connection-refused": (httpx.ConnectError, 503),
    "timeout": (httpx.ReadTimeout, 503),
    "302": ((302, b""), 503),
    "400": ((400, b"{}"), 503),
    "401": ((401, b""), 503),
    "403": ((403, b"{}"), 503),
    "404": ((404, b"{}"), 503),
    "408": ((408, b""), 503),
    "422": ((422, b"{}"), 503),
    "429": ((429, b'{"retry_after":1}'), 503),
    "500": ((500, b"{}"), 503),
    "502": ((502, b""), 503),
    "503": ((503, b'{"ok":false,"error":"invalid_auth"}'), 503),
    "504": ((504, b""), 503),
    "599": ((599, b""), 503),
    "204": ((204, b""), 503),
    "206": ((206, b"[]"), 503),
    "bad-json": ((200, b"invalid JSON"), 503),
    "null": ((200, b"null"), 503),
}
DISCORD_IDENTITY_FAILURES = {
    f"{point}-{label}": (point, reply, status)
    for point in ("user", "guild", "later")
    for label, (reply, status) in IDENTITY_FAILURES.items()
}
for point in ("user", "guild", "later"):
    for label, data in {
        "missing": b"{}" if point == "user" else b"[{}]",
        "number": {
            "user": b'{"id":71}',
            "guild": b'[{"id":19}]',
            "later": b'[{"id":1200}]',
        }[point],
        "wrong-container": b"[]" if point == "user" else b"{}",
        "blank": b'{"id":" "}' if point == "user" else b'[{"id":" "}]',
        "boolean": b'{"id":true}' if point == "user" else b'[{"id":true}]',
        "null-id": b'{"id":null}' if point == "user" else b'[{"id":null}]',
    }.items():
        DISCORD_IDENTITY_FAILURES[f"{point}-{label}"] = (point, (200, data), 503)
DISCORD_IDENTITY_FAILURES.update(
    {
        "duplicate-guild": ("guild", (200, b'[{"id":"19"},{"id":"19"}]'), 503),
        "guild-empty": ("guild", (200, b"[]"), 400),
        "guild-bad-row": ("guild", (200, b'[{"id":"19"},null]'), 503),
        "later-overlap": ("later", (200, b'[{"id":"1199"}]'), 503),
        "guild-oversized": (
            "guild",
            (200, b"[" + b",".join(b'{"id":"%d"}' % i for i in range(1, 202)) + b"]"),
            503,
        ),
    }
)
UNAVAILABLE = object()
DISCORD_ERRORS = {
    "scope": (b'{"code":50026,"message":"Missing required OAuth2 scope"}', 400),
    "oauth": (b'{"code":50025,"message":"Invalid OAuth2 access token provided"}', 400),
    "auth": (b'{"code":50014,"message":"Invalid authentication token provided"}', 400),
    "valid-token": (b'{"code":40001,"message":"Provide a valid token"}', 400),
    "verify": (b'{"code":40002,"message":"Verify your account"}', 503),
    "access": (b'{"code":50001,"message":"Missing access"}', 503),
    "permission": (b'{"code":50013,"message":"Missing permissions"}', 503),
    "text": (b'{"code":"50026","message":"Scope"}', 503),
    "float": (b'{"code":50026.0,"message":"Scope"}', 503),
    "no-message": (b'{"code":50026}', 503),
    "empty-message": (b'{"code":50026,"message":" "}', 503),
    "array": (b'[{"code":50026,"message":"Scope"}]', 503),
    "html": (b"<html>Forbidden</html>", 503),
    "malformed": (b'{"code":', 503),
}
for point in ("user", "guild", "later"):
    for http_status in (401, 403):
        for label, (data, expected) in DISCORD_ERRORS.items():
            DISCORD_IDENTITY_FAILURES[f"{point}-{http_status}-{label}"] = (
                point,
                (http_status, data),
                expected,
            )
        for label, data in (
            ("general", b'{"message": "401: Unauthorized", "code": 0}'),
            ("unknown", b'{"code":999999,"message":"Missing required OAuth2 scope"}'),
        ):
            DISCORD_IDENTITY_FAILURES[f"{point}-{http_status}-{label}"] = (
                point,
                (http_status, data),
                400 if http_status == 401 else 503,
            )
    for http_status in (200, 400, 404, 429, 503):
        DISCORD_IDENTITY_FAILURES[f"{point}-{http_status}-scope"] = (
            point,
            (http_status, DISCORD_ERRORS["scope"][0]),
            503,
        )
SLACK_REFUSED = (
    "account_inactive",
    "invalid_auth",
    "missing_scope",
    "no_permission",
    "not_allowed_token_type",
    "team_access_not_granted",
    "token_expired",
    "token_revoked",
)
SLACK_UNAVAILABLE = (
    "access_denied",
    "accesslimited",
    "deprecated_endpoint",
    "ekm_access_denied",
    "enterprise_is_restricted",
    "fatal_error",
    "internal_error",
    "invalid_arg_name",
    "invalid_arguments",
    "invalid_array_arg",
    "invalid_charset",
    "invalid_form_data",
    "invalid_post_type",
    "method_deprecated",
    "missing_argument",
    "missing_post_type",
    "not_authed",
    "org_login_required",
    "ratelimited",
    "request_timeout",
    "service_unavailable",
    "team_added_to_org",
    "two_factor_setup_required",
    "future_error",
)
SLACK_FAILURES = {
    **IDENTITY_FAILURES,
    **{
        code: ((200, b'{"ok":false,"error":"' + code.encode() + b'"}'), expected)
        for codes, expected in ((SLACK_REFUSED, 400), (SLACK_UNAVAILABLE, 503))
        for code in codes
    },
    **{
        f"{status}-{label}": ((status, body), expected)
        for status in (401, 403)
        for label, body, expected in (
            ("scope", b'{"ok":false,"error":"missing_scope"}', 400),
            ("absent", b'{"ok":false,"error":"not_authed"}', 503),
            ("unknown", b'{"ok":false,"error":"future_error"}', 503),
            ("success", b'{"ok":true,"user_id":"U71","team_id":"T19"}', 503),
        )
    },
    "429-scope": ((429, b'{"ok":false,"error":"missing_scope"}'), 503),
}
# The platform response fields come from the OAuth and identity references (2026-12-19).
SLACK_GRANT = {
    "ok": True,
    "team": {"id": "T19", "name": "Workspace 19"},
    "authed_user": {"id": "U71", "access_token": "user-one", "scope": "channels:read"},
}
OMITTED = object()
WORKSPACE_NAMES = [
    ("omitted", OMITTED, "19", "T19"),
    ("null", None, "19", "T19"),
    ("false", False, "19", "T19"),
    ("number", 42, "19", "T19"),
    ("list", [], "19", "T19"),
    ("object", {}, "19", "T19"),
    ("empty", "", "19", "T19"),
    ("spaces", "   ", "19", "T19"),
    ("c0", "A\nB", "19", "T19"),
    ("del", "A\u007fB", "19", "T19"),
    ("c1", "A\u0085B", "19", "T19"),
    ("literal-none", "None", "None", "None"),
    ("preserve-spaces", "  Acme  ", "  Acme  ", "  Acme  "),
    ("renamed", "Renamed", "Renamed", "Renamed"),
]


class PlatformHTTP:
    def __init__(self):
        self.slack_grant = SLACK_GRANT
        self.slack_proof = {"ok": True, "user_id": "U71", "team_id": "T19", "team": "Workspace 19"}
        self.discord_user = "71"
        self.guilds = [
            {"id": "19", "name": "Workspace 19"},
            {"id": "20", "name": "Workspace 20"},
            {"id": "99", "name": "Workspace 99"},
        ]
        self.guilds_after_1199 = None
        self.discord_verified = True
        self.refresh_calls = 0
        self.requests = []
        self.before_refresh = None

    async def dispatch(self, request):
        path = request.url.path
        self.requests.append((path, request.headers.get("authorization")))
        if path == "/api/oauth2/token":
            form = parse_qs(request.content.decode())
            if form["grant_type"] == ["refresh_token"]:
                assert form["refresh_token"] == ["refresh-one"]
                self.refresh_calls += 1
                if self.before_refresh:
                    await self.before_refresh()
                access, refresh = "user-two", "refresh-two"
            else:
                assert form["grant_type"] == ["authorization_code"]
                assert form["code"] == ["upstream-code"]
                access, refresh = "user-one", "refresh-one"
            return httpx.Response(
                200,
                json={
                    "access_token": access,
                    "refresh_token": refresh,
                    "expires_in": 3600,
                    "refresh_expires_in": 86400,
                    "scope": "identify guilds",
                    "token_type": "Bearer",
                },
            )
        if path == "/api/oauth.v2.access":
            assert parse_qs(request.content.decode())["code"] == ["upstream-code"]
            return httpx.Response(200, json=self.slack_grant)
        assert request.headers["authorization"] in {"Bearer user-one", "Bearer user-two"}
        if path.endswith("/users/@me"):
            return httpx.Response(200, json={"id": self.discord_user, "username": "user-1"})
        if path.endswith("/users/@me/guilds"):
            assert request.url.params["limit"] == "200"
            if "after" in request.url.params:
                assert request.url.params["after"] == "1199"
                assert self.guilds_after_1199 is not None
                return httpx.Response(200, json=self.guilds_after_1199)
            return httpx.Response(200, json=self.guilds)
        if path == "/api/oauth2/@me":
            return httpx.Response(
                200
                if self.discord_verified or request.headers["authorization"] == "Bearer user-two"
                else 401,
                json={
                    "application": {"id": "application-1"},
                    "user": {"id": self.discord_user},
                    "scopes": ["identify", "guilds"],
                },
            )
        if path == "/api/auth.test":
            return (
                self.slack_proof
                if isinstance(self.slack_proof, httpx.Response)
                else httpx.Response(200, json=self.slack_proof)
            )
        pytest.fail(f"unexpected upstream endpoint {path}")


def identity_reply(request, reply):
    if isinstance(reply, type):
        raise reply("identity request failed", request=request)
    status, content = reply
    headers = {"Location": "/unexpected-redirect"} if status == 302 else {}
    return httpx.Response(status, content=content, headers=headers)


async def credential_keys(sessions):
    from sqlalchemy import text

    async with sessions() as session:
        rows = await session.execute(text("SELECT collection, key FROM hub_oauth_kv"))
        return {
            (collection, key)
            for collection, key in rows
            if collection.endswith(("__mcp-jti-mappings", "__mcp-refresh-tokens"))
        }


async def assert_failed_proof(response, status, sessions, before):
    assert response.status_code == status
    if status == 503:
        assert response.text == ACCESS_UNAVAILABLE
        assert response.headers["content-type"].startswith("text/plain")
        assert "www-authenticate" not in response.headers
    else:
        assert status == 400
        assert response.json() == INVALID_GRANT
    assert "location" not in response.headers
    assert b"access_token" not in response.content
    assert b"refresh_token" not in response.content
    assert await credential_keys(sessions) <= before


def fail_discord_identity_request(upstream, case):
    point, reply, _ = DISCORD_IDENTITY_FAILURES[case]
    if point == "later":
        upstream.guilds = [{"id": "19"}, *({"id": str(i)} for i in range(1001, 1200))]
    upstream.identity_failure = point, reply


@pytest.fixture
async def platform_http(monkeypatch):
    platform = PlatformHTTP()
    platform.identity_failure = None
    platform.failure_hits = []

    async def dispatch(request):
        path = request.url.path
        if platform.identity_failure is not None:
            point, reply = platform.identity_failure
            if path.endswith("/users/@me"):
                here = "user"
            elif path.endswith("/users/@me/guilds"):
                assert request.url.params["limit"] == "200"
                here = "later" if "after" in request.url.params else "guild"
                if here == "later":
                    assert request.url.params["after"] == "1199"
            elif path == "/api/auth.test":
                here = "slack"
            else:
                return await platform.dispatch(request)
            if here == point:
                auth = request.headers["authorization"]
                platform.requests.append((path, auth))
                platform.failure_hits.append((point, auth))
                assert len(platform.failure_hits) == 1
                return identity_reply(request, reply)
        return await platform.dispatch(request)

    transport = httpx.MockTransport(dispatch)
    original = AsyncOAuth2Client.__init__

    def inject_transport(self, *args, **kwargs):
        original(self, *args, **kwargs, transport=transport)

    monkeypatch.setattr(AsyncOAuth2Client, "__init__", inject_transport)
    async with httpx.AsyncClient(transport=transport, follow_redirects=True) as http:
        yield platform, http


@pytest.fixture
async def oauth_storage(db_engine, db_session, db_schema):
    dsn = asyncpg_dsn(db_engine.url.render_as_string(hide_password=False))
    store, base = build_hub_kv_base(
        database_url=f"{dsn}?options=-csearch_path%3D{db_schema}", fernet=make_fernet()
    )
    async with store:
        yield base


def ordinary_provider(platform, sessions, storage, http, root=ROOT):
    cls = DaimonDiscordProvider if platform == "discord" else SlackHubProvider
    return cls(
        client_id="application-1",
        client_secret="application-secret",
        base_url=f"{root}/{platform}",
        session_factory=sessions,
        client_storage=hub_kv_for(storage, platform=platform),
        jwt_signing_key=SIGNING,
        allowed_client_redirect_uris=["http://localhost:*"],
        http_client=http,
    )


@asynccontextmanager
async def browser(app: Starlette) -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, root_path="/base"),
        base_url="https://login.example.test",
    ) as client:
        yield client


async def register(client, platform):
    response = await client.post(
        f"/base/{platform}/register",
        json={
            "redirect_uris": [REDIRECT],
            "token_endpoint_auth_method": "none",
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
        },
    )
    assert response.status_code == 201, response.text
    return response.json()["client_id"]


def authorization(client_id, resource=None):
    form = {
        "client_id": client_id,
        "redirect_uri": REDIRECT,
        "response_type": "code",
        "state": "client-state-19",
        "code_challenge": CHALLENGE,
        "code_challenge_method": "S256",
    }
    if resource is not None:
        form["resource"] = resource
    return form


async def start_consent(client, platform, client_id, resource, *, action="approve"):
    start = await client.get(
        f"/base/{platform}/authorize", params=authorization(client_id, resource)
    )
    assert start.status_code == 302, start.text
    consent = await client.get(start.headers["location"])
    if consent.status_code == 302:
        return parse_qs(urlsplit(consent.headers["location"]).query)
    assert consent.status_code == 200, consent.text
    assert f"__Host-MCP_CONSENT_STATE_{platform.upper()}" in set(client.cookies)
    csrf = re.search(r'name="csrf_token" value="([^"]+)"', consent.text)
    assert csrf is not None, "the consent page must provide its form token"
    txn = parse_qs(urlsplit(start.headers["location"]).query)["txn_id"][0]
    approved = await client.post(
        f"/base/{platform}/consent",
        data={
            "txn_id": txn,
            "csrf_token": csrf[1],
            "action": action,
        },
    )
    assert approved.status_code == 302, approved.text
    if action == "approve":
        assert f"__Host-MCP_CONSENT_BINDING_{platform.upper()}" in set(client.cookies)
    return parse_qs(urlsplit(approved.headers["location"]).query)


async def finish_callback(client, platform, query):
    assert query["redirect_uri"] == [f"{ROOT}/{platform}/auth/callback"]
    callback = await client.get(
        query["redirect_uri"][0],
        params={
            "state": query["state"][0],
            "code": "upstream-code",
        },
    )
    assert callback.status_code == 302, callback.text
    assert callback.headers["location"].startswith(REDIRECT + "?")
    redirect = parse_qs(urlsplit(callback.headers["location"]).query)
    assert redirect["state"] == ["client-state-19"]
    return redirect["code"][0]


async def issue_code(client, platform, client_id, resource=None):
    consent = await start_consent(client, platform, client_id, resource)
    if platform == "discord":
        assert consent["scope"] == ["identify guilds"]
    else:
        from daimon.core.slack_oauth import SLACK_USER_SCOPES

        assert consent["user_scope"] == [",".join(SLACK_USER_SCOPES)]
        assert "scope" not in consent
    if resource in {D19, DA, D20, S19, S20}:
        assert "resource" not in consent
    return await finish_callback(client, platform, consent)


async def grant(
    client, platform, client_id, *, code=None, refresh=None, resources=(), query=(), proof=PROOF
):
    form = [("client_id", client_id)]
    if code is not None:
        form.extend(
            [
                ("grant_type", "authorization_code"),
                ("code", code),
                ("redirect_uri", REDIRECT),
                ("code_verifier", proof),
            ]
        )
    else:
        form.extend([("grant_type", "refresh_token"), ("refresh_token", refresh)])
    form.extend(("resource", resource) for resource in resources)
    return await client.post(
        f"/base/{platform}/token",
        params=query,
        content=urlencode(form),
        headers={"content-type": "application/x-www-form-urlencoded"},
    )


@pytest.fixture
async def personal_app(committing_sessionmaker, oauth_storage, platform_http):
    from daimon.adapters.mcp.hub.app import build_personal_oauth
    from daimon.adapters.mcp.hub.personal import personal_resource

    upstream, http = platform_http
    settings = _settings(
        HubSettings(
            discord_client_id="application-1",
            discord_client_secret=SecretStr("application-secret"),
            slack_client_id="application-1",
            slack_client_secret=SecretStr("application-secret"),
            public_url=HttpUrl(ROOT),
            jwt_signing_key=SecretStr(SIGNING.decode()),
        ),
        public_url="https://agent.example.test/base/mcp",
    )

    def build(*, config=settings, excluded=()):
        root = (
            str(config.hub.public_url).rstrip("/")
            if config.hub.public_url
            else config.mcp.app_root_url
        )
        oauth, ordinary, resources, routes, mounts = {}, {}, {}, [], []
        for platform, addresses in {
            "discord": [("19", "records", D19), ("19", "archive", DA), ("20", "records", D20)],
            "slack": [("T19", "records", S19), ("T20", "records", S20)],
        }.items():
            provider = ordinary_provider(
                platform, committing_sessionmaker, oauth_storage, http, root
            )
            ordinary[platform] = provider
            selected = {
                url: personal_resource(root, platform, workspace, server)
                for workspace, server, url in addresses
                if url not in excluded
            }
            resources.update(selected)
            binding = build_personal_oauth(
                settings=config,
                sessionmaker=committing_sessionmaker,
                hub_kv=oauth_storage,
                signing_key=SIGNING,
                app_root_url=root,
                platform=platform,
                ordinary=provider,
                http_client=http,
                resources=tuple(selected.values()),
            )
            oauth[platform] = binding
            ordinary_routes = provider.get_routes(mcp_path="/mcp")
            replacements = {r.path: r for r in binding.oauth_routes()}
            mounts.append(
                Mount(f"/{platform}", routes=[replacements.get(r.path, r) for r in ordinary_routes])
            )
            routes.extend(provider.get_well_known_routes(mcp_path="/mcp"))
            routes.extend(binding.discovery_routes())
        return Starlette(routes=[*routes, *mounts]), oauth, ordinary, resources

    async with committing_sessionmaker.begin() as session:
        import uuid

        for platform, workspace, tenant_id, account_id, user in (
            ("discord", "19", TENANT, ACCOUNT, "71"),
            (
                "discord",
                "20",
                uuid.UUID("10000001-0000-4000-8000-000000000020"),
                uuid.UUID("20000001-0000-4000-8000-000000000071"),
                "71",
            ),
            (
                "slack",
                "T19",
                uuid.UUID("10000002-0000-4000-8000-000000000019"),
                uuid.UUID("20000002-0000-4000-8000-000000000071"),
                "U71",
            ),
            (
                "slack",
                "T20",
                uuid.UUID("10000003-0000-4000-8000-000000000020"),
                uuid.UUID("20000003-0000-4000-8000-000000000071"),
                "U71",
            ),
        ):
            tenant = await make_tenant(
                session, id=tenant_id, platform=platform, workspace_id=workspace
            )
            account = await make_account(session, id=account_id, tenant=tenant)
            await make_platform_principal(
                session, tenant=tenant, platform=platform, account=account, external_id=user
            )
    return build, upstream, settings


async def login(client, platform, client_id, resource=None):
    code = await issue_code(client, platform, client_id, resource)
    response = await grant(
        client, platform, client_id, code=code, resources=() if resource is None else (resource,)
    )
    assert response.status_code == 200, response.text
    return response.json()


async def change_identity(sessions, condition):
    from sqlalchemy import text

    statements = {
        "archived": ["UPDATE tenants SET archived_at = now() WHERE id = :tenant"],
        "retired": ["UPDATE tenants SET retired_at = now() WHERE id = :tenant"],
        "pending": ["UPDATE tenants SET provision_status = 'pending' WHERE id = :tenant"],
        "missing-principal": ["DELETE FROM platform_principals WHERE account_id = :account"],
        "missing-account": [
            "DELETE FROM platform_principals WHERE account_id = :account",
            "DELETE FROM accounts WHERE id = :account",
        ],
        "unrelated-principal": [
            "DELETE FROM platform_principals WHERE account_id = '20000001-0000-4000-8000-000000000071'"
        ],
        "foreign": [
            "UPDATE platform_principals SET foreign_home_id = 'other-home' WHERE account_id = :account"
        ],
        "other-tenant": [
            "UPDATE platform_principals SET account_id = '20000001-0000-4000-8000-000000000071' WHERE account_id = :account"
        ],
        "ambiguous": [
            "INSERT INTO platform_principals (tenant_id, platform, external_id, account_id) VALUES (:tenant, 'discord', '72', :account)"
        ],
        "relinked": [
            "INSERT INTO accounts (id, tenant_id) VALUES ('20000004-0000-4000-8000-000000000071', :tenant)",
            "UPDATE platform_principals SET account_id = '20000004-0000-4000-8000-000000000071' WHERE account_id = :account",
        ],
    }
    async with sessions.begin() as session:
        if condition in {"member", "nonmember"}:
            from datetime import UTC, datetime

            from daimon.core.stores.workspace_members import replace_members

            await replace_members(
                session,
                tenant_id=TENANT,
                workspace_name="Workspace 19",
                members={"71": False} if condition == "member" else {},
                now=datetime.now(UTC),
            )
        else:
            for statement in statements[condition]:
                await session.execute(text(statement), {"tenant": TENANT, "account": ACCOUNT})


async def identity_counts(sessions):
    from sqlalchemy import text

    async with sessions() as session:
        return (
            await session.execute(
                text(
                    "SELECT (SELECT count(*) FROM accounts), (SELECT count(*) FROM platform_principals)"
                )
            )
        ).one()


@pytest.mark.parametrize(
    ("platform", "url", "case", "upstream_name", "expected_name"),
    [
        ("discord", D19, "full", "Workspace 19", "Workspace 19"),
        ("discord", D19, "later-page", "Workspace 19", "Workspace 19"),
        ("discord", D19, "unrelated-principal", "Workspace 19", "Workspace 19"),
        ("slack", S19, "full", "Workspace 19", "Workspace 19"),
        *(
            pytest.param("discord", D19, "full", name, discord, id=f"discord-{label}")
            for label, name, discord, _ in WORKSPACE_NAMES
        ),
        *(
            pytest.param("slack", S19, "full", name, slack, id=f"slack-{label}")
            for label, name, _, slack in WORKSPACE_NAMES
        ),
    ],
)
async def test_personal_resource_selects_one_workspace_from_the_login(
    personal_app, committing_sessionmaker, platform, url, case, upstream_name, expected_name
):
    from daimon.adapters.mcp.hub.personal import PersonalLogin

    build, upstream, _ = personal_app
    app, oauth, ordinary, resources = build()
    if case == "unrelated-principal":
        await change_identity(committing_sessionmaker, case)
    if platform == "discord":
        upstream.guilds[0].pop("name")
        if upstream_name is not OMITTED:
            upstream.guilds[0]["name"] = upstream_name
    if case == "later-page":
        upstream.guilds_after_1199 = upstream.guilds
        upstream.guilds = [{"id": str(i), "name": "Workspace"} for i in range(1000, 1200)]
    if platform == "slack":
        team = {"id": "T19"}
        if upstream_name is not OMITTED:
            team["name"] = upstream_name
        upstream.slack_grant = {
            **SLACK_GRANT,
            "team": team,
            "authed_user": {
                **SLACK_GRANT["authed_user"],
                "refresh_token": "refresh-one",
                "expires_in": 43200,
            },
        }
    counts = await identity_counts(committing_sessionmaker)
    async with browser(app) as client:
        client_id = await register(client, platform)
        tokens = await login(client, platform, client_id, url)
    assert tokens["expires_in"] == (3600 if platform == "discord" else 43200)
    login_identity = await oauth[platform].authenticate(resources[url], tokens["access_token"])
    assert isinstance(login_identity, PersonalLogin)
    assert login_identity.resource == resources[url]
    expected = (
        CLAIMS["tenants"][0]
        if platform == "discord"
        else {
            "tenant_id": "10000002-0000-4000-8000-000000000019",
            "account_id": "20000002-0000-4000-8000-000000000071",
            "workspace_id": "T19",
            "workspace_name": "Workspace 19",
        }
    )
    expected = {**expected, "workspace_name": expected_name}
    assert str(login_identity.tenant.account_id) == expected["account_id"]
    assert str(login_identity.tenant.tenant_id) == expected["tenant_id"]
    assert login_identity.tenant.workspace_id == expected["workspace_id"]
    assert login_identity.tenant.workspace_name == expected["workspace_name"]
    assert login_identity.platform_user_id == ("71" if platform == "discord" else "U71")
    proxy = oauth[platform]._providers[url].proxy
    from authlib.jose.errors import JoseError

    for use in ("access", "refresh"):
        token = tokens[f"{use}_token"]
        payload = proxy.jwt_issuer.verify_token(token, expected_token_use=use)
        assert payload["iss"] == f"{ROOT}/{platform}"
        assert payload["aud"] == url
        assert payload["upstream_claims"] == {
            "platform": platform,
            "platform_user_id": "71" if platform == "discord" else "U71",
            "tenants": [expected],
        }
        for other in [
            *ordinary.values(),
            *(
                entry.proxy
                for binding in oauth.values()
                for entry in binding._providers.values()
                if entry.proxy is not proxy
            ),
        ]:
            with pytest.raises(JoseError):
                other.jwt_issuer.verify_token(token, expected_token_use=use)
    assert await identity_counts(committing_sessionmaker) == counts


@pytest.mark.parametrize(("platform", "url"), [("discord", D19), ("discord", DA), ("slack", S19)])
async def test_personal_access_expiry_is_resource_bound(personal_app, monkeypatch, platform, url):
    import time
    from dataclasses import replace
    from datetime import UTC, datetime

    from daimon.adapters.mcp.hub.personal import PersonalLogin

    build, upstream, _ = personal_app
    app, oauth, _, resources = build()
    async with browser(app) as client:
        client_id = await register(client, platform)
        tokens = await login(client, platform, client_id, url)
        ordinary = await login(client, platform, client_id)

    binding, resource = oauth[platform], resources[url]
    access = tokens["access_token"]
    identity = await binding.authenticate(resource, access)
    assert isinstance(identity, PersonalLogin)
    before = len(upstream.requests)
    issuer = binding._providers[url].proxy.jwt_issuer
    claims = issuer.verify_token(access, expected_token_use="access")
    expiry = binding.access_expiry(identity.resource, access)
    assert expiry == datetime.fromtimestamp(claims["exp"], UTC)
    assert expiry.tzinfo is UTC

    for other in resources.values():
        if other != resource:
            assert oauth[other.platform].access_expiry(other, access) is None
    assert binding.access_expiry(replace(resource, workspace_id="other"), access) is None
    assert binding.access_expiry(replace(resource, server="other"), access) is None
    assert binding.access_expiry(replace(resource, url=url + "/"), access) is None
    assert binding.access_expiry(resource, ordinary["access_token"]) is None
    if platform == "discord":
        assert binding.access_expiry(resource, tokens["refresh_token"]) is None
    body, signature = access.rsplit(".", 1)
    changed = "A" if signature[0] != "A" else "B"
    for invalid in ("", "malformed", f"{body}.{changed}{signature[1:]}"):
        assert binding.access_expiry(resource, invalid) is None
    with monkeypatch.context() as clock:
        clock.setattr(time, "time", lambda: claims["exp"] + 86400)
        assert binding.access_expiry(resource, access) is None
    assert len(upstream.requests) == before


def test_personal_access_expiry_requires_exact_audience_and_integer_seconds():
    from datetime import UTC, datetime

    from daimon.adapters.mcp.hub import personal

    resource = personal.personal_resource(ROOT, "discord", "19", "records")
    read = personal._expiry_from_verified_claims
    claims = {"aud": D19, "exp": 2_000_000_000}
    assert read(resource, claims) == datetime(2033, 5, 18, 3, 33, 20, tzinfo=UTC)
    assert read(resource, {"aud": D19}) is None
    assert read(resource, {"exp": claims["exp"]}) is None
    for audience in (DA, D19 + "/", [D19], [D19, DA]):
        assert read(resource, {**claims, "aud": audience}) is None
    for exp in (None, True, False, "2000000000", 2_000_000_000.5, 253_402_300_800, 10**100):
        assert read(resource, {**claims, "exp": exp}) is None


@pytest.mark.parametrize(
    "case",
    [
        "missing-guild",
        "nonmember",
        "slack-team",
        "missing-principal",
        "missing-account",
        "other-tenant",
        "ambiguous",
        "foreign",
        "archived",
        "retired",
        "pending",
        "wrong-verifier",
        "wrong-client",
        *DISCORD_IDENTITY_FAILURES,
    ],
)
async def test_personal_resource_refuses_another_platform_or_ambiguous_workspace(
    personal_app, committing_sessionmaker, case
):
    build, upstream, _ = personal_app
    if case == "missing-guild":
        await change_identity(committing_sessionmaker, "member")
        upstream.guilds.pop(0)
    elif case == "slack-team":
        upstream.slack_grant = {**SLACK_GRANT, "team": {"id": "T20", "name": "Workspace 20"}}
    elif case not in {"wrong-verifier", "wrong-client", *DISCORD_IDENTITY_FAILURES}:
        await change_identity(committing_sessionmaker, case)
    app, _, _, _ = build()
    platform, url = ("slack", S19) if case == "slack-team" else ("discord", D19)
    counts = await identity_counts(committing_sessionmaker)
    async with browser(app) as client:
        client_id = await register(client, platform)
        code = await issue_code(client, platform, client_id, url)
        if case in DISCORD_IDENTITY_FAILURES:
            keys = await credential_keys(committing_sessionmaker)
            fail_discord_identity_request(upstream, case)
        response = await grant(
            client,
            platform,
            await register(client, platform) if case == "wrong-client" else client_id,
            code=code,
            resources=(url,),
            proof="incorrect-proof" if case == "wrong-verifier" else PROOF,
        )
    if case in DISCORD_IDENTITY_FAILURES:
        point, _, status = DISCORD_IDENTITY_FAILURES[case]
        assert upstream.failure_hits == [(point, "Bearer user-one")]
        await assert_failed_proof(response, status, committing_sessionmaker, keys)
    else:
        assert response.status_code == 400
        assert response.json() == {
            "wrong-verifier": INVALID_VERIFIER,
            "wrong-client": INVALID_CODE,
        }.get(case, INVALID_GRANT)
    assert await identity_counts(committing_sessionmaker) == counts
    if case in {"missing-principal", "missing-account"}:
        from daimon.core.stores.identity import find_platform_principal

        async with committing_sessionmaker() as session:
            assert (
                await find_platform_principal(
                    session, tenant_id=TENANT, platform="discord", external_id="71"
                )
                is None
            )


async def test_personal_bearers_use_the_matched_address(personal_app, monkeypatch):
    from daimon.adapters.mcp.hub.personal import personal_resource

    build, upstream, _ = personal_app
    app, oauth, _, resources = build()
    async with browser(app) as client:
        client_id = await register(client, "discord")
        tokens = await login(client, "discord", client_id, D19)
    before = len(upstream.requests)
    for platform, target, key in [
        ("discord", DA, "access_token"),
        ("discord", D20, "access_token"),
        ("slack", S19, "access_token"),
        ("discord", D19, "refresh_token"),
    ]:
        resource = resources[target]
        response = await oauth[platform].authenticate(resource, tokens[key])
        assert isinstance(response, Response), (
            "a credential for another audience opened this address"
        )
        assert response.status_code == 401
        assert response.body == b"Sign in to Daimon again, or reconnect with your personal key."
        assert (
            response.headers["www-authenticate"]
            == f'Bearer resource_metadata="{resource.metadata_url}"'
        )
    unknown = personal_resource(ROOT, "discord", "19", "unknown")
    attempted = []

    async def record_token_load(token):
        attempted.append(token)
        return None

    for binding in oauth.values():
        monkeypatch.setattr(binding._ordinary, "load_access_token", record_token_load)
        for entry in binding._providers.values():
            monkeypatch.setattr(entry.proxy, "load_access_token", record_token_load)
    response = await oauth["discord"].authenticate(unknown, tokens["access_token"])
    assert attempted == [], "an unknown address must never reach token verification"
    assert response.status_code == 404 and response.body == b""
    assert "www-authenticate" not in response.headers
    with pytest.raises(KeyError, match="unknown personal resource"):
        oauth["discord"].challenge(unknown)
    assert len(upstream.requests) == before


async def test_personal_discovery_uses_the_configured_public_root(personal_app):
    build, _, settings = personal_app
    for config, root in (
        (settings, ROOT),
        (
            settings.model_copy(
                update={"hub": settings.hub.model_copy(update={"public_url": None})}
            ),
            "https://agent.example.test/base",
        ),
    ):
        app, oauth, _, resources = build(config=config)
        async with browser(app) as client:
            for resource in resources.values():
                path = urlsplit(resource.metadata_url).path
                response = await client.get(
                    path,
                    headers={
                        "Host": "other.example.test",
                        "X-Forwarded-Host": "forwarded.example.test",
                    },
                )
                assert response.status_code == 200
                assert response.json()["resource"] == resource.url
                assert response.json()["authorization_servers"] == [f"{root}/{resource.platform}"]
                assert (
                    oauth[resource.platform].challenge(resource)
                    == f'Bearer resource_metadata="{resource.metadata_url}"'
                )
            assert (
                await client.get(
                    "/.well-known/oauth-protected-resource/base/discord/mcp-identity/19/unknown"
                )
            ).status_code == 404
            for platform in ("discord", "slack"):
                response = await client.get(
                    f"/.well-known/oauth-authorization-server/base/{platform}"
                )
                assert response.json()["issuer"] == f"{root}/{platform}"
                response = await client.get(
                    f"/.well-known/oauth-protected-resource/base/{platform}/mcp"
                )
                assert response.json()["resource"] == f"{root}/{platform}/mcp"


async def test_personal_authorization_code_cannot_change_resource(
    personal_app, committing_sessionmaker, oauth_storage, platform_http
):
    build, _, _ = personal_app
    app, _, _, _ = build()
    second_app, _, _, _ = build()
    _, http = platform_http
    old_discord = ordinary_provider("discord", committing_sessionmaker, oauth_storage, http)
    ordinary_only = Starlette(
        routes=[Mount("/discord", routes=old_discord.get_routes(mcp_path="/mcp"))]
    )
    async with browser(app) as first, browser(second_app) as second, browser(ordinary_only) as old:
        discord_id = await register(first, "discord")
        slack_id = await register(first, "slack")
        query = await start_consent(first, "discord", discord_id, D19)
        second.cookies.update(first.cookies)
        code = await finish_callback(second, "discord", query)
        for platform, client_id, targets, status in [
            ("discord", discord_id, (DA,), 400),
            ("discord", discord_id, (D20,), 400),
            ("discord", discord_id, (DO,), 401),
            ("discord", discord_id, (), 401),
            ("slack", slack_id, (S19,), 400),
        ]:
            response = await grant(first, platform, client_id, code=code, resources=targets)
            assert response.status_code == status
            assert response.json() == INVALID_CODE
        response = await grant(first, "discord", discord_id, code=code, resources=(S19,))
        assert response.status_code == 400 and response.json() == INVALID_TARGET
        response = await grant(old, "discord", discord_id, code=code)
        assert response.status_code == 401
        assert response.json() == INVALID_CODE
        valid = await grant(first, "discord", discord_id, code=code, resources=(D19,))
        assert valid.status_code == 200, valid.text
        spent = await grant(second, "discord", discord_id, code=code, resources=(D19,))
        assert spent.status_code == 400
        assert spent.json() == INVALID_CODE


_BAD_TARGETS = [
    ("https://evil.test/api",),
    ("https://login.example.test/discord/mcp-identity/19/records",),
    (S19,),
    (D19 + "/",),
    (D19 + "?kb_name=X",),
    (D19 + "#x",),
    (D19[:-7] + "Records",),
    (D19 + "/extra",),
    (D19.replace("/19/", "/19%2F20/"),),
    (D19.replace("/19/", "/19/../"),),
    (D19.replace("://", "://user@"),),
    (D19[:-7] + "unknown",),
    ("",),
    (D19, D19),
    (D19, DO),
    (D19, DA),
    (DO, DO),
    (" " + DO,),
    ("https://[bad",),
]


@pytest.mark.parametrize("targets", _BAD_TARGETS)
async def test_personal_resource_requires_exact_address(personal_app, targets):
    build, upstream, _ = personal_app
    app, _, _, _ = build()
    async with browser(app) as client:
        client_id = await register(client, "discord")
        form = [*authorization(client_id).items(), *(("resource", value) for value in targets)]
        before = len(upstream.requests)
        for response in (
            await client.get("/base/discord/authorize", params=form),
            await client.post(
                "/base/discord/authorize",
                content=urlencode(form),
                headers={"content-type": "application/x-www-form-urlencoded"},
            ),
        ):
            assert response.status_code == 400 and response.json() == INVALID_TARGET
            assert "location" not in response.headers
        assert len(upstream.requests) == before
        for valid in (DO, D19):
            code = await issue_code(client, "discord", client_id, valid)
            before = len(upstream.requests)
            response = await grant(client, "discord", client_id, code=code, resources=targets)
            assert response.status_code == 400 and response.json() == INVALID_TARGET
            assert "location" not in response.headers and len(upstream.requests) == before
            redeemed = await grant(client, "discord", client_id, code=code, resources=(valid,))
            assert redeemed.status_code == 200, redeemed.text
            refresh = redeemed.json()["refresh_token"]
            before = len(upstream.requests)
            response = await grant(client, "discord", client_id, refresh=refresh, resources=targets)
            assert response.status_code == 400 and response.json() == INVALID_TARGET
            assert "location" not in response.headers and len(upstream.requests) == before
            renewed = await grant(client, "discord", client_id, refresh=refresh, resources=(valid,))
            assert renewed.status_code == 200, renewed.text


async def test_personal_slack_identity_is_checked_on_every_use(personal_app):
    from daimon.adapters.mcp.hub.personal import PersonalLogin

    build, upstream, _ = personal_app
    app, oauth, _, resources = build()
    async with browser(app) as client:
        client_id = await register(client, "slack")
        tokens = await login(client, "slack", client_id, S19)
    assert tokens["expires_in"] == 2592000
    assert tokens.get("refresh_token") is None
    binding, resource = oauth["slack"], resources[S19]
    before = len(upstream.requests)
    login_identity = await binding.authenticate(resource, tokens["access_token"])
    assert isinstance(login_identity, PersonalLogin)
    assert (
        login_identity.platform_user_id,
        login_identity.tenant.workspace_id,
        login_identity.tenant.workspace_name,
    ) == ("U71", "T19", "Workspace 19")
    assert upstream.requests[before:] == [("/api/auth.test", "Bearer user-one")]

    for reply, status in SLACK_FAILURES.values():
        upstream.identity_failure = "slack", reply
        upstream.failure_hits.clear()
        response = await binding.authenticate(resource, tokens["access_token"])
        assert isinstance(response, Response)
        assert upstream.failure_hits == [("slack", "Bearer user-one")]
        if status == 503:
            assert response.status_code == 503
            assert response.body.decode() == ACCESS_UNAVAILABLE
            assert "www-authenticate" not in response.headers
        else:
            assert response.status_code == 401
            assert response.body == b"Sign in to Daimon again, or reconnect with your personal key."
            assert response.headers["www-authenticate"] == binding.challenge(resource)

    upstream.identity_failure = None
    for proof in (
        {"ok": False},
        {"ok": True, "user_id": "U71"},
        {"ok": True, "team_id": "T19"},
        {"ok": True, "team_id": "T19", "user_id": 71},
    ):
        upstream.slack_proof = proof
        response = await binding.authenticate(resource, tokens["access_token"])
        assert isinstance(response, Response)
        assert response.status_code == 503
        assert response.body.decode() == ACCESS_UNAVAILABLE
        assert "www-authenticate" not in response.headers

    upstream.slack_proof = {"ok": True, "user_id": "U71", "team_id": "T19"}
    recovered = await binding.authenticate(resource, tokens["access_token"])
    assert isinstance(recovered, PersonalLogin)

    for proof in (
        {"ok": True, "user_id": "U71", "team_id": "T20"},
        {"ok": True, "user_id": "U72", "team_id": "T19"},
    ):
        upstream.slack_proof = proof
        response = await binding.authenticate(resource, tokens["access_token"])
        assert isinstance(response, Response)
        assert response.status_code == 401
        assert response.body == b"Sign in to Daimon again, or reconnect with your personal key."
        assert (
            response.headers["www-authenticate"]
            == 'Bearer resource_metadata="https://login.example.test/.well-known/oauth-protected-resource/base/slack/mcp-identity/T19/records"'
        )


@pytest.mark.parametrize(
    "case",
    [
        "nonmember",
        "relinked",
        "foreign",
        "archived",
        "retired",
        "missing-principal",
        "missing-account",
        "failure",
    ],
)
async def test_personal_authentication_rechecks_the_stored_identity(
    personal_app, committing_sessionmaker, monkeypatch, case
):
    from daimon.adapters.mcp.hub import personal

    build, upstream, _ = personal_app
    app, oauth, _, resources = build()
    async with browser(app) as client:
        client_id = await register(client, "discord")
        tokens = await login(client, "discord", client_id, D19)
    if case == "failure":
        from sqlalchemy.exc import OperationalError

        async def fail(*args, **kwargs):
            raise OperationalError("private query", {}, RuntimeError("private exception"))

        monkeypatch.setattr(personal, "get_tenant", fail)
    else:
        await change_identity(committing_sessionmaker, case)
    counts = await identity_counts(committing_sessionmaker)
    before = len(upstream.requests)
    response = await oauth["discord"].authenticate(resources[D19], tokens["access_token"])
    if case == "failure":
        assert response.status_code == 503
        assert (
            response.body.decode() == "Daimon can’t check your access right now. Try again later."
        )
    else:
        assert response.status_code == 403
        assert response.body.decode() == "You don’t have access to company data in this team."
    assert upstream.requests[before:] == [("/api/oauth2/@me", "Bearer user-one")]
    assert await identity_counts(committing_sessionmaker) == counts


@pytest.mark.parametrize(
    "case",
    [
        "rotates",
        "rotates-without-name",
        "missing-guild",
        "nonmember",
        "archived",
        "retired",
        "relinked",
        "unconfigured",
        "changed-user",
        "membership-during",
        "account-during",
        *DISCORD_IDENTITY_FAILURES,
    ],
)
async def test_refresh_preserves_the_authorized_resource_without_widening_it(
    personal_app, committing_sessionmaker, oauth_storage, platform_http, case
):
    import asyncio

    build, upstream, _ = personal_app
    app, oauth, _, _ = build()
    rotates = case in {"rotates", "rotates-without-name"}
    async with browser(app) as client:
        client_id = await register(client, "discord")
        tokens = await login(client, "discord", client_id, D19)
        refresh = tokens["refresh_token"]
        if rotates:
            if case == "rotates-without-name":
                del upstream.guilds[0]["name"]
            else:
                upstream.guilds[0]["name"] = "Renamed"
            upstream.guilds.append({"id": "98", "name": "Workspace 98"})
        if case == "rotates":
            slack_id = await register(client, "slack")
            for platform, target_id, values, status, error in [
                ("discord", client_id, (DA,), 400, INVALID_REFRESH),
                ("discord", client_id, (D20,), 400, INVALID_REFRESH),
                ("discord", client_id, (DO,), 401, INVALID_REFRESH),
                ("discord", client_id, (), 401, INVALID_REFRESH),
                ("discord", client_id, (S19,), 400, INVALID_TARGET),
                ("slack", slack_id, (S19,), 400, INVALID_REFRESH),
                ("discord", client_id, (D19[:-7] + "unknown",), 400, INVALID_TARGET),
                ("discord", client_id, ("",), 400, INVALID_TARGET),
                ("discord", client_id, (D19, D19), 400, INVALID_TARGET),
            ]:
                response = await grant(
                    client, platform, target_id, refresh=refresh, resources=values
                )
                assert response.status_code == status
                assert response.json() == error
                assert upstream.refresh_calls == 0
            _, http = platform_http
            provider = ordinary_provider("discord", committing_sessionmaker, oauth_storage, http)
            ordinary_only = Starlette(
                routes=[Mount("/discord", routes=provider.get_routes(mcp_path="/mcp"))]
            )
            async with browser(ordinary_only) as old:
                response = await grant(old, "discord", client_id, refresh=refresh)
            assert response.status_code == 401
            assert response.json() == INVALID_REFRESH
            assert upstream.refresh_calls == 0
        elif case == "missing-guild":
            await change_identity(committing_sessionmaker, "member")
            upstream.guilds.pop(0)
        elif case == "changed-user":
            upstream.discord_user = "72"
        elif case in DISCORD_IDENTITY_FAILURES:
            keys = await credential_keys(committing_sessionmaker)
            fail_discord_identity_request(upstream, case)
        elif case == "unconfigured":
            without_resource, _, _, _ = build(excluded=(D19,))
            async with browser(without_resource) as other:
                response = await grant(
                    other, "discord", client_id, refresh=refresh, resources=(D19,)
                )
            assert response.status_code == 400 and response.json() == INVALID_TARGET
            assert upstream.refresh_calls == 0
            return
        elif not rotates and not case.endswith("-during"):
            await change_identity(committing_sessionmaker, case)
        request = grant(client, "discord", client_id, refresh=refresh, resources=(D19,))
        if case.endswith("-during"):
            reached, release = asyncio.Event(), asyncio.Event()

            async def pause():
                reached.set()
                await release.wait()

            upstream.before_refresh = pause
            async with asyncio.TaskGroup() as group:
                pending = group.create_task(request)
                arrived = group.create_task(reached.wait())
                await asyncio.wait((pending, arrived), return_when=asyncio.FIRST_COMPLETED)
                assert reached.is_set(), "the original account must reach upstream refresh"
                await change_identity(
                    committing_sessionmaker, "relinked" if case == "account-during" else "nonmember"
                )
                release.set()
            response = pending.result()
        else:
            response = await request
        if case in DISCORD_IDENTITY_FAILURES:
            point, _, status = DISCORD_IDENTITY_FAILURES[case]
            assert upstream.failure_hits == [(point, "Bearer user-two")]
            await assert_failed_proof(response, status, committing_sessionmaker, keys)
            assert upstream.refresh_calls == 1
            return
        if not rotates:
            assert response.status_code == 400
            assert response.json() == INVALID_GRANT
            assert upstream.refresh_calls == (
                0 if case in {"relinked", "nonmember", "archived", "retired"} else 1
            )
            return
        assert response.status_code == 200 and upstream.refresh_calls == 1, response.text
        issuer = oauth["discord"]._providers[D19].proxy.jwt_issuer
        for use in ("access", "refresh"):
            key = f"{use}_token"
            assert response.json()[key] != tokens[key]
            payload = issuer.verify_token(response.json()[key], expected_token_use=use)
            assert payload["iss"] == ROOT + "/discord" and payload["aud"] == D19
            assert payload["upstream_claims"] == {
                **CLAIMS,
                "tenants": [
                    {
                        **CLAIMS["tenants"][0],
                        "workspace_name": "19" if case == "rotates-without-name" else "Renamed",
                    }
                ],
            }
        rejected = await grant(client, "discord", client_id, refresh=refresh, resources=(D19,))
        assert rejected.status_code == 400
        assert rejected.json() == INVALID_REFRESH


@pytest.mark.parametrize(
    ("proof", "name"),
    [
        *(
            pytest.param(
                {
                    "ok": True,
                    "user_id": "U71",
                    "team_id": "T19",
                    **({"team": name} if name is not OMITTED else {}),
                },
                slack,
                id=label,
            )
            for label, name, _, slack in WORKSPACE_NAMES
        ),
        pytest.param({"ok": True, "user_id": "U71", "team_id": "T20"}, None, id="wrong-team"),
        pytest.param({"ok": True, "user_id": "U72", "team_id": "T19"}, None, id="wrong-user"),
        *(
            pytest.param(reply, None if status == 400 else UNAVAILABLE, id=f"slack-{label}")
            for label, (reply, status) in SLACK_FAILURES.items()
        ),
        ({"ok": False}, UNAVAILABLE),
        ({"ok": False, "error": []}, UNAVAILABLE),
        ({"ok": True, "user_id": "U71"}, UNAVAILABLE),
        ({"ok": True, "team_id": "T19"}, UNAVAILABLE),
        ({"user_id": "U71", "team_id": "T19"}, UNAVAILABLE),
        ({"ok": 1, "user_id": "U71", "team_id": "T19"}, UNAVAILABLE),
        (
            {"ok": True, "error": "invalid_auth", "user_id": "U71", "team_id": "T19"},
            UNAVAILABLE,
        ),
        ([], UNAVAILABLE),
        *[
            ({"ok": True, "user_id": "U71", "team_id": "T19", key: value}, UNAVAILABLE)
            for key in ("team_id", "user_id")
            for value in (None, "", " ", False, 19, [], {})
        ],
    ],
)
async def test_personal_slack_refresh_requires_fresh_team_and_user(
    personal_app, committing_sessionmaker, monkeypatch, proof, name
):
    from daimon.adapters.mcp.hub.personal import refresh_personal
    from mcp.server.auth.provider import TokenError
    from mcp.shared.auth import OAuthToken

    build, upstream, _ = personal_app
    upstream.slack_grant = {
        **SLACK_GRANT,
        "authed_user": {
            **SLACK_GRANT["authed_user"],
            "refresh_token": "refresh-one",
            "expires_in": 43200,
        },
    }
    app, oauth, _, resources = build()
    async with browser(app) as client:
        client_id = await register(client, "slack")
        tokens = await login(client, "slack", client_id, S19)
    proxy = oauth["slack"]._providers[S19].proxy
    client = await proxy.get_client(client_id)
    refresh = await proxy.load_refresh_token(client, tokens["refresh_token"])
    original = proxy.jwt_issuer.verify_token(refresh.token, expected_token_use="refresh")
    bound = proxy.personal_binding
    assert bound.resource == resources[S19]
    if isinstance(proof, (tuple, type)):
        upstream.identity_failure = "slack", proof
    else:
        upstream.slack_proof = proof
    merged = {
        "access_token": "user-two",
        "team": {"id": "T19", "name": "Workspace 19"},
        "authed_user": {"id": "U71"},
    }
    counts = await identity_counts(committing_sessionmaker)
    before = len(upstream.requests)
    extracted = []

    async def exchange(client, refresh, scopes):
        extracted.append(await proxy._extract_upstream_claims(merged))
        return OAuthToken(access_token="example", token_type="Bearer")

    if name is None or name is UNAVAILABLE:
        from fastmcp.server.auth.oauth_proxy import OAuthProxy

        async def upstream_exchange(self, client, refresh_token, scopes):
            assert self is proxy
            try:
                return await exchange(client, refresh_token, scopes)
            except TokenError as exc:
                assert name is None
                assert exc.error == "invalid_grant"
                assert exc.error_description == "Sign in to Daimon again."
                raise

        monkeypatch.setattr(OAuthProxy, "exchange_refresh_token", upstream_exchange)
        keys = await credential_keys(committing_sessionmaker)
        async with browser(app) as browser_client:
            response = await grant(
                browser_client,
                "slack",
                client_id,
                refresh=tokens["refresh_token"],
                resources=(S19,),
            )
        await assert_failed_proof(
            response, 503 if name is UNAVAILABLE else 400, committing_sessionmaker, keys
        )
        assert extracted == []
    else:
        await refresh_personal(proxy, bound, client, refresh, [], exchange)
        expected = {
            **original["upstream_claims"],
            "tenants": [
                {
                    "tenant_id": "10000002-0000-4000-8000-000000000019",
                    "account_id": "20000002-0000-4000-8000-000000000071",
                    "workspace_id": "T19",
                    "workspace_name": name,
                }
            ],
        }
        assert extracted == [expected]
        assert upstream.requests[before:] == [("/api/auth.test", "Bearer user-two")]
        before = len(upstream.requests)
        merged = {"access_token": "user-two"}
        await refresh_personal(proxy, bound, client, refresh, [], exchange)
        assert extracted == [expected, expected]
    assert upstream.requests[before:] == [("/api/auth.test", "Bearer user-two")]
    assert await identity_counts(committing_sessionmaker) == counts


@pytest.mark.parametrize(("platform", "url"), [("discord", DO), ("slack", SO)])
async def test_existing_hub_resource_and_callback_still_work(
    personal_app,
    committing_sessionmaker,
    platform,
    url,
):
    from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
    from daimon.adapters.mcp.hub.app import build_hub_app

    from .test_app import _HUB_TOOLS, _runtime, _tools_list

    build, upstream, settings = personal_app
    app, oauth, ordinary, resources = build()
    provider = ordinary[platform]
    async with browser(app) as client:
        client_id = await register(client, platform)
        for value in (None, url, url + "?kb_name=X", url + "/", url + "#ordinary"):
            tokens = await login(client, platform, client_id, value)
            payload = provider.jwt_issuer.verify_token(tokens["access_token"])
            assert payload["aud"] == url
            if platform == "discord":
                assert [
                    tenant["workspace_id"] for tenant in payload["upstream_claims"]["tenants"]
                ] == ["19", "20"]
                assert payload["upstream_claims"]["tenants"][0]["workspace_name"] == "Workspace 19"
                response = await grant(
                    client,
                    platform,
                    client_id,
                    refresh=tokens["refresh_token"],
                    resources=() if value is None else (value,),
                )
                assert response.status_code == 200, response.text
                assert (
                    provider.jwt_issuer.verify_token(response.json()["access_token"])["aud"] == DO
                )
            else:
                assert payload["upstream_claims"] == {
                    "platform": "slack",
                    "platform_user_id": "U71",
                    "tenants": [
                        {
                            "tenant_id": "10000002-0000-4000-8000-000000000019",
                            "account_id": "20000002-0000-4000-8000-000000000071",
                            "workspace_id": "T19",
                            "workspace_name": "Workspace 19",
                        }
                    ],
                }
        target = D19 if platform == "discord" else S19
        response = await oauth[platform].authenticate(resources[target], tokens["access_token"])
        assert isinstance(response, Response), "an ordinary token opened a personal address"
        assert response.status_code == 401
        personal = await login(client, platform, client_id, target)
        assert await provider.load_access_token(personal["access_token"]) is None
        per_agent = DaimonJWTVerifier(secret=SIGNING, sessionmaker=committing_sessionmaker)
        assert await per_agent.verify_token(personal["access_token"]) is None
        if platform == "discord":
            upstream.guilds = [{"id": "19", "name": None}]
            fallback = await login(client, platform, client_id)
            claims = provider.jwt_issuer.verify_token(fallback["access_token"])["upstream_claims"]
            assert claims["tenants"][0]["workspace_name"] == "Server"
            await change_identity(committing_sessionmaker, "member")
            fallback = await login(client, platform, client_id)
            claims = provider.jwt_issuer.verify_token(fallback["access_token"])["upstream_claims"]
            assert claims["tenants"][0]["workspace_name"] == "Workspace 19"
            await change_identity(committing_sessionmaker, "nonmember")
            upstream.guilds = [{"id": "99", "name": "Workspace 99"}]
            empty = await login(client, platform, client_id)
            assert (
                provider.jwt_issuer.verify_token(empty["access_token"])["upstream_claims"][
                    "tenants"
                ]
                == []
            )
        else:
            upstream.slack_grant = {**SLACK_GRANT, "team": {"id": "T19", "name": 42}}
            fallback = await login(client, platform, client_id)
            claims = provider.jwt_issuer.verify_token(fallback["access_token"])["upstream_claims"]
            assert claims["tenants"][0]["workspace_name"] == "T19"
    from daimon.core.config import ArtifactPagesSettings

    settings = settings.model_copy(
        update={"artifact_pages": ArtifactPagesSettings(workspaces=(TENANT,))}
    )
    runtime = _runtime(committing_sessionmaker, settings)
    ordinary_app = build_hub_app(
        platform=platform, runtime=runtime, auth=provider, billing_config=None
    )
    tools = await _tools_list(
        ordinary_app.http_app(path="/mcp", stateless_http=True, json_response=True),
        "/mcp",
        tokens["access_token"],
    )
    assert tools == (
        _HUB_TOOLS
        if platform == "discord"
        else {name for name in _HUB_TOOLS if not name.startswith("artifact_")}
    )


async def test_personal_consent_callbacks_keep_their_issuing_transaction(personal_app):
    build, _, _ = personal_app
    app, oauth, _, _ = build()
    async with browser(app) as first, browser(app) as second, browser(app) as no_cookie:
        client_id = await register(first, "discord")
        left = await start_consent(first, "discord", client_id, D19)
        right = await start_consent(second, "discord", client_id, DA)
        for client, target, query in ((second, DA, right), (first, D19, left)):
            code = await finish_callback(client, "discord", query)
            response = await grant(client, "discord", client_id, code=code, resources=(target,))
            assert response.status_code == 200
            assert (
                oauth["discord"]
                ._providers[target]
                .proxy.jwt_issuer.verify_token(response.json()["access_token"])["aud"]
                == target
            )
        remembered = await start_consent(first, "discord", client_id, DA)
        assert remembered["redirect_uri"] == [ROOT + "/discord/auth/callback"]
        refused = await no_cookie.get(
            remembered["redirect_uri"][0],
            params={"state": remembered["state"][0], "code": "upstream-code"},
        )
        assert refused.status_code == 403 and "location" not in refused.headers
        denied = await start_consent(no_cookie, "discord", client_id, D19, action="deny")
        assert denied == {"error": ["access_denied"], "state": ["client-state-19"]}


async def test_personal_head_routes_use_query_resources_and_transactions(personal_app):
    build, upstream, _ = personal_app
    app, _, ordinary, _ = build()
    ordinary_app = Starlette(
        routes=[Mount("/discord", routes=ordinary["discord"].get_routes(mcp_path="/mcp"))]
    )
    async with browser(app) as client, browser(ordinary_app) as original:
        client_id = await register(client, "discord")
        query = authorization(client_id, D19)
        refused = await client.head("/base/discord/authorize", params=query)
        expected = await original.head("/base/discord/authorize", params=query)
        assert refused.status_code == expected.status_code == 400
        assert "location" not in refused.headers

        invalid = await client.head("/base/discord/authorize", params={**query, "resource": ""})
        assert invalid.status_code == 400
        assert int(invalid.headers["content-length"]) == len(
            b'{"error":"invalid_target","error_description":"Resource does not match this server"}'
        )

        started = await client.get("/base/discord/authorize", params=query)
        consent = await client.head(started.headers["location"])
        assert consent.status_code == 200 and not consent.content
        assert "__Host-MCP_CONSENT_STATE_DISCORD" in client.cookies
        assert upstream.requests == []

        upstream_query = await start_consent(client, "discord", client_id, D19)
        callback = await client.head(
            upstream_query["redirect_uri"][0],
            params={"state": upstream_query["state"][0], "code": "upstream-code"},
        )
        assert callback.status_code == 302 and not callback.content
        assert callback.headers["location"].startswith(REDIRECT + "?")
        redirect = parse_qs(urlsplit(callback.headers["location"]).query)
        assert redirect["state"] == ["client-state-19"]
        response = await grant(
            client, "discord", client_id, code=redirect["code"][0], resources=(D19,)
        )
        assert response.status_code == 200, response.text


@pytest.mark.parametrize("method", ["GET", "POST"])
async def test_personal_authorize_transaction_write_failure_returns_server_error(
    personal_app, db_session, monkeypatch, method
):
    from sqlalchemy import text

    build, upstream, _ = personal_app
    app, oauth, _, _ = build()
    storage = oauth["discord"]._providers[D19].storage
    put = storage.put
    writes = []

    async def unavailable(*args, collection, **kwargs):
        if collection == "mcp-oauth-transactions":
            writes.append(collection)
            raise OSError("private storage details")
        return await put(*args, collection=collection, **kwargs)

    async with browser(app) as client:
        client_id = await register(client, "discord")
        endpoint = "/base/discord/authorize"
        request = authorization(client_id, D19)
        fields = {"params" if method == "GET" else "data": request}
        with monkeypatch.context() as patch:
            patch.setattr(storage, "put", unavailable)
            response = await client.request(method, endpoint, **fields)
        assert response.status_code == 302
        assert response.headers["cache-control"] == "no-store"
        callback = urlsplit(response.headers["location"])
        assert callback._replace(query="").geturl() == REDIRECT
        assert parse_qs(callback.query, keep_blank_values=True) == {
            "error": ["server_error"],
            "error_description": ["An unexpected error occurred"],
            "state": ["client-state-19"],
        }
        assert "private storage details" not in response.headers["location"]
        assert "private storage details" not in response.text
        assert writes == ["mcp-oauth-transactions"]
        assert upstream.requests == []
        assert (
            await db_session.scalar(
                text(
                    "SELECT count(*) FROM hub_oauth_kv "
                    "WHERE collection <> 'discord__mcp-oauth-proxy-clients'"
                )
            )
            == 0
        )
        recovered = await client.request(method, endpoint, **fields)
        assert recovered.status_code == 302
        consent = urlsplit(recovered.headers["location"])
        assert consent._replace(query="").geturl() == f"{ROOT}/discord/consent"
        page = await client.get(recovered.headers["location"])
        assert page.status_code == 200
        assert upstream.requests == []


async def test_transaction_routing_refuses_repeats_conflicts_and_storage_errors(
    personal_app, monkeypatch
):
    build, _, _ = personal_app
    app, oauth, ordinary, _ = build()
    tracked = oauth["discord"]._providers[D19]
    second = oauth["discord"]._providers[DA]
    transactions = "mcp-oauth-transactions"
    message = "Invalid or expired authorization transaction. Please try authenticating again."
    async with browser(app) as client:
        for path, key in (("consent", "txn_id"), ("auth/callback", "state")):
            response = await client.get(
                f"/base/discord/{path}", params=[(key, "example"), (key, "example")]
            )
            assert response.status_code == 400 and response.text == message
        await tracked.storage.put("example", {"present": True}, collection=transactions)
        await second.storage.put("example", {"present": True}, collection=transactions)
        response = await client.get("/base/discord/consent", params={"txn_id": "example"})
        assert response.status_code == 400 and response.text == message

        calls = []

        async def fail(*args, **kwargs):
            calls.append(kwargs)
            raise RuntimeError("private storage details")

        monkeypatch.setattr(tracked.storage, "get", fail)
        ordinary_app = Starlette(
            routes=[Mount("/discord", routes=ordinary["discord"].get_routes(mcp_path="/mcp"))]
        )
        async with browser(ordinary_app) as original:
            for path, key in (("consent", "txn_id"), ("auth/callback", "state")):
                for query in ({}, {key: ""}):
                    response = await client.get(f"/base/discord/{path}", params=query)
                    expected = await original.get(f"/base/discord/{path}", params=query)
                    assert (response.status_code, response.text) == (
                        expected.status_code,
                        expected.text,
                    )
        assert calls == []
        response = await client.get("/base/discord/consent", params={"txn_id": "example"})
        assert response.status_code == 503
        assert response.text == "Daimon can’t check your access right now. Try again later."


@pytest.mark.parametrize(("query", "form"), [(D19, ()), (D19, (D19,)), (DA, (D19,))])
async def test_personal_post_rejects_resource_in_the_query(personal_app, query, form):
    build, _, _ = personal_app
    app, _, _, _ = build()
    async with browser(app) as client:
        client_id = await register(client, "discord")
        fields = [*authorization(client_id).items(), *(("resource", value) for value in form)]
        response = await client.post(
            "/base/discord/authorize",
            params={"resource": query},
            content=urlencode(fields),
            headers={"content-type": "application/x-www-form-urlencoded"},
        )
        assert response.status_code == 400 and response.json() == INVALID_TARGET
        code = await issue_code(client, "discord", client_id, D19)
        response = await grant(
            client, "discord", client_id, code=code, query={"resource": query}, resources=form
        )
        assert response.status_code == 400 and response.json() == INVALID_TARGET
        valid = await grant(client, "discord", client_id, code=code, resources=(D19,))
        assert valid.status_code == 200
        refresh = valid.json()["refresh_token"]
        response = await grant(
            client, "discord", client_id, refresh=refresh, query={"resource": query}, resources=form
        )
        assert response.status_code == 400 and response.json() == INVALID_TARGET
        valid = await grant(client, "discord", client_id, refresh=refresh, resources=(D19,))
        assert valid.status_code == 200


async def test_bound_provider_rechecks_the_target_without_mutating_authorize_parameters(
    personal_app,
):
    from mcp.server.auth.provider import AuthorizationParams, AuthorizeError
    from pydantic import AnyUrl

    build, _, _ = personal_app
    app, oauth, _, _ = build()
    proxy = oauth["discord"]._providers[D19].proxy
    async with browser(app) as client:
        client_id = await register(client, "discord")
        registered = await proxy.get_client(client_id)
        for invalid in (None, DA):
            params = AuthorizationParams(
                state="client-state-19",
                scopes=[],
                code_challenge=CHALLENGE,
                redirect_uri=AnyUrl(REDIRECT),
                resource=invalid,
                redirect_uri_provided_explicitly=True,
            )
            with pytest.raises(AuthorizeError) as error:
                await proxy.authorize(registered, params)
            assert (error.value.error, error.value.error_description) == (
                "invalid_target",
                "Resource does not match this server",
            )
        valid = params.model_copy(update={"resource": D19})
        assert "/consent?" in await proxy.authorize(registered, valid)
        assert valid.resource == D19


@pytest.mark.parametrize(
    ("platform", "resource", "ordinary_url"), [("discord", D19, DO), ("slack", S19, SO)]
)
async def test_personal_revocation_preserves_the_registered_client_and_resource(
    personal_app, platform, resource, ordinary_url
):
    from daimon.adapters.mcp.hub.personal import revocation_provider

    build, upstream, _ = personal_app
    if platform == "slack":
        upstream.slack_grant = {
            **SLACK_GRANT,
            "authed_user": {
                **SLACK_GRANT["authed_user"],
                "refresh_token": "refresh-one",
                "expires_in": 43200,
            },
        }
    app, oauth, ordinary, _ = build()
    provider = ordinary[platform]
    aggregate = oauth[platform]
    assert all(route.path != "/revoke" for route in provider.get_routes(mcp_path="/mcp"))
    assert all(route.path != "/revoke" for route in aggregate.oauth_routes())
    async with browser(app) as client:
        metadata = await client.get(f"/.well-known/oauth-authorization-server/base/{platform}")
        assert "revocation_endpoint" not in metadata.json()
        client_id = await register(client, platform)
        personal = await login(client, platform, client_id, resource)
        normal = await login(client, platform, client_id, ordinary_url)
    entries = tuple(aggregate._providers.values())
    before = len(upstream.requests)
    for name in ("access_token", "refresh_token"):
        assert (
            revocation_provider(provider, entries, personal[name])
            is aggregate._providers[resource].proxy
        )
        assert revocation_provider(provider, entries, normal[name]) is provider
    assert revocation_provider(provider, entries, "unknown-token") is provider
    assert len(upstream.requests) == before


async def test_personal_oauth_records_are_encrypted_and_separate(personal_app, db_session):
    from daimon_door import digest
    from sqlalchemy import text

    build, _, _ = personal_app
    app, _, _, _ = build()
    async with browser(app) as client:
        client_id = await register(client, "discord")
        for target in (DO, D19, DA):
            await login(client, "discord", client_id, target)
            await issue_code(client, "discord", client_id, target)
            await start_consent(client, "discord", client_id, target)
    rows = (
        await db_session.execute(text("SELECT collection, value::text FROM hub_oauth_kv"))
    ).all()
    collections = {row[0] for row in rows}
    for collection in (
        "mcp-authorization-codes",
        "mcp-oauth-transactions",
        "mcp-upstream-tokens",
        "mcp-jti-mappings",
        "mcp-refresh-tokens",
    ):
        assert {
            f"discord__{collection}",
            f"discord__{digest(D19)}__{collection}",
            f"discord__{digest(DA)}__{collection}",
        } <= collections
    assert [row[0] for row in rows if row[0].endswith("mcp-oauth-proxy-clients")] == [
        "discord__mcp-oauth-proxy-clients"
    ]
    assert all("user-one" not in row[1] and "refresh-one" not in row[1] for row in rows)


async def test_transparent_refresh_keeps_the_signed_personal_identity(
    personal_app, committing_sessionmaker, monkeypatch
):
    from types import SimpleNamespace

    from fastmcp.server.auth import jwt_issuer
    from fastmcp.server.auth.oauth_proxy import proxy as oauth_proxy

    build, upstream, _ = personal_app
    app, oauth, _, resources = build()
    ticking = [2000000000]
    clock = SimpleNamespace(time=lambda: ticking[0])
    monkeypatch.setattr(jwt_issuer, "time", clock)
    monkeypatch.setattr(oauth_proxy, "time", clock)
    async with browser(app) as client:
        client_id = await register(client, "discord")
        tokens = await login(client, "discord", client_id, D19)
    ticking[0] += 3600
    upstream.discord_verified = False
    upstream.guilds[0]["name"] = "Renamed"
    upstream.guilds.pop(0)
    access = tokens["access_token"]
    provider = oauth["discord"]._providers[D19].proxy
    identity = await oauth["discord"].authenticate(resources[D19], access)
    assert identity.tenant.workspace_name == "Workspace 19"
    assert upstream.refresh_calls == 1
    payload = provider.jwt_issuer.verify_token(access)
    assert payload["upstream_claims"] == CLAIMS and payload["aud"] == D19
    await change_identity(committing_sessionmaker, "nonmember")
    response = await oauth["discord"].authenticate(resources[D19], access)
    assert response.status_code == 403


async def test_personal_assembly_rejects_duplicate_and_contradictory_resources(
    personal_app,
    platform_http,
    committing_sessionmaker,
    oauth_storage,
):
    from dataclasses import replace

    from daimon.adapters.mcp.hub.app import build_personal_oauth

    build, _, settings = personal_app
    _, _, ordinary, resources = build()
    resource = resources[D19]
    _, http = platform_http
    for supplied, message in (
        ((resource, resource), "duplicate personal resource"),
        ((replace(resource, server="archive"),), "invalid personal resource"),
    ):
        with pytest.raises(ValueError, match=message):
            build_personal_oauth(
                settings=settings,
                sessionmaker=committing_sessionmaker,
                hub_kv=oauth_storage,
                signing_key=SIGNING,
                app_root_url=ROOT,
                platform="discord",
                ordinary=ordinary["discord"],
                http_client=http,
                resources=supplied,
            )


@pytest.mark.parametrize("field", ["team", "authed_user"])
async def test_personal_slack_exchange_requires_both_lifted_ids(personal_app, field):
    build, upstream, _ = personal_app
    upstream.slack_grant = {
        **SLACK_GRANT,
        field: {name: value for name, value in SLACK_GRANT[field].items() if name != "id"},
    }
    app, _, _, _ = build()
    async with browser(app) as client:
        client_id = await register(client, "slack")
        code = await issue_code(client, "slack", client_id, S19)
        response = await grant(client, "slack", client_id, code=code, resources=(S19,))
    assert response.status_code == 400
    assert response.json() == INVALID_GRANT


async def test_concurrent_personal_refresh_keeps_identity_local_and_restores_it_on_cancel(
    personal_app,
    committing_sessionmaker,
):
    import asyncio

    from daimon.adapters.mcp.hub.personal import previous_refresh_identity, refresh_personal
    from daimon.core.stores.tenants import get_tenant
    from mcp.shared.auth import OAuthToken

    build, upstream, _ = personal_app
    async with committing_sessionmaker.begin() as session:
        tenant = await get_tenant(session, TENANT)
        await make_platform_principal(session, tenant=tenant, platform="discord", external_id="72")
    app, oauth, _, _ = build()
    proxy = oauth["discord"]._providers[D19].proxy
    async with browser(app) as client:
        client_id = await register(client, "discord")
        first = await login(client, "discord", client_id, D19)
        upstream.discord_user = "72"
        second = await login(client, "discord", client_id, D19)
    registered = await proxy.get_client(client_id)
    active = [asyncio.Event(), asyncio.Event()]
    release = [asyncio.Event(), asyncio.Event()]
    completed = []

    async def run(index, signed):
        refresh = await proxy.load_refresh_token(registered, signed)

        async def exchange(client, refresh, scopes):
            active[index].set()
            await release[index].wait()
            identity = previous_refresh_identity()
            completed.append(identity.platform_user_id)
            return OAuthToken(access_token="example", token_type="Bearer")

        try:
            return await refresh_personal(
                proxy, proxy.personal_binding, registered, refresh, [], exchange
            )
        finally:
            assert previous_refresh_identity() is None

    async with asyncio.TaskGroup() as group:
        first_task = group.create_task(run(0, first["refresh_token"]))
        second_task = group.create_task(run(1, second["refresh_token"]))
        await active[0].wait()
        await active[1].wait()
        release[1].set()
        await second_task
        release[0].set()
        await first_task
    assert completed == ["72", "71"]
    active[0].clear()
    release[0].clear()
    async with asyncio.TaskGroup() as group:
        cancelled = group.create_task(run(0, first["refresh_token"]))
        await active[0].wait()
        cancelled.cancel()
    assert cancelled.cancelled()
    async with browser(app) as client:
        assert (await login(client, "discord", client_id, D19))["access_token"]


async def test_personal_token_router_preserves_cors_and_request_format(personal_app):
    build, _, _ = personal_app
    app, _, ordinary, _ = build()
    ordinary_app = Starlette(
        routes=[Mount("/discord", routes=ordinary["discord"].get_routes(mcp_path="/mcp"))]
    )
    url = "/base/discord/token"
    origin = {"Origin": "https://client.example.test"}
    async with browser(app) as client, browser(ordinary_app) as stock:
        preflight = {
            **origin,
            "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "MCP-Protocol-Version",
        }
        passed = await client.options(url, headers=preflight)
        expected = await stock.options(url, headers=preflight)
        assert passed.status_code == expected.status_code == 200
        assert (
            passed.headers["access-control-allow-origin"]
            == expected.headers["access-control-allow-origin"]
        )
        malformed = await client.post(url, json={"resource": D19}, params={"resource": D19})
        expected = await stock.post(url, json={"resource": D19}, params={"resource": D19})
        assert (malformed.status_code, malformed.json()) == (expected.status_code, expected.json())
        rejected = await client.post(url, data={"resource": ""}, headers=origin)
        assert rejected.status_code == 400
        assert rejected.json() == INVALID_TARGET
        assert rejected.headers["access-control-allow-origin"] == "*"
        client_id = await register(client, "discord")
        form = {
            "client_id": "unregistered-client",
            "grant_type": "authorization_code",
            "code": "unavailable-code",
            "redirect_uri": REDIRECT,
            "code_verifier": PROOF,
            "resource": D19,
        }
        unknown = await client.post(url, data=form, headers=origin)
        assert unknown.status_code == 401
        assert unknown.json() == {
            "error": "invalid_client",
            "error_description": "Invalid client_id",
        }
        refused = await client.post(url, data={**form, "client_id": client_id}, headers=origin)
        assert refused.status_code == 400
        assert refused.json() == INVALID_CODE
        assert refused.headers["cache-control"] == "no-store"
        assert refused.headers["pragma"] == "no-cache"
        assert refused.headers["access-control-allow-origin"] == "*"
        ordinary_code = await issue_code(client, "discord", client_id)
        wrong_proof = await grant(client, "discord", client_id, code=ordinary_code, proof="wrong")
        assert wrong_proof.status_code == 401
        assert wrong_proof.json() == INVALID_VERIFIER
        started = await client.post("/base/discord/authorize", data=authorization(client_id, D19))
        assert started.status_code == 302 and "/consent?" in started.headers["location"]


async def test_personal_token_router_reports_its_own_storage_failures_only(
    personal_app,
    monkeypatch,
):
    from sqlalchemy.exc import OperationalError

    build, _, _ = personal_app
    app, oauth, ordinary, _ = build()
    async with browser(app) as client:
        client_id = await register(client, "discord")
        code = await issue_code(client, "discord", client_id, D19)

        async def unavailable(*args, **kwargs):
            raise OperationalError("private query", {}, RuntimeError("private error"))

        monkeypatch.setattr(ordinary["discord"], "load_authorization_code", unavailable)
        monkeypatch.setattr(
            oauth["discord"]._providers[D19].proxy, "load_authorization_code", unavailable
        )
        personal = await grant(client, "discord", client_id, code=code, resources=(D19,))
        assert personal.status_code == 503
        assert personal.text == "Daimon can’t check your access right now. Try again later."
        with pytest.raises(OperationalError):
            await grant(client, "discord", client_id, code=code, resources=(DO,))
