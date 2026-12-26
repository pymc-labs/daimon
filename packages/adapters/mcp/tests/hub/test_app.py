"""Hub apps mount beside /mcp, expose only hub tools, and stay absent when unconfigured."""

from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from functools import partial
from typing import Any, Literal

import httpx
import pytest
from cryptography.fernet import Fernet, MultiFernet
from daimon.adapters.mcp.company_data_changes import ChangeDesk
from daimon.adapters.mcp.file_access import FileDesk
from daimon.adapters.mcp.hub.app import build_hub_app, mount_hub_apps
from daimon.adapters.mcp.hub.claims import encode_hub_claims
from daimon.adapters.mcp.personal_decision import decide_personal
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.server import create_mcp_app
from daimon.adapters.mcp.tool_titles import HUB_ONLY_TOOL_TITLES
from daimon.adapters.mcp.tools._hub_budget import StampArrival
from daimon.core.config import (
    AnthropicSettings,
    ArtifactPagesSettings,
    DatabaseSettings,
    HubSettings,
    McpSettings,
    Settings,
)
from daimon.core.defaults.loader import DeploymentDefault
from daimon.core.discord_admission import DiscordAdmission
from daimon.core.errors import BootstrapError
from daimon.core.hub_identity import HubTenant
from daimon.core.mcp_identity import IdentitySigner, generate_signing_key
from daimon.core.tool_titles import DAIMON_TOOL_TITLES, TITLE_MAX_CHARS
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.routing import Mount

_HUB_TOOLS = {
    "list_daimons",
    "describe_daimon",
    "ask",
    "start_turn",
    "continue_turn",
    "await_turn",
    "get_session",
    "list_events",
    "list_my_sessions",
    "artifact_upload_url",
    "artifact_publish",
    "artifact_list",
    "artifact_source",
    "artifact_db_query",
    "artifact_db_write",
    "artifact_delete",
    "artifact_transfer",
}


def _settings(
    hub: HubSettings | None = None, *, public_url: str | None = "https://t.example.com/mcp"
) -> Settings:
    return Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
        mcp=McpSettings(
            public_url=HttpUrl(public_url) if public_url is not None else None,
            jwt_secret=SecretStr("x" * 32),
        ),
        hub=hub or HubSettings(),
    )


def _discord_hub(*, signing_key: str | None = None) -> HubSettings:
    return HubSettings(
        discord_client_id="id",
        discord_client_secret=SecretStr("s"),
        jwt_signing_key=SecretStr(signing_key) if signing_key is not None else None,
    )


def _runtime(sessionmaker: Any, settings: Settings | None = None) -> McpRuntime:
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response([]))
    return McpRuntime(
        session_factory=sessionmaker,
        client=build_fake_anthropic(router.dispatch),
        settings=settings or _settings(),
        deployment_default=DeploymentDefault(environment_name=None),
    )


def inspection_desks(runtime: McpRuntime) -> tuple[ChangeDesk, FileDesk]:
    sessions, settings = runtime.session_factory, runtime.settings
    signer = IdentitySigner(generate_signing_key(), door_names=frozenset())
    decide = partial(
        decide_personal,
        sessions,
        settings=settings,
        discord=DiscordAdmission(settings, sessions),
        client=runtime.client,
        deployment=runtime.deployment_default,
    )

    async def allowed(*_: object) -> str | None:
        raise AssertionError("listing tools asks for no permission")

    desk = ChangeDesk(sessions, settings=settings, signer=signer, decide=decide, allowed=allowed)
    files = FileDesk(sessions, settings=settings, signer=signer, decide=decide, changes=desk)
    return desk, files


@asynccontextmanager
async def _lifespan(app: Starlette):
    async with app.router.lifespan_context(app):
        yield


async def _tool_records(app: Starlette, path: str, token: str) -> list[dict[str, Any]]:
    async with (
        _lifespan(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c,
    ):
        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/json, text/event-stream",
            "Content-Type": "application/json",
        }
        init = await c.post(
            path,
            headers=headers,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": {"name": "t", "version": "0"},
                },
            },
        )
        assert init.status_code == 200, init.text
        assert "mcp-session-id" not in init.headers, (
            f"hub app must be stateless, got session {init.headers['mcp-session-id']!r}"
        )
        resp = await c.post(
            path,
            headers=headers,
            json={"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
        )
        assert resp.headers["content-type"].startswith("application/json"), (
            f"expected JSON response, got {resp.headers['content-type']!r}"
        )
        return list(resp.json()["result"]["tools"])


async def _tools_list(app: Starlette, path: str, token: str) -> set[str]:
    return {t["name"] for t in await _tool_records(app, path, token)}


@pytest.mark.parametrize("listed", [True, False])
async def test_hub_app_lists_exactly_the_hub_tools(
    sessionmaker: async_sessionmaker[AsyncSession], listed: bool
) -> None:
    """Without a workspace that has artifacts, the page tools are not listed."""
    tenant = HubTenant(
        tenant_id=uuid.uuid4(), account_id=uuid.uuid4(), workspace_id="g1", workspace_name="PyMC"
    )
    claims = encode_hub_claims(platform="discord", platform_user_id="u1", tenants=[tenant])
    auth = StaticTokenVerifier(
        tokens={"tok": {"sub": "u1", "client_id": "c", "upstream_claims": claims}}
    )
    pages = ArtifactPagesSettings(workspaces=(tenant.tenant_id if listed else uuid.uuid4(),))
    settings = _settings().model_copy(update={"artifact_pages": pages})
    mcp = build_hub_app(
        platform="discord", runtime=_runtime(sessionmaker, settings), auth=auth, billing_config=None
    )

    names = await _tools_list(
        mcp.http_app(path="/mcp", stateless_http=True, json_response=True), "/mcp", "tok"
    )

    expected = _HUB_TOOLS if listed else {n for n in _HUB_TOOLS if not n.startswith("artifact_")}
    assert names == expected, f"hub surface drifted: {sorted(names)}"


@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_every_hub_tool_has_annotations(
    sessionmaker: async_sessionmaker[AsyncSession], platform: Literal["discord", "slack"]
) -> None:
    runtime = _runtime(sessionmaker)
    desk, files = inspection_desks(runtime)
    mcp = build_hub_app(
        platform=platform,
        runtime=runtime,
        auth=StaticTokenVerifier(tokens={}),
        billing_config=None,
        desk=desk,
        files=files,
    )
    tools = await mcp.local_provider.list_tools()
    confirms = {"confirm_change", "confirm_sensitive_change", "allow_document_edits"}
    expected = _HUB_TOOLS
    if platform == "discord":
        expected = expected | confirms | {"check_change", "stop_document_edits"}
    assert {tool.name for tool in tools} == expected

    groups: dict[tuple[bool, bool, bool, bool], set[str]] = {}
    for tool in tools:
        hints = tool.annotations
        assert hints is not None, tool.name
        read = hints.read_only_hint
        destroy = hints.destructive_hint
        repeat = hints.idempotent_hint
        outside = hints.open_world_hint
        assert isinstance(read, bool) and isinstance(destroy, bool), tool.name
        assert isinstance(repeat, bool) and isinstance(outside, bool), tool.name
        groups.setdefault((read, destroy, repeat, outside), set()).add(tool.name)

    expected_groups = {
        (True, False, True, False): {
            "list_daimons",
            "describe_daimon",
            "get_session",
            "list_events",
            "list_my_sessions",
            "artifact_list",
            "artifact_source",
            "artifact_db_query",
        },
        (False, False, True, False): {"await_turn"},
        (False, False, False, True): {"ask", "start_turn", "continue_turn", "artifact_upload_url"},
        (False, True, False, True): {
            "artifact_publish",
            "artifact_db_write",
            "artifact_delete",
            "artifact_transfer",
        },
    }
    if platform == "discord":
        expected_groups[(False, True, True, True)] = confirms
        expected_groups[(True, False, True, False)].add("check_change")
        expected_groups[(False, False, True, False)].add("stop_document_edits")
    assert groups == expected_groups


async def test_unconfigured_hub_mounts_nothing(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    app = create_mcp_app(
        settings=_settings(),
        sessionmaker=sessionmaker,
        auth=StaticTokenVerifier(tokens={}),
        anthropic=_runtime(sessionmaker).client,
    )
    paths = {getattr(r, "path", None) for r in app.router.routes}
    assert "/slack" not in paths and "/discord" not in paths, f"got {paths!r}"


async def test_mount_hub_apps_requires_a_signing_key(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    app = Starlette()
    with pytest.raises(BootstrapError, match="DAIMON_HUB__JWT_SIGNING_KEY"):
        mount_hub_apps(
            app,
            settings=_settings(_discord_hub()),
            runtime=_runtime(sessionmaker),
            sessionmaker=sessionmaker,
            billing_config=None,
            fernet=None,
        )


async def test_mount_hub_apps_requires_crypto_keys(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    hub = _discord_hub(signing_key=Fernet.generate_key().decode())
    app = Starlette()
    with pytest.raises(BootstrapError, match="DAIMON_CRYPTO__KEYS"):
        mount_hub_apps(
            app,
            settings=_settings(hub),
            runtime=_runtime(sessionmaker),
            sessionmaker=sessionmaker,
            billing_config=None,
            fernet=None,
        )


async def test_mount_hub_apps_requires_a_public_url(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    key = Fernet.generate_key()
    hub = _discord_hub(signing_key=key.decode())
    app = Starlette()
    with pytest.raises(BootstrapError, match="DAIMON_HUB__PUBLIC_URL or DAIMON_MCP__PUBLIC_URL"):
        mount_hub_apps(
            app,
            settings=_settings(hub, public_url=None),
            runtime=_runtime(sessionmaker),
            sessionmaker=sessionmaker,
            billing_config=None,
            fernet=MultiFernet([Fernet(key)]),
        )


async def test_mount_hub_apps_adds_mount_and_root_well_known_routes(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    key = Fernet.generate_key()
    hub = _discord_hub(signing_key=key.decode())
    app = Starlette()
    mounted = mount_hub_apps(
        app,
        settings=_settings(hub),
        runtime=_runtime(sessionmaker),
        sessionmaker=sessionmaker,
        billing_config=None,
        fernet=MultiFernet([Fernet(key)]),
    )

    assert mounted == ["discord"], f"got {mounted!r}"
    paths = {getattr(r, "path", None) for r in app.router.routes}
    route = next(r for r in app.router.routes if isinstance(r, Mount) and r.path == "/discord")
    assert isinstance(route.app, StampArrival)
    assert "/.well-known/oauth-authorization-server/discord" in paths, (
        f"path-aware discovery route missing: {paths!r}"
    )
    assert "/.well-known/oauth-protected-resource/discord/mcp" in paths, (
        f"resource metadata route missing: {paths!r}"
    )
    assert "/.well-known/openid-configuration" not in paths, (
        "the root address must not name one platform's login"
    )


async def test_hub_public_url_sets_the_login_issuer_apart_from_mcp_public_url(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    key = Fernet.generate_key()
    hub = _discord_hub(signing_key=key.decode())
    hub.slack_client_id = "application-1"
    hub.slack_client_secret = SecretStr("application-secret")
    hub.public_url = HttpUrl("https://login.example.com")
    app = Starlette()
    mount_hub_apps(
        app,
        settings=_settings(hub),
        runtime=_runtime(sessionmaker),
        sessionmaker=sessionmaker,
        billing_config=None,
        fernet=MultiFernet([Fernet(key)]),
    )

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        auth = await c.get("/.well-known/oauth-authorization-server/discord")
        resource = await c.get("/.well-known/oauth-protected-resource/discord/mcp")
        slack_auth = await c.get("/.well-known/oauth-authorization-server/slack")
        slack_resource = await c.get("/.well-known/oauth-protected-resource/slack/mcp")
        for platform, workspace in (("discord", "19"), ("slack", "T19")):
            personal_path = f"/{platform}/mcp-identity/{workspace}/records"
            assert (
                await c.get(f"/.well-known/oauth-protected-resource{personal_path}")
            ).status_code == 404
            assert (await c.post(personal_path, json={})).status_code == 404

    assert slack_auth.json()["issuer"] == "https://login.example.com/slack"
    assert slack_resource.json()["resource"] == "https://login.example.com/slack/mcp"
    assert auth.json()["issuer"] == "https://login.example.com/discord", auth.text
    assert resource.json()["resource"] == "https://login.example.com/discord/mcp", resource.text


@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_every_hub_tool_carries_the_title_daimon_gives_it(
    sessionmaker: async_sessionmaker[AsyncSession], platform: Literal["discord", "slack"]
) -> None:
    """FastMCP 4 invents a title for a tool without one ("List Daimons"); ours are read first."""
    tenant = HubTenant(
        tenant_id=uuid.uuid4(), account_id=uuid.uuid4(), workspace_id="g1", workspace_name="PyMC"
    )
    claims = encode_hub_claims(platform=platform, platform_user_id="u1", tenants=[tenant])
    auth = StaticTokenVerifier(
        tokens={"tok": {"sub": "u1", "client_id": "c", "upstream_claims": claims}}
    )
    runtime = _runtime(sessionmaker)
    desk, files = inspection_desks(runtime)
    mcp = build_hub_app(
        platform=platform, runtime=runtime, auth=auth, billing_config=None, desk=desk, files=files
    )
    listed = await _tool_records(
        mcp.http_app(path="/mcp", stateless_http=True, json_response=True), "/mcp", "tok"
    )
    assert listed
    ours = {**DAIMON_TOOL_TITLES, **HUB_ONLY_TOOL_TITLES}
    assert {t["name"]: t.get("title") for t in listed} == {
        t["name"]: ours[t["name"]] for t in listed
    }
    assert all(len(title) <= TITLE_MAX_CHARS for title in HUB_ONLY_TOOL_TITLES.values())
    assert HUB_ONLY_TOOL_TITLES.keys().isdisjoint(DAIMON_TOOL_TITLES)
