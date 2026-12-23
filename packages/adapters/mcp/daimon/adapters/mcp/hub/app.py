"""Assemble and mount the per-platform hub apps.

Each platform gets its own ``FastMCP`` with its own OAuth proxy as ``auth``,
so a Slack login token is never evaluated by the Discord proxy and vice versa.
Both share the runtime with the JWT-verified app at ``/mcp``.

Mounting is more than ``Mount()``: Starlette does not run a sub-app's
lifespan, and RFC 8414 discovery for ``https://host/discord/mcp`` is fetched
from ``https://host/.well-known/oauth-authorization-server/discord``, at the
origin root. ``mount_hub_apps`` therefore chains the sub-app lifespans into the
parent's and re-roots each provider's well-known routes on the parent.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from contextlib import AsyncExitStack, asynccontextmanager
from typing import Any

import httpx
import structlog
from cryptography.fernet import MultiFernet
from daimon.adapters.mcp.connection_tools import HUB_INSTRUCTION
from daimon.adapters.mcp.hub.company import CompanyData
from daimon.adapters.mcp.hub.connections import ConnectionsHub, register_hub_connections
from daimon.adapters.mcp.hub.discord_provider import DaimonDiscordProvider
from daimon.adapters.mcp.hub.identity import HUB_AUTH_STATE_KEY, HubIdentity, HubIdentityMiddleware
from daimon.adapters.mcp.hub.personal import (
    BindableHubOAuthProxy,
    HubPlatform,
    PersonalBinding,
    PersonalOAuth,
    PersonalProvider,
    PersonalResource,
    Sessions,
    configured_root,
    personal_resource,
)
from daimon.adapters.mcp.hub.slack_provider import SlackHubProvider
from daimon.adapters.mcp.hub.storage import asyncpg_dsn, build_hub_kv_base, hub_kv_for
from daimon.adapters.mcp.middleware.ma_errors import MaErrorMiddleware
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.hub import register_hub_tools
from daimon.core.billing import BillingConfig
from daimon.core.capability_tools import CAPABILITY_TOOLS
from daimon.core.config import Settings
from daimon.core.connections.calls import CallDeps
from daimon.core.errors import BootstrapError
from daimon.core.features.deployment import in_workspace
from daimon.core.features.registry import FEATURES
from daimon.core.stores.domain import Platform
from daimon_door import digest
from fastmcp import FastMCP
from fastmcp.server.auth.auth import AuthProvider
from fastmcp.server.auth.oauth_proxy import OAuthProxy
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools.base import Tool
from key_value.aio.protocols import AsyncKeyValue
from key_value.aio.wrappers.prefix_collections import PrefixCollectionsWrapper
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.routing import Mount

import mcp.types as mt

log = structlog.get_logger(__name__)

HUB_MCP_PATH = "/mcp"


class HubPagesMiddleware(Middleware):
    """Lists the page tools only to a caller with a workspace that has artifacts; a call
    elsewhere is refused by `hub_call`."""

    def __init__(self, runtime: McpRuntime) -> None:
        self._runtime = runtime

    async def on_list_tools(
        self,
        context: MiddlewareContext[mt.ListToolsRequest],
        call_next: CallNext[mt.ListToolsRequest, Sequence[Tool]],
    ) -> Sequence[Tool]:
        tools = await call_next(context)
        ctx = context.fastmcp_context
        hub = await ctx.get_state(HUB_AUTH_STATE_KEY) if ctx is not None else None
        spec, settings = FEATURES["artifacts"], self._runtime.settings
        if isinstance(hub, HubIdentity) and not any(
            in_workspace(spec, settings, t.tenant_id) for t in hub.tenants
        ):
            return [t for t in tools if t.name not in CAPABILITY_TOOLS["artifacts"]]
        return tools


def build_hub_app(
    *,
    platform: Platform,
    runtime: McpRuntime,
    auth: AuthProvider,
    billing_config: BillingConfig | None,
    connections: CallDeps | None = None,
    company: CompanyData | None = None,
) -> FastMCP:
    instructions = (
        "Every daimon reachable here belongs to a chat space. "
        "Call list_daimons first; the tools that talk to a daimon take a daimon_id from that list."
    )
    if connections is not None:
        instructions += f" {HUB_INSTRUCTION}"
    mcp = FastMCP(name=f"daimon-{platform}", auth=auth, instructions=instructions)
    mcp.add_middleware(HubIdentityMiddleware(platform))
    mcp.add_middleware(HubPagesMiddleware(runtime))
    mcp.add_middleware(MaErrorMiddleware())
    register_hub_tools(mcp, runtime, billing_config=billing_config)
    if connections is not None:
        register_hub_connections(mcp, ConnectionsHub(runtime, connections, company))
    return mcp


def _platform_provider(
    *,
    settings: Settings,
    sessionmaker: Sessions,
    storage: AsyncKeyValue,
    signing_key: bytes,
    app_root_url: str,
    platform: HubPlatform,
    http_client: httpx.AsyncClient | None = None,
) -> BindableHubOAuthProxy:
    hub = settings.hub
    if platform == "slack":
        provider_type = SlackHubProvider
        client_id, secret = hub.slack_client_id, hub.slack_client_secret
    else:
        provider_type = DaimonDiscordProvider
        client_id, secret = hub.discord_client_id, hub.discord_client_secret
    if client_id is None or secret is None:
        raise RuntimeError("personal OAuth assembly mismatch")
    return provider_type(
        client_id=client_id,
        client_secret=secret.get_secret_value(),
        base_url=f"{app_root_url}/{platform}",
        session_factory=sessionmaker,
        client_storage=storage,
        jwt_signing_key=signing_key,
        allowed_client_redirect_uris=hub.allowed_client_redirect_uris,
        http_client=http_client,
    )


def _providers(
    *,
    settings: Settings,
    sessionmaker: Sessions,
    hub_kv: AsyncKeyValue,
    signing_key: bytes,
    app_root_url: str,
) -> list[tuple[Platform, AuthProvider]]:
    configured: tuple[tuple[HubPlatform, bool], ...] = (
        ("slack", settings.hub.slack_configured),
        ("discord", settings.hub.discord_configured),
    )
    return [
        (
            platform,
            _platform_provider(
                settings=settings,
                sessionmaker=sessionmaker,
                storage=hub_kv_for(hub_kv, platform=platform),
                signing_key=signing_key,
                app_root_url=app_root_url,
                platform=platform,
            ),
        )
        for platform, enabled in configured
        if enabled
    ]


def build_personal_oauth(
    *,
    settings: Settings,
    sessionmaker: Sessions,
    hub_kv: AsyncKeyValue,
    signing_key: bytes,
    app_root_url: str,
    platform: HubPlatform,
    ordinary: OAuthProxy,
    http_client: httpx.AsyncClient,
    resources: Sequence[PersonalResource],
) -> PersonalOAuth:
    root = configured_root(app_root_url, platform)
    ordinary.get_routes(mcp_path=HUB_MCP_PATH)
    if (
        ordinary.jwt_issuer.issuer != f"{root}/{platform}"
        or ordinary.jwt_issuer.audience != f"{root}/{platform}{HUB_MCP_PATH}"
    ):
        raise RuntimeError("personal OAuth assembly mismatch")

    seen: set[str] = set()
    for resource in resources:
        if resource != personal_resource(root, platform, resource.workspace_id, resource.server):
            raise ValueError("invalid personal resource")
        if resource.url in seen:
            raise ValueError("duplicate personal resource")
        seen.add(resource.url)

    providers: list[PersonalProvider] = []
    for resource in resources:
        storage = PrefixCollectionsWrapper(
            hub_kv_for(hub_kv, platform=platform), prefix=digest(resource.url)
        )
        proxy = _platform_provider(
            settings=settings,
            sessionmaker=sessionmaker,
            storage=storage,
            signing_key=signing_key,
            app_root_url=root,
            platform=platform,
            http_client=http_client,
        )
        proxy.bind_personal(PersonalBinding(resource, ordinary, sessionmaker))
        routes = proxy.get_routes(mcp_path=resource.mcp_path)
        discovery = proxy.get_well_known_routes(mcp_path=resource.mcp_path)
        if (
            proxy.jwt_issuer.audience != resource.url
            or proxy.jwt_issuer.issuer != ordinary.jwt_issuer.issuer
        ):
            raise RuntimeError("personal OAuth assembly mismatch")
        routes = [route for route in routes if not route.path.startswith("/.well-known/")]
        routes.extend(
            route
            for route in discovery
            if route.path.startswith("/.well-known/oauth-protected-resource")
        )
        providers.append(PersonalProvider(resource, proxy, storage, tuple(routes)))
    return PersonalOAuth(platform=platform, ordinary=ordinary, providers=providers)


def mount_hub_apps(
    app: Starlette,
    *,
    settings: Settings,
    runtime: McpRuntime,
    sessionmaker: async_sessionmaker[AsyncSession],
    billing_config: BillingConfig | None,
    fernet: MultiFernet | None,
) -> list[str]:
    """Mount configured hub apps on ``app``. Returns the platforms mounted."""
    hub = settings.hub
    if not (hub.slack_configured or hub.discord_configured):
        return []
    if hub.jwt_signing_key is None:
        raise BootstrapError(
            "DAIMON_HUB__JWT_SIGNING_KEY is required when a hub mount is configured"
        )
    if fernet is None:
        raise BootstrapError("DAIMON_CRYPTO__KEYS is required when a hub mount is configured")
    app_root_url = (
        str(hub.public_url).rstrip("/") if hub.public_url is not None else settings.mcp.app_root_url
    )
    if app_root_url is None:
        raise BootstrapError(
            "DAIMON_HUB__PUBLIC_URL or DAIMON_MCP__PUBLIC_URL is required when a hub mount "
            "is configured"
        )

    signing_key = hub.jwt_signing_key.get_secret_value().encode()
    kv_store, hub_kv = build_hub_kv_base(
        database_url=asyncpg_dsn(str(settings.database.url)), fernet=fernet
    )
    # The receiver's own decision, bound where its relay is built; absent where none is set up.
    decide, signer = getattr(app.state, "decide_personal", None), runtime.identity_signer
    company = CompanyData(runtime, decide, signer) if decide and signer else None
    sub_apps: list[Starlette] = []
    mounted: list[str] = []
    for platform, provider in _providers(
        settings=settings,
        sessionmaker=sessionmaker,
        hub_kv=hub_kv,
        signing_key=signing_key,
        app_root_url=app_root_url,
    ):
        mcp = build_hub_app(
            platform=platform,
            runtime=runtime,
            auth=provider,
            billing_config=billing_config,
            # Connections are on the Discord hub only.
            connections=runtime.connections if platform == "discord" else None,
            company=company if platform == "discord" else None,
        )
        sub_app = mcp.http_app(path=HUB_MCP_PATH, stateless_http=True, json_response=True)
        for route in provider.get_well_known_routes(mcp_path=HUB_MCP_PATH):
            app.router.routes.append(route)
        app.router.routes.append(Mount(f"/{platform}", app=sub_app))
        sub_apps.append(sub_app)
        mounted.append(platform)
        log.info(
            "hub.mounted", platform=platform, endpoint=f"{app_root_url}/{platform}{HUB_MCP_PATH}"
        )

    parent_lifespan = app.router.lifespan_context

    @asynccontextmanager
    async def chained(a: Starlette) -> AsyncIterator[Any]:
        async with AsyncExitStack() as stack:
            state = await stack.enter_async_context(parent_lifespan(a))
            await stack.enter_async_context(kv_store)
            for sub in sub_apps:
                await stack.enter_async_context(sub.router.lifespan_context(sub))
            yield state

    app.router.lifespan_context = chained
    return mounted
