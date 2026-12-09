"""The declarations the change runner takes, against the tools the server registers: none is
refused as needing approval, since nobody can be asked to approve yet."""

from __future__ import annotations

from daimon.adapters.mcp.hub.app import build_hub_app
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.changes import DECLARED, REFUSED_NEEDS_YES, decide
from daimon.core.scope import DeploymentDefault
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from mux.testing.drivers.anthropic.ma import build_stub_anthropic
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .harness import fully_configured_settings


async def test_every_declaration_is_a_registered_tools_and_none_needs_approval() -> None:
    """With the server and the hub built with every settings group set, every declaration in
    `DECLARED` names a tool one of them registers, and `decide` refuses none of them as
    needing approval. It reads declarations only: it does not follow a registered tool's call,
    so a tool that changed something without the change runner would not be seen here."""
    sessions = async_sessionmaker[AsyncSession]()
    settings = fully_configured_settings()
    auth = StaticTokenVerifier(tokens={})
    server = create_mcp_app(
        settings=settings, sessionmaker=sessions, auth=auth, anthropic=build_stub_anthropic()
    ).state.mcp
    hub = build_hub_app(
        platform="discord",
        runtime=McpRuntime(
            session_factory=sessions,
            client=build_stub_anthropic(),
            settings=settings,
            deployment_default=DeploymentDefault(environment_name=None),
        ),
        auth=auth,
        billing_config=None,
    )
    registered = {
        tool.name for mcp in (server, hub) for tool in await mcp.local_provider.list_tools()
    }
    declared = DECLARED.by_name()
    assert declared.keys() & registered, "no registered tool has a declaration to check"
    unregistered = sorted(declared.keys() - registered)
    assert not unregistered, f"declared for no registered tool, so unchecked: {unregistered}"
    refused = sorted(
        name for name in registered & declared.keys()
        if decide(declared[name]).words == REFUSED_NEEDS_YES
    )  # fmt: skip
    assert not refused, f"refused as needing approval, which nobody can give yet: {refused}"
