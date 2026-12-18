"""The one place the deps for using and changing connections are made, so every adapter gets the
same ones and the stand-in for the personal route is swapped here and nowhere else."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

from anthropic import AsyncAnthropic
from cryptography.fernet import MultiFernet
from daimon.core.config import Settings
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.model import Deps
from daimon.core.connections.personal_route import NotYetRoute
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _now() -> datetime:
    return datetime.now(UTC)


def hub_address(settings: Settings) -> str | None:
    """The address a person adds to their coding tool to reach their connections: the hub's
    Discord login mount. None where that mount is not set up."""
    hub = settings.hub
    root = str(hub.public_url).rstrip("/") if hub.public_url else settings.mcp.app_root_url
    return f"{root}/discord/mcp" if hub.discord_configured and root else None


def build(
    *,
    sessions: async_sessionmaker[AsyncSession],
    client: AsyncAnthropic,
    fernet: MultiFernet,
    settings: Settings,
    clock: Callable[[], datetime] = _now,
) -> CallDeps:
    """Deps for one process. Make it once: its listing cache is shared by every request.
    Sign-in links use the MCP server's own root (`app_root_url`, None where none is set)."""
    mcp, route = settings.mcp, NotYetRoute()
    return CallDeps(
        upstream=UpstreamDeps(
            sessions=sessions,
            fernet=fernet,
            identity=settings.mcp_identity,
            route=route,
            clock=clock,
        ),
        tools=ToolsCache(),
        app_root_url=mcp.app_root_url,
        changes=Deps(
            sessions=sessions,
            client=client,
            fernet=fernet,
            identity=settings.mcp_identity,
            public_url=None if mcp.public_url is None else str(mcp.public_url),
            clock=clock,
            door_ready=route.ready,
        ),
        hub_address=hub_address(settings),
    )


__all__ = ["build", "hub_address"]
