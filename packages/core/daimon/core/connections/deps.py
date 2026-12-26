"""The one place the deps for using and changing connections are made, so every adapter gets the
same ones."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

from anthropic import AsyncAnthropic
from cryptography.fernet import MultiFernet
from daimon.core.config import Settings
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.model import Deps
from daimon.core.connections.upstream import Sender, UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _now() -> datetime:
    return datetime.now(UTC)


def hub_address(settings: Settings, platform: str) -> str | None:
    """The address a person adds to their coding tool to reach their connections: the hub's
    login mount for their chat platform. None where that mount is not set up."""
    hub = settings.hub
    configured = {"discord": hub.discord_configured, "slack": hub.slack_configured}
    root = str(hub.public_url).rstrip("/") if hub.public_url else settings.mcp.app_root_url
    return f"{root}/{platform}/mcp" if configured.get(platform) and root else None


def build(
    *,
    sessions: async_sessionmaker[AsyncSession],
    client: AsyncAnthropic,
    fernet: MultiFernet | None,
    settings: Settings,
    clock: Callable[[], datetime] = _now,
    sender: Sender | None = None,
) -> CallDeps:
    """Deps for one process. Make it once: its listing cache is shared by every request.
    Without a `fernet` only connections that keep no key or sign-in work. Sign-in links use the
    MCP server's own root (`app_root_url`, None where none is set). Only the MCP service has a
    `sender`."""
    mcp = settings.mcp
    return CallDeps(
        upstream=UpstreamDeps(
            sessions=sessions,
            fernet=fernet,
            identity=settings.mcp_identity,
            clock=clock,
            sender=sender,
        ),
        settings=settings,
        tools=ToolsCache(),
        app_root_url=mcp.app_root_url,
        changes=Deps(
            sessions=sessions,
            client=client,
            fernet=fernet,
            identity=settings.mcp_identity,
            public_url=None if mcp.public_url is None else str(mcp.public_url),
            clock=clock,
        ),
    )


__all__ = ["build", "hub_address"]
