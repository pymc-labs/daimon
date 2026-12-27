"""A person's own coding tool, signed in to Daimon as them."""

from __future__ import annotations

from daimon.core.config import Settings


def hub_address(settings: Settings, platform: str) -> str | None:
    """The address a person adds to their coding tool to reach their connections: the hub's
    login mount for their chat platform. None where that mount is not set up."""
    hub = settings.hub
    configured = {"discord": hub.discord_configured, "slack": hub.slack_configured}
    root = str(hub.public_url).rstrip("/") if hub.public_url else settings.mcp.app_root_url
    return f"{root}/{platform}/mcp" if configured.get(platform) and root else None


__all__ = ["hub_address"]
