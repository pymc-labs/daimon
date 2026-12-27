"""Which servers an agent's own definition may hold: the one rule every writer of one asks."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Final

from daimon.core.config import Settings
from daimon.core.mcp_server_url import (
    GITHUB_COPILOT_MCP_URL,
    github_router_url,
    is_session_mcp_url,
    same_ascii_mcp_url,
)

DOOR_CONNECTION_REFUSAL: Final = (
    "This name is your company data server’s. People reach it as a connection, so no agent holds "
    "it itself. Nothing was changed. Ask an admin to share the connection."
)


def definition_may_hold(url: str, settings: Settings | None) -> bool:
    """Whether an agent's definition may hold a server at `url`: Daimon's own, GitHub's, or one
    the operator declared and made no connection, at Daimon's relay address. Any other is added
    as a connection, and a data server always is one."""
    if same_ascii_mcp_url(url, GITHUB_COPILOT_MCP_URL):
        return True
    if settings is None or settings.mcp.public_url is None:
        return False
    # Imported here: `mcp_identity` reaches `defaults`, which asks this module.
    from daimon.core.mcp_identity import relay_url

    public_url = str(settings.mcp.public_url)
    identity = settings.mcp_identity
    operators = (server.name for server in identity.ordinary_servers if not server.connection)
    built_in = (public_url, github_router_url(public_url))
    return is_session_mcp_url(url, public_url) or any(
        same_ascii_mcp_url(url, held)
        for held in (*built_in, *(relay_url(public_url, name) for name in operators))
    )


def definition_refusal(
    existing: Iterable[tuple[str, str]],
    resulting: Iterable[tuple[str, str]],
    settings: Settings | None,
) -> str | None:
    """Why a definition may not go from the `existing` (name, address) servers to `resulting`.
    One it holds already stays until the move takes it out."""
    held = set(existing)
    added = [(name, url) for name, url in resulting if (name, url) not in held]
    if settings is not None and any(n in settings.mcp_identity.door_names for n, _ in added):
        return DOOR_CONNECTION_REFUSAL
    outside = sorted(name for name, url in added if not definition_may_hold(url, settings))
    if not outside:
        return None
    return (
        f"An agent can't hold {', '.join(outside)} itself. Add it as a connection in the web app, "
        "or ask Daimon in chat to add it. Nothing was changed."
    )


def server_pairs(servers: Iterable[Mapping[str, object]] | None) -> list[tuple[str, str]]:
    return [(str(server["name"]), str(server["url"])) for server in servers or ()]


__all__ = [
    "DOOR_CONNECTION_REFUSAL",
    "definition_may_hold",
    "definition_refusal",
    "server_pairs",
]
