"""Which agents a signed-identity server's own settings let in.

One rule for both relays (`daimon.adapters.mcp.identity_relay`) and for the operator's list of
pairs (`daimon mcp signed-pairs`): the server's workspaces, then its agent names. A Claude
session may use a server that names no agents. A turn on another provider may not: there, a
pair nobody listed stays closed.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Final, Literal

from daimon.core.config import SignedIdentityServer
from daimon.core.defaults.metadata import BUILTIN_AGENT_NAMES
from daimon.core.stores.agent_avatars import normalize_agent_name

ListRefusal = Literal["workspace_not_allowed", "agent_list_missing", "agent_not_allowed"]
LIST_REFUSALS: Final[frozenset[str]] = frozenset(
    {"workspace_not_allowed", "agent_list_missing", "agent_not_allowed"}
)


def names_builtin(agent_name: str, server: SignedIdentityServer) -> bool:
    """Whether the agent and the server's list each carry a built-in agent's name. Its rename
    changes the name an agent carries, so the two may differ for the same seeded agent."""
    return normalize_agent_name(agent_name) in BUILTIN_AGENT_NAMES and any(
        normalize_agent_name(name) in BUILTIN_AGENT_NAMES for name in server.agents
    )


async def list_refusal(
    server: SignedIdentityServer,
    *,
    workspace: str,
    agent_name: str,
    is_seeded: Callable[[], Awaitable[bool]],
    must_be_named: bool,
) -> ListRefusal | None:
    """Why the server's settings keep this agent out, or None when they let it in.

    `workspace` is `platform:id`. `is_seeded` says whether the agent is the one Daimon seeded;
    it is asked only when a built-in name could stand for another (`names_builtin`).
    `must_be_named` closes a server that names no agents.
    """
    if server.workspaces is not None and workspace not in server.workspaces:
        return "workspace_not_allowed"
    if not server.agents:
        return "agent_list_missing" if must_be_named else None
    if agent_name in server.agents or (names_builtin(agent_name, server) and await is_seeded()):
        return None
    return "agent_not_allowed"


__all__ = ["LIST_REFUSALS", "ListRefusal", "list_refusal", "names_builtin"]
