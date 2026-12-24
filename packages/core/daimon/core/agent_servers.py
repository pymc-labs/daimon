"""An agent's tool servers, wherever they are kept.

A server is in the agent's definition (Daimon's own, GitHub's and the operator's, plus those
not yet moved) or is a connection given to the agent. Whatever shows, checks or calls "the
agent's servers" reads `servers_of`; only provider sync, session building and the operator's
own code read the definition's servers alone.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING

from daimon.core.config import Settings
from daimon.core.connections.model import tool_permission
from daimon.core.mcp_identity import relay_url
from daimon.core.mcp_server_url import (
    GITHUB_COPILOT_MCP_URL,
    github_router_url,
    is_session_mcp_url,
    same_ascii_mcp_url,
)
from daimon.core.stores import connections as store
from daimon.core.stores.connections import ConnectionRow, ConnectionToolRow
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from anthropic.types.beta import BetaManagedAgentsAgent


@dataclass(frozen=True, slots=True)
class AgentServer:
    """One server of an agent, under the agent's name for it. `connection` is the connection it
    was given, None for a server in its definition. `tools` says for each tool known by name
    whether it is on, `others` whether the rest are."""

    name: str
    address: str
    connection: ConnectionRow | None
    tools: Mapping[str, bool]
    others: bool

    def allows(self, tool: str) -> bool:
        return self.tools.get(tool, self.others)


def definition_may_hold(url: str, settings: Settings) -> bool:
    """Whether an agent's definition may hold a server at `url`: Daimon's own, GitHub's, or one
    the operator declared, at Daimon's relay address. Any other is added as a connection."""
    if same_ascii_mcp_url(url, GITHUB_COPILOT_MCP_URL):
        return True
    if settings.mcp.public_url is None:
        return False
    public_url = str(settings.mcp.public_url)
    identity = settings.mcp_identity
    operators = (server.name for server in (*identity.ordinary_servers, *identity.doors))
    built_in = (public_url, github_router_url(public_url))
    return is_session_mcp_url(url, public_url) or any(
        same_ascii_mcp_url(url, held)
        for held in (*built_in, *(relay_url(public_url, name) for name in operators))
    )


def definition_servers(agent: BetaManagedAgentsAgent) -> list[AgentServer]:
    """The servers in an agent's definition. One with no toolset, or two, has no tool on."""
    found: list[AgentServer] = []
    for server in agent.mcp_servers:
        toolsets = [
            t for t in agent.tools if t.type == "mcp_toolset" and t.mcp_server_name == server.name
        ]
        tools: dict[str, bool] = {}
        others = False
        if len(toolsets) == 1:
            others = bool(toolsets[0].default_config.enabled)
            configs = toolsets[0].configs or ()
            names = [config.name for config in configs]
            # A tool configured twice follows the default, as neither entry is the one meant.
            tools = {
                config.name: bool(config.enabled)
                for config in configs
                if names.count(config.name) == 1
            }
        found.append(AgentServer(str(server.name), str(server.url), None, tools, others))
    return found


def _on(conn: ConnectionRow, rows: Sequence[ConnectionToolRow]) -> dict[str, bool]:
    """The tools an admin let through, as `decide_call` finds them: none turned off, and a
    change only where the connection takes changes."""
    off = {row.name for row in rows if row.state == "off"}
    return {
        row.name: True
        for row in rows
        if row.state == "approved"
        and row.kind is not None
        and row.name not in off
        and tool_permission(conn.changes, row.kind) != "disabled"
    }


async def _given(
    session: AsyncSession, tenant_id: uuid.UUID, agent_id: str | None
) -> dict[str, list[AgentServer]]:
    found: dict[str, list[AgentServer]] = {}
    tools: dict[uuid.UUID, dict[str, bool]] = {}
    for conn, held in await store.agent_connections(
        session, tenant_id=tenant_id, agent_id=agent_id
    ):
        if conn.id not in tools:
            rows = await store.list_tools(session, tenant_id=tenant_id, connection_id=conn.id)
            tools[conn.id] = _on(conn, rows)
        server = AgentServer(held.name, conn.url, conn, tools[conn.id], False)
        found.setdefault(held.agent_id, []).append(server)
    return found


async def given_servers(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str
) -> list[AgentServer]:
    """The connections given to an agent, paused ones too: the gate refuses those, in words."""
    return (await _given(session, tenant_id, agent_id)).get(agent_id, [])


async def given_by_agent(
    session: AsyncSession, *, tenant_id: uuid.UUID
) -> dict[str, list[AgentServer]]:
    """`given_servers` of every agent of the workspace that was given any, by its id."""
    return await _given(session, tenant_id, None)


async def servers_of(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent: BetaManagedAgentsAgent
) -> list[AgentServer]:
    """Every server of an agent: its definition's, then its given connections."""
    given = await given_servers(session, tenant_id=tenant_id, agent_id=str(agent.id))
    return [*definition_servers(agent), *given]


__all__ = [
    "AgentServer",
    "definition_may_hold",
    "definition_servers",
    "given_by_agent",
    "given_servers",
    "servers_of",
]
