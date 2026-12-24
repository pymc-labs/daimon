"""An agent's tool servers, wherever they are kept.

A server is in the agent's definition (Daimon's own, GitHub's and the operator's, plus those
not yet moved) or is a connection given to the agent. Whatever shows, checks or calls "the
agent's servers" asks `usable_by`, or `named` for one; only provider sync, session building and
the operator's own code read the definition's servers alone.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING

from daimon.core.config import Settings
from daimon.core.connections.given_to import given_to
from daimon.core.mcp_identity import relay_url
from daimon.core.mcp_server_url import (
    GITHUB_COPILOT_MCP_URL,
    github_router_url,
    is_session_mcp_url,
    same_ascii_mcp_url,
)
from daimon.core.stores.connections import ConnectionRow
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


#: An agent, or only its id where the definition is not at hand: then only its connections.
type Agent = BetaManagedAgentsAgent | str


async def usable_by(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent: Agent, person: uuid.UUID | None
) -> list[AgentServer]:
    """Every server the agent has for this person: its definition's, then its connections,
    paused ones too, as the gate refuses those in words. `person` is the account the turn runs
    for, None for nobody; what is given to the agent does not depend on them yet."""
    del person
    agent_id = agent if isinstance(agent, str) else str(agent.id)
    given = [
        AgentServer(held.name, held.connection.url, held.connection, held.tools, False)
        for held in await given_to(session, tenant_id=tenant_id, agent_id=agent_id)
    ]
    return given if isinstance(agent, str) else [*definition_servers(agent), *given]


async def named(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent: Agent,
    word: str,
    person: uuid.UUID | None,
) -> AgentServer | None:
    """The server the agent calls by `word`: the definition's first, else a connection."""
    servers = await usable_by(session, tenant_id=tenant_id, agent=agent, person=person)
    return next((server for server in servers if server.name == word), None)


__all__ = [
    "Agent",
    "AgentServer",
    "definition_may_hold",
    "definition_servers",
    "named",
    "usable_by",
]
