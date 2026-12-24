"""The tool servers an agent works with, wherever they are kept.

A server is in the agent's definition (Daimon's own, GitHub's and the operator's, plus those
not yet moved) or is a connection that the person the agent works for reaches. A page or list
about the agent alone shows `definition_servers`; whatever works for a person asks `usable_by`
with what they reach (`reached_by`, read once for many agents); a rule names any connection of
the workspace (`server_url`).
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from daimon.core.config import Settings
from daimon.core.connections import moved, review
from daimon.core.connections.access import Sessions, reachable
from daimon.core.connections.people import person_of
from daimon.core.mcp_identity import relay_url
from daimon.core.mcp_server_url import (
    GITHUB_COPILOT_MCP_URL,
    github_router_url,
    is_session_mcp_url,
    same_ascii_mcp_url,
)
from daimon.core.stores import connection_moves
from daimon.core.stores import connections as store
from daimon.core.stores.connections import ConnectionRow
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from anthropic.types.beta import BetaManagedAgentsAgent


@dataclass(frozen=True, slots=True)
class AgentServer:
    """One server, under the agent's name for it. `connection` is the connection of the person
    it works for, None for a server in the agent's definition. `tools` says for each
    tool known by name whether it is on, `others` whether the rest are. `listed` is each tool of
    a connection that is on, as its server last listed it."""

    name: str
    address: str
    connection: ConnectionRow | None
    tools: Mapping[str, bool]
    others: bool
    listed: tuple[review.Listed, ...] = ()
    called: Mapping[str, str] = field(default_factory=dict[str, str])
    """The name some agents (by Managed Agents id) have for a connection instead."""

    def allows(self, tool: str) -> bool:
        return self.tools.get(tool, self.others)

    def name_for(self, agent_id: str) -> str:
        return self.called.get(agent_id, self.name)


def definition_may_hold(url: str, settings: Settings) -> bool:
    """Whether an agent's definition may hold a server at `url`: Daimon's own, GitHub's, or one
    the operator declared and made no connection, at Daimon's relay address. Any other is added
    as a connection."""
    if same_ascii_mcp_url(url, GITHUB_COPILOT_MCP_URL):
        return True
    if settings.mcp.public_url is None:
        return False
    public_url = str(settings.mcp.public_url)
    identity = settings.mcp_identity
    operators = (
        server.name
        for server in (*identity.ordinary_servers, *identity.doors)
        if not server.connection
    )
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


async def reached_by(
    sessions: Sessions, *, tenant_id: uuid.UUID, account_id: uuid.UUID | None
) -> list[AgentServer]:
    """The connections the person reaches, under their keys, paused ones too, as the gate refuses
    those in words. None for nobody. What may run in one turn is `agent_use`'s to say."""
    async with sessions() as session:
        person = await person_of(session, tenant_id, account_id)
    if person is None:
        return []
    found: list[AgentServer] = []
    reaches = await reachable(sessions, person, now=datetime.now(UTC))
    keys = {reach.connection.id: reach.connection.key for reach in reaches}
    called: dict[uuid.UUID, dict[str, str]] = {each: {} for each in keys}
    async with sessions() as session:
        rows = await connection_moves.list_moves(session, tenant_id=tenant_id)
        own = await moved.signed_in(session, rows, account_id)
    for agent_id in {row.agent_id for row in rows}:
        theirs = [row for row in rows if row.agent_id == agent_id]
        for connection_id, word in moved.handles(theirs, keys, own).items():
            called[connection_id][agent_id] = word
    for reach in reaches:
        conn = reach.connection
        async with sessions() as session:
            noted = await store.list_tools(session, tenant_id=tenant_id, connection_id=conn.id)
        on = review.usable(reach, noted)
        found.append(
            AgentServer(
                reach.handle,
                conn.url,
                conn,
                {row.name: True for row in on},
                False,
                tuple(row.snapshot for row in on),
                called[conn.id],
            )
        )
    return found


def usable_by(agent: BetaManagedAgentsAgent, reached: Sequence[AgentServer]) -> list[AgentServer]:
    """Every server the agent has for a person who reaches `reached`: its definition's, then
    their connections, under the agent's own names for them. A name the definition uses means its
    server."""
    own = definition_servers(agent)
    names, agent_id = {server.name for server in own}, str(agent.id)
    theirs = [replace(each, name=each.name_for(agent_id)) for each in reached]
    return [*own, *(server for server in theirs if server.name not in names)]


async def server_url(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent: BetaManagedAgentsAgent, name: str
) -> str | None:
    """The address a rule for `name` on this agent is about: the definition's server, else the
    connection the agent's server of that name became, else any connection of the workspace by
    its key, whoever reaches it."""
    for server in definition_servers(agent):
        if server.name == name:
            return server.address
    rows = await connection_moves.list_moves(session, tenant_id=tenant_id, agent_id=str(agent.id))
    for row in rows:
        if row.name == name and row.undone_at is None and row.connection_id is not None:
            conn = await store.get_connection(
                session, tenant_id=tenant_id, connection_id=row.connection_id
            )
            return None if conn is None else conn.url
    conn = await store.get_connection_by_key(session, tenant_id=tenant_id, key=name)
    return None if conn is None else conn.url


__all__ = [
    "AgentServer",
    "definition_may_hold",
    "definition_servers",
    "reached_by",
    "server_url",
    "usable_by",
]
