"""The tool servers an agent works with, wherever they are kept.

A server is in the agent's definition (Daimon's own, GitHub's and the operator's, plus those
not yet moved) or is a connection that the person the agent works for reaches. A page or list
about the agent alone shows `definition_servers`; whatever works for a person asks `usable_by`
with what they reach (`reached_by`, read once for many agents); a rule names any connection of
the workspace (`server_url`).
"""

from __future__ import annotations

import uuid
from asyncio import gather
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from daimon.core.connections import moved, review
from daimon.core.connections.access import Sessions, reachable
from daimon.core.connections.calls import ByAgent, CallDeps, own_tools
from daimon.core.connections.decide import decide_read
from daimon.core.connections.model import lists_per_person
from daimon.core.connections.people import person_of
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
    tool known by name whether it is on, `others` whether the rest are: a connection's only
    where its tools are not known here (`reached_by`), and the call itself then says. `listed` is
    each tool of a connection that is on, as its server last listed it. Of one that `needs_yes`
    nothing is on until the person allows it."""

    name: str
    address: str
    connection: ConnectionRow | None
    tools: Mapping[str, bool]
    others: bool
    listed: tuple[review.Listed, ...] = ()
    asks: frozenset[str] = frozenset()
    """The connection's tools an admin set to ask first."""
    called: Mapping[str, str] = field(default_factory=dict[str, str])
    """The name some agents (by Managed Agents id) have for a connection instead."""
    needs_yes: bool = False

    def allows(self, tool: str) -> bool:
        return self.tools.get(tool, self.others)

    def name_for(self, agent_id: str) -> str:
        return self.called.get(agent_id, self.name)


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
    sessions: Sessions,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID | None,
    calls: CallDeps | None = None,
    reader: ByAgent | None = None,
) -> list[AgentServer]:
    """The connections the person reaches, under their keys, paused ones too, as the gate refuses
    those in words. None for nobody. What may run in one turn is `agent_use`'s to say. A server
    that lists tools per person (`lists_per_person`) is asked for theirs with `calls`, for a
    caller that shows them to the person or checks their work: without, or where it does not
    answer, it has `others` and names none. `reader` is the agent that shows them where it was
    asked, for what the server lists there."""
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
    asked = [] if calls is None else [r for r in reaches if lists_per_person(r.connection)]
    if calls is None:
        listed = []
    elif reader is None:
        listed = await gather(*(own_tools(calls, person, reach) for reach in asked))
    else:
        listed = await gather(*(own_tools(calls, reader, reach.connection) for reach in asked))
    theirs_of = {r.connection.id: tools for r, tools in zip(asked, listed, strict=True)}
    for reach in reaches:
        conn = reach.connection
        own = lists_per_person(conn)
        if own:
            noted = theirs_of.get(conn.id, [])
        else:
            async with sessions() as session:
                noted = await store.list_tools(session, tenant_id=tenant_id, connection_id=conn.id)
        on = review.usable(reach, noted)
        found.append(
            AgentServer(
                reach.handle,
                conn.url,
                conn,
                {row.name: True for row in on},
                own and not noted and decide_read(reach).verdict == "run",
                tuple(row.snapshot for row in on),
                frozenset(row.name for row in on if row.level == "ask"),
                called[conn.id],
                reach.needs_yes,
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
    "definition_servers",
    "reached_by",
    "server_url",
    "usable_by",
]
