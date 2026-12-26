"""The yes a workflow's publisher gives the connections its steps name.

Publishing a version (or an admin accepting its request, for the person who asked) is the yes
for each connection the spec names by `server/tool` that the person reaches, one agent at a
time and nothing else: no connection a step does not name, no other workflow. The workflow's
earlier yeses end with the version they were given for, so a changed spec asks again.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass

from daimon.core.agent_servers import reached_by, usable_by
from daimon.core.connections import standing
from daimon.core.stores import connection_consents
from daimon.core.workflows.catalog import AgentLister, agent_key
from daimon.core.workflows.lanes import agent_of
from daimon.core.workflows.runs import Sessions
from daimon.core.workflows.spec import (
    ActionNode,
    AgentNode,
    ForEachNode,
    PollTrigger,
    Spec,
    WaitNode,
    slug,
)
from daimon.core.workflows.taint import named_tools
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True, slots=True)
class Named:
    """The connections the spec names for one agent (its Managed Agents id)."""

    agent_id: str
    connection_ids: frozenset[uuid.UUID]


def _calls(spec: Spec) -> list[tuple[str | None, str]]:
    """Each `server/tool` a step, a wait or a poll trigger names, with the agent it runs on."""
    found: list[tuple[str | None, str]] = []
    for node in spec.nodes.values():
        step = node.do if isinstance(node, ForEachNode) else node
        if isinstance(step, AgentNode | ActionNode):
            found += [(agent_of(spec, step), tool) for tool in named_tools(step)]
        elif isinstance(step, WaitNode) and step.poll is not None:
            found.append((step.poll.agent, step.poll.tool))
    found += [(t.agent, t.tool) for t in spec.triggers or [] if isinstance(t, PollTrigger)]
    return found


def uses_agent(spec: Spec, key: str, *, default_agent: str) -> bool:
    """Whether a step, a wait or a poll trigger of the spec runs on the agent `key`
    (`catalog.agent_key`), which then may use any connection."""
    names = {name for name, _ in _calls(spec)}
    for node in spec.nodes.values():
        step = node.do if isinstance(node, ForEachNode) else node
        if isinstance(step, AgentNode):
            names.add(agent_of(spec, step))
    return key in {slug(name) if name else default_agent for name in names}


async def named(
    sm: Sessions,
    agents: AgentLister | None,
    spec: Spec,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    default_agent: str,
) -> list[Named]:
    """What the spec names, of the connections `account_id` reaches. Names the person cannot
    reach, or that are a server of the agent itself, are left out."""
    listed = () if agents is None else await agents()
    by_key = {agent_key(a): a for a in listed}
    reached = await reached_by(sm, tenant_id=tenant_id, account_id=account_id)
    found: dict[str, set[uuid.UUID]] = {}
    for agent_name, tool in _calls(spec):
        agent = by_key.get(slug(agent_name) if agent_name else default_agent)
        if agent is None:
            continue
        server = tool.rpartition("/")[0]
        for held in usable_by(agent, reached):
            if held.name == server and held.connection is not None:
                found.setdefault(agent.id, set()).add(held.connection.id)
    return [Named(agent_id, frozenset(ids)) for agent_id, ids in found.items()]


async def replace(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    workflow_id: uuid.UUID,
    account_id: uuid.UUID,
    yeses: Sequence[Named],
) -> None:
    """A new version is live: the yeses given for the one before end, and the person's go
    to what this one names."""
    await connection_consents.end_for_place(session, kind="workflow", place_id=str(workflow_id))
    for each in yeses:
        await standing.allow(
            session,
            tenant_id=tenant_id,
            account_id=account_id,
            agent_id=each.agent_id,
            kind="workflow",
            place_id=str(workflow_id),
            connection_ids=sorted(each.connection_ids),
        )
