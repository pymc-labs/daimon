"""The agents a channel's keys name, as the web shows them.

A channel records an agent by one of its names (`agent_pin_names`). The page links each
key to the agent, so every key is answered: an agent that no longer exists maps to an
empty reference, which the page labels "Deleted agent". An agent the caller may not
list is "Private agent": named, with no face and no id to link.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.web.admin_common import listed_agents
from daimon.adapters.web.caller import WebCaller
from daimon.adapters.web.faces import avatars_of
from daimon.adapters.web.runtime import WebRuntime
from daimon.core.agent_pins import agent_pin_names
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from pydantic import BaseModel


class AgentRefJson(BaseModel):
    id: str | None
    """None for an agent that is gone."""
    name: str | None
    avatar: str | None


_GONE = AgentRefJson(id=None, name=None, avatar=None)
_PRIVATE = AgentRefJson(id=None, name="Private agent", avatar=None)


def sees_agents(caller: WebCaller) -> bool:
    """Whether agents are shown to the caller as themselves, with the ID that names them."""
    return "agents.view" in caller.capabilities


async def agent_refs(
    runtime: WebRuntime, caller: WebCaller, keys: Iterable[str | None]
) -> dict[str, AgentRefJson]:
    """Each key's agent, by key. A key no agent answers to is an empty reference.

    The agents list is the rule: without `agents.view` no agent is shown by name.
    """
    tenant_id = caller.person.tenant_id
    wanted = {key for key in keys if key}
    if not wanted:
        return {}
    found: dict[str, BetaManagedAgentsAgent] = {}
    agents = await listed_agents(runtime, tenant_id)
    # An agent's own names win over the source names a reader variant also answers to.
    for borrowed in (False, True):
        for agent in agents:
            own = (agent.name, agent.metadata.get(MA_METADATA_KEY_NAME))
            for name in agent_pin_names(agent.name, agent.metadata):
                if name in wanted and (borrowed or name in own):
                    found.setdefault(name, agent)
    if not sees_agents(caller):
        return {key: _PRIVATE if key in found else _GONE for key in wanted}
    return await _shown(runtime, tenant_id, wanted, found)


async def agents_by_id(
    runtime: WebRuntime, caller: WebCaller, ids: Iterable[str]
) -> dict[str, AgentRefJson]:
    """Each ID's agent, by ID, for a caller who is given IDs. Apart from `agent_refs`, as an
    agent may be named like another's ID."""
    wanted = set(ids)
    if not wanted or not sees_agents(caller):
        return {}
    tenant_id = caller.person.tenant_id
    listed = await listed_agents(runtime, tenant_id)
    return await _shown(runtime, tenant_id, wanted, {a.id: a for a in listed if a.id in wanted})


async def _shown(
    runtime: WebRuntime,
    tenant_id: uuid.UUID,
    wanted: Iterable[str],
    found: dict[str, BetaManagedAgentsAgent],
) -> dict[str, AgentRefJson]:
    avatars = await avatars_of(runtime, tenant_id, list({a.id: a for a in found.values()}.values()))
    return {
        key: AgentRefJson(id=agent.id, name=agent.name, avatar=avatars.get(agent.id) or None)
        if (agent := found.get(key)) is not None
        else _GONE
        for key in wanted
    }
