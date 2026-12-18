"""A turn of an agent chat conversation started with a report bundle, on a provider
other than Claude.

On Claude such a conversation is a session `sessions.create_isolated_session` builds from
the agent's own definition and the bundle alone; a conversation started without one is
an ordinary session. Here the same turn's target is the agent's own definition
with no MCP server (connectors, and Daimon's own, so no memory or helpers), and the turn
carries no keys file, no repository checkout, no MCP credential and no skill of the
platform, the place or a feature. Each place that adds one asks `isolated_chat`.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from daimon.core.features.model_input import is_isolated

if TYPE_CHECKING:
    from daimon.core.turn.admission import Admission
    from mux.contracts.resources import AgentSpec

#: What an isolated target declares it leaves out, so no provider adds it back.
LEFT_OUT = ("mcp", "memory", "skills")


def isolated_chat(admission: Admission) -> bool:
    """Whether the turn belongs to an agent chat conversation started with a bundle, of an
    agent marked isolated on the record the turn runs on."""
    request = admission.request
    return (
        request is not None
        and request.origin == "agent_chat"
        and request.isolated_chat
        and is_isolated(admission.agent)
    )


def isolated_target(target: AgentSpec) -> AgentSpec:
    """`target`, built from the agent's own definition, with no MCP server or its tools."""
    tools = target.tools
    return target.model_copy(
        update={
            "mcp_servers": (),
            "tools": None
            if tools is None
            else tuple(tool for tool in tools if tool.kind != "mcp_toolset"),
            "declared_drops": tuple(dict.fromkeys((*target.declared_drops, *LEFT_OUT))),
        }
    )
