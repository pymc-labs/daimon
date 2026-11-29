"""Each caller sees one set of Daimon's own tools: the reshaped ones or the older ones.

The set comes from the agent's daimon toolset (`daimon.core.own_tools`). The tools of the
other set are hidden per request, so they leave `tools/list`, the catalogue
`search_tools` ranks and the approval tools the search collapse pins, and a call by name
is refused here, directly or through `call_tool`, which re-enters the identity middleware
with the inner tool's name.
"""

from __future__ import annotations

from typing import Final

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.core.own_tools import (
    ROUTINE_RUN_TOOLS,
    hidden_own_tools,
    replacement_of,
)
from fastmcp.server.context import Context
from fastmcp.server.transforms.visibility import disable_components

__all__ = ["DENIAL_REASON", "narrow_to_own_tool_set", "own_tool_set_refusal"]

DENIAL_REASON: Final = "own_tool_set"


def _hidden(identity: AuthIdentity) -> frozenset[str]:
    return hidden_own_tools(identity.daimon_tools, in_routine_run=identity.routine_id is not None)


async def narrow_to_own_tool_set(ctx: Context, identity: AuthIdentity) -> None:
    """Hide the other set's tools for this request. Runs after every enable, so no tag
    the caller holds brings one back."""
    await disable_components(ctx, names=set(_hidden(identity)))


def own_tool_set_refusal(identity: AuthIdentity, tool_name: str) -> str | None:
    """Why this caller may not call `tool_name`, or None when it may."""
    if tool_name not in _hidden(identity):
        return None
    if tool_name in ROUTINE_RUN_TOOLS:
        return "Only a running routine can report a routine problem. Nothing was done."
    if (replacement := replacement_of(tool_name)) is not None:
        return (
            f"{tool_name} isn't available to this agent; call {replacement} instead. "
            "Nothing was done."
        )
    return f"{tool_name} isn't available to this agent. Nothing was done."
