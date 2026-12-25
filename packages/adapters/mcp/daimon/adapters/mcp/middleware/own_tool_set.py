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
    LEAD_INTAKE_STEP_TOOLS,
    NEW_OWN_TOOLS,
    ROOM_WINDOW_TOOLS,
    ROUTINE_RUN_TOOLS,
    hidden_for_set,
    replacement_of,
)
from fastmcp.server.context import Context
from fastmcp.server.transforms.visibility import disable_components

__all__ = ["DENIAL_REASON", "hidden_from", "narrow_to_own_tool_set", "own_tool_set_refusal"]

DENIAL_REASON: Final = "own_tool_set"

_NO_WINDOW: Final = (
    "Only a scheduled routine or a workflow's Action step can read everything said in a room "
    "over a period of time. Here, read the room a page at a time instead. Nothing was done."
)
_NO_WINDOW_HELD: Final = (
    "This routine is kept to the room it posts in, so it can't read everything said in a room "
    "over a period of time. Read its own room a page at a time instead. Nothing was done."
)


def _hidden(identity: AuthIdentity) -> frozenset[str]:
    return hidden_for_set(
        identity.new_own_tools,
        in_routine_run=identity.routine_id is not None,
        in_workflow_step=identity.workflow_run_id is not None,
        action_step=identity.action_step,
        held=_held(identity),
    )


def _held(identity: AuthIdentity) -> bool:
    """Kept to one room, or another organisation's person: the held listing serves both."""
    return identity.hold is not None or identity.foreign_home_id is not None


async def narrow_to_own_tool_set(ctx: Context, identity: AuthIdentity) -> None:
    """Hide the other set's tools for this request. Runs after every enable, so no tag
    the caller holds brings one back."""
    await disable_components(ctx, names=set(_hidden(identity)))


def hidden_from(identity: AuthIdentity, tool_name: str) -> bool:
    """Whether `tool_name` is a tool of the other set for this caller."""
    return tool_name in _hidden(identity)


def own_tool_set_refusal(
    identity: AuthIdentity, tool_name: str, *, proxied: bool = False
) -> tuple[str, bool] | None:
    """Why this caller may not call `tool_name`, and whether that is this filter's own
    denial (False: answer as the server answers any tool it does not have); None when
    the call may go on.

    A caller of the older set is answered about a new tool as about a made-up name. A
    direct call, or the call `call_tool` makes inside, is refused as unknown here, so a
    path that forgot the hide still refuses. The `call_tool` call itself goes on: the
    proxy skips its approval refusal for a hidden name (`hidden_from`), and the call it
    makes inside fails as unknown, which the proxy reports as it always has.
    """
    if not hidden_from(identity, tool_name):
        return None
    if tool_name in NEW_OWN_TOOLS and not identity.new_own_tools:
        return None if proxied else (f"Unknown tool: {tool_name!r}", False)
    if tool_name in ROUTINE_RUN_TOOLS:
        return ("Only a running routine can report a routine problem. Nothing was done.", True)
    if tool_name in ROOM_WINDOW_TOOLS:
        held_run = identity.routine_id is not None and _held(identity)
        return (_NO_WINDOW_HELD if held_run else _NO_WINDOW, True)
    if tool_name in LEAD_INTAKE_STEP_TOOLS:
        return ("Only a lead intake workflow's step can use this tool. Nothing was done.", True)
    replacement = replacement_of(tool_name)
    return (
        f"{tool_name} isn't available to this agent; call {replacement} instead. Nothing was done.",
        True,
    )
