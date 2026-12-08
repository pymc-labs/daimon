"""The tools `daimon.adapters.mcp.tools.routines` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "create_routine",
        "delete_routine",
        "get_routine",
        "list_routines",
        "set_routine_sandbox_tools",
        "update_routine",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `routine_service.create_routine` -> `routines_store.create_routine`: a routine whose
    # runs are the agent's unattended turns, reporting where its destination says.
    Described(
        tool=ToolDecl(
            "create_routine",
            "Set up a routine that has an agent do a task on a schedule.",
            OpDecl("write", "create_routine", NOT_UNDOABLE, destination="target"),
        ),
        family="routines",
        today=Today(setter=True, sealed_exempt="scheduled"),
        feature="routines",
        own_set="old",
    ),
    # `routine_service.delete_routine`: a hard delete.
    Described(
        tool=ToolDecl(
            "delete_routine",
            "Delete a routine.",
            OpDecl("write", "delete_routine", NOT_UNDOABLE, destination="target"),
        ),
        family="routines",
        today=Today(sealed_exempt="scheduled"),
        feature="routines",
        own_set="old",
    ),
    Described(
        tool=ToolDecl(
            "get_routine",
            "Show one routine.",
            OpDecl("read", "get_routine"),
        ),
        family="routines",
        today=Today(sealed_exempt="reads"),
        feature="routines",
        own_set="old",
    ),
    Described(
        tool=ToolDecl(
            "list_routines",
            "List your routines, or every routine for an admin.",
            OpDecl("read", "list_routines"),
        ),
        family="routines",
        today=Today(sealed_exempt="reads"),
        feature="routines",
        own_set="old",
    ),
    # `_set_routine_sandbox_tools_impl`: the routine's own `routine_sandbox_tools` setting.
    # On, its unattended runs get bash, file edits and the other built-in tools.
    Described(
        tool=ToolDecl(
            "set_routine_sandbox_tools",
            "Switch command and file tools on or off for one routine's scheduled runs.",
            OpDecl(
                "configure",
                "set_routine_sandbox_tools",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="routines",
        today=Today(setter=True, gated_by_name=True, sealed_exempt="scheduled"),
        feature="routines",
    ),
    # `routine_service.update_routine`: the routine's schedule, agent, message or
    # destination.
    Described(
        tool=ToolDecl(
            "update_routine",
            "Change a routine's schedule, agent, message or where it reports.",
            OpDecl("write", "update_routine", NOT_UNDOABLE, destination="target"),
        ),
        family="routines",
        today=Today(setter=True, sealed_exempt="scheduled"),
        feature="routines",
        own_set="old",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
