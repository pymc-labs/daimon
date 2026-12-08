"""The tools `daimon.adapters.mcp.tools.timers` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "cancel_timer",
        "create_timer",
        "list_timers",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `_cancel_timer_impl` -> `continuity.timers.cancel_timer`.
    Described(
        tool=ToolDecl(
            "cancel_timer",
            "Cancel a reminder before it comes back.",
            OpDecl("write", "cancel_timer", NOT_UNDOABLE, destination="target"),
        ),
        family="timers",
        today=Today(sealed_exempt="scheduled"),
        own_set="old",
    ),
    # `_create_timer_impl` -> `continuity.timers.schedule_timer`: one later turn in this thread.
    Described(
        tool=ToolDecl(
            "create_timer",
            "Set a one-time reminder to come back to this conversation later.",
            OpDecl("write", "create_timer", NOT_UNDOABLE, destination="target"),
        ),
        family="timers",
        today=Today(sealed_exempt="scheduled"),
        own_set="old",
    ),
    Described(
        tool=ToolDecl(
            "list_timers", "List your reminders still to come.", OpDecl("read", "list_timers")
        ),
        family="timers",
        today=Today(sealed_exempt="reads"),
        own_set="old",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
