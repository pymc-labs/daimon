"""The tools `daimon.adapters.mcp.tools.task_continuity` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "hand_off_task",
        "start_fresh_task",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `_hand_off_task_impl` -> `thread_handoff.hand_over_thread` binds the thread to another
    # agent, which then reads it with its own keys and connections; a destination on another
    # model provider gets the conversation's summary (`_move_to_another_provider`).
    Described(
        tool=ToolDecl(
            "hand_off_task",
            "Hand this conversation over to another agent.",
            OpDecl(
                "configure", "hand_off_task", NOT_UNDOABLE, destination="target", opens_access=True
            ),
        ),
        family="task_continuity",
        today=Today(sealed_exempt="turn"),
    ),
    # `_start_fresh_task_impl` -> `thread_session_lineage.request_fresh_start`.
    Described(
        tool=ToolDecl(
            "start_fresh_task",
            "Start the work in this conversation over from a clean slate.",
            OpDecl("write", "start_fresh_task", NOT_UNDOABLE, destination="target"),
        ),
        family="task_continuity",
        today=Today(sealed_exempt="turn"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
