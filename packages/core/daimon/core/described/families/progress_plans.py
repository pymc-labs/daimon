"""The tools `daimon.adapters.mcp.tools.progress_plans` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "update_plan",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `_update_plan_impl` stores nothing; the turn reads the call and shows the plan on the
    # progress card in this conversation.
    Described(
        tool=ToolDecl(
            "update_plan",
            "Show the task's steps as a checklist on the progress card.",
            OpDecl("write", "update_plan", NOT_UNDOABLE, destination="target"),
        ),
        family="progress_plans",
        today=Today(sealed_exempt="own"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
