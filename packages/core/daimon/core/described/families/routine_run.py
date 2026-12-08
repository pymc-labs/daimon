"""The tools `daimon.adapters.mcp.tools.routine_run` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "report_routine_problem",
        "run_routine",
    }
)
"""Every tool of this family, as the built servers register them."""

_SCHEDULED: Final = Today(sealed_exempt=("scheduled"))

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `report_ops_event("routine.goal_unmet")`: a problem admins read on their issues page;
    # the scheduler later tells the routine's owner privately.
    Described(
        tool=ToolDecl(
            "report_routine_problem",
            "Report that a routine run could not do its task, and why.",
            OpDecl("write", "report_routine_problem", NOT_UNDOABLE, destination="target"),
        ),
        family="routine_run",
        today=_SCHEDULED,
        feature="routines",
        only_in="routine_run",
    ),
    # `routine_service.run_now`: moves the routine's next run to now.
    Described(
        tool=ToolDecl(
            "run_routine",
            "Run a routine now, ahead of its schedule.",
            OpDecl("write", "run_routine", NOT_UNDOABLE, destination="target"),
        ),
        family="routine_run",
        today=_SCHEDULED,
        feature="routines",
        own_set="old",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
