"""The tools `daimon.adapters.mcp.tools.ops_issues` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "change_issue_state",
        "get_issue",
        "get_ops_overview",
        "list_issues",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `change_issue_state` -> `ops.change_issue_state`: resolves, mutes or reopens an issue.
    Described(
        tool=ToolDecl(
            "change_issue_state",
            "Mark a problem Daimon found as resolved, muted or open again.",
            OpDecl("write", "change_issue_state", NOT_UNDOABLE, destination="target"),
        ),
        family="ops_issues",
        today=Today(sealed_exempt="tenant"),
    ),
    Described(
        tool=ToolDecl(
            "get_issue",
            "Show one problem Daimon found, with its latest events.",
            OpDecl("read", "get_issue"),
        ),
        family="ops_issues",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "get_ops_overview",
            "Show how Daimon is doing for the team: answers, failures and problems to look at.",
            OpDecl("read", "get_ops_overview"),
        ),
        family="ops_issues",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "list_issues",
            "List the failures and warnings Daimon found, grouped into problems.",
            OpDecl("read", "list_issues"),
        ),
        family="ops_issues",
        today=Today(sealed_exempt="reads"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
