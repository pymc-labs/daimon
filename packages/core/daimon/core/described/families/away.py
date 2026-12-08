"""The tools `daimon.adapters.mcp.tools.away` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "replace_away_statuses",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `_replace` -> `away.replace_feed` (core/stores/away.py): the workspace's stored statuses
    # from one feed.
    Described(
        tool=ToolDecl(
            "replace_away_statuses",
            "Replace the away statuses one calendar feed gave the team.",
            OpDecl("write", "replace_away_statuses", NOT_UNDOABLE, destination="target"),
        ),
        family="away",
        today=Today(sealed_exempt="tenant"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
