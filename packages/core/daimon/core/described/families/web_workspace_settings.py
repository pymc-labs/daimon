"""The tools `daimon.adapters.mcp.tools.web_workspace_settings` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "change_workspace_settings",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "change_workspace_settings",
            "Change the team's default agent, who may ask Daimon, and direct-message settings.",
            OpDecl(
                "configure",
                "change_workspace_settings",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="web_workspace_settings",
        today=Today(
            confirming="origin_context_id",
            card="carded",
            sealed_exempt=("tenant"),
        ),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
