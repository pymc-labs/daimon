"""The tools `daimon.adapters.mcp.tools.scope_settings` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "change_setting",
        "get_settings",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "change_setting",
            "Change one setting here, for the whole team, the agent, the channel or the thread.",
            OpDecl(
                "configure", "change_setting", NOT_UNDOABLE, destination="target", opens_access=True
            ),
        ),
        family="scope_settings",
        today=Today(confirming="origin_context_id", card="carded", setter=True),
    ),
    Described(
        tool=ToolDecl(
            "get_settings",
            "Show this conversation's settings and where each one was set.",
            OpDecl("read", "get_settings"),
        ),
        family="scope_settings",
        today=Today(sealed_exempt="reads"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
