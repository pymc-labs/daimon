"""The tools `daimon.adapters.mcp.tools.channel_budgets` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "clear_channel_budget",
        "get_channel_budget",
        "list_channel_budgets",
        "set_channel_budget",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "clear_channel_budget",
            "Remove a channel's spending budget.",
            OpDecl(
                "configure",
                "clear_channel_budget",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="channel_budgets",
        today=Today(setter=True),
    ),
    Described(
        tool=ToolDecl(
            "get_channel_budget",
            "Show a channel's spending budget and how much it has spent.",
            OpDecl("read", "get_channel_budget"),
        ),
        family="channel_budgets",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "list_channel_budgets",
            "List every channel's spending budget.",
            OpDecl("read", "list_channel_budgets"),
        ),
        family="channel_budgets",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "set_channel_budget",
            "Set how much a channel may spend, and what happens when it reaches that.",
            OpDecl(
                "configure",
                "set_channel_budget",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="channel_budgets",
        today=Today(setter=True),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
