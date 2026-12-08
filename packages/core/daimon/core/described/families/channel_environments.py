"""The tools `daimon.adapters.mcp.tools.channel_environments` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "clear_channel_environment",
        "set_channel_environment",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "clear_channel_environment",
            "Put a channel back on the usual environment, with its packages and internet access.",
            OpDecl(
                "configure",
                "clear_channel_environment",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="channel_environments",
        today=Today(setter=True),
    ),
    Described(
        tool=ToolDecl(
            "set_channel_environment",
            "Choose the environment, with its packages and internet access, a channel's "
            "agents work in.",
            OpDecl(
                "configure",
                "set_channel_environment",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="channel_environments",
        today=Today(setter=True),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
