"""The tools `daimon.adapters.mcp.tools.channel_skills` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "add_channel_skill",
        "list_channel_skills",
        "remove_channel_skill",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "add_channel_skill",
            "Give whichever agent answers in a channel an extra skill, there only.",
            OpDecl("configure", "add_channel_skill", NOT_UNDOABLE, destination="target"),
        ),
        family="channel_skills",
        today=Today(setter=True),
    ),
    Described(
        tool=ToolDecl(
            "list_channel_skills",
            "List the extra skills a channel's agents get there.",
            OpDecl("read", "list_channel_skills"),
        ),
        family="channel_skills",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "remove_channel_skill",
            "Take an extra skill away from a channel.",
            OpDecl("configure", "remove_channel_skill", NOT_UNDOABLE, destination="target"),
        ),
        family="channel_skills",
        today=Today(setter=True),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
