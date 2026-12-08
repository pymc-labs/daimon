"""The tools `daimon.adapters.mcp.tools.channel_copies` registers."""

from typing import Final

from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "archive_channel_copy",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "archive_channel_copy",
            "Retire the agent copied for a channel once that channel closes.",
            OpDecl(
                "configure",
                "archive_channel_copy",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="channel_copies",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
