"""The tools `daimon.adapters.mcp.tools.thread_overrides` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "clear_thread_override",
        "list_thread_overrides",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `channel_settings.clear_thread_override`: a thread rule goes back to the open rule
    # (the channel's), which can let more people read or write the thread.
    Described(
        tool=ToolDecl(
            "clear_thread_override",
            "Make a thread follow its channel's setting again.",
            OpDecl(
                "configure",
                "clear_thread_override",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="thread_overrides",
    ),
    Described(
        tool=ToolDecl(
            "list_thread_overrides",
            "List the threads of a channel that keep their own settings.",
            OpDecl("read", "list_thread_overrides"),
        ),
        family="thread_overrides",
        today=Today(sealed_exempt="reads"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
