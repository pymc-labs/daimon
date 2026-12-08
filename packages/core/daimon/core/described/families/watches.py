"""The tools `daimon.adapters.mcp.tools.watches` registers."""

from typing import Final

from daimon.core.described.shape import Described

NAMES: Final[frozenset[str]] = frozenset(
    {
        "create_watch",
        "delete_watch",
        "list_watches",
        "pause_watch",
        "preview_watch_edit",
        "resume_watch",
        "rotate_watch_key",
        "show_watch",
        "update_watch",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = ()
"""One description per name in `NAMES`, written from a read of the tool's code."""

DONE: Final[bool] = False
"""True once every name in `NAMES` is described."""
