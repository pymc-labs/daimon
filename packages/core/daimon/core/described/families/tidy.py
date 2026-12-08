"""The tools `daimon.adapters.mcp.tools.tidy` registers."""

from typing import Final

from daimon.core.described.shape import Described

NAMES: Final[frozenset[str]] = frozenset(
    {
        "archive_thread",
        "delete_message",
        "delete_reply",
        "delete_thread",
        "edit_message",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = ()
"""One description per name in `NAMES`, written from a read of the tool's code."""

DONE: Final[bool] = False
"""True once every name in `NAMES` is described."""
