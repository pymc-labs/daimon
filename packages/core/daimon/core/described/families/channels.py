"""The tools `daimon.adapters.mcp.tools.channels` registers."""

from typing import Final

from daimon.core.described.shape import Described

NAMES: Final[frozenset[str]] = frozenset(
    {
        "approve_reach",
        "create_thread",
        "get_message",
        "list_channels",
        "list_threads",
        "parse_link",
        "post",
        "read_channel",
        "read_thread",
        "rename_thread",
        "replace_channel_file",
        "search_messages",
        "send_direct_message",
        "send_message",
        "set_display_identity",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = ()
"""One description per name in `NAMES`, written from a read of the tool's code."""

DONE: Final[bool] = False
"""True once every name in `NAMES` is described."""
