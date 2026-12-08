"""The tools `daimon.adapters.mcp.tools.support` registers."""

from typing import Final

from daimon.core.described.shape import Described

NAMES: Final[frozenset[str]] = frozenset(
    {
        "support_channel_get",
        "support_channel_set",
        "support_limit_clear",
        "support_limit_list",
        "support_limit_set",
        "support_menu_get",
        "support_menu_set",
        "support_menu_use",
        "support_requests_list",
        "support_requests_settle",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = ()
"""One description per name in `NAMES`, written from a read of the tool's code."""

DONE: Final[bool] = False
"""True once every name in `NAMES` is described."""
