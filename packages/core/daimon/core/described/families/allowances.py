"""The tools `daimon.adapters.mcp.tools.allowances` registers."""

from typing import Final

from daimon.core.described.shape import Described

NAMES: Final[frozenset[str]] = frozenset(
    {
        "create_allowance",
        "delete_allowance",
        "list_allowances",
        "set_allowance_amount",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = ()
"""One description per name in `NAMES`, written from a read of the tool's code."""

DONE: Final[bool] = False
"""True once every name in `NAMES` is described."""
