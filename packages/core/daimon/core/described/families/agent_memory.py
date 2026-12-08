"""The tools `daimon.adapters.mcp.tools.agent_memory` registers."""

from typing import Final

from daimon.core.described.shape import Described

NAMES: Final[frozenset[str]] = frozenset(
    {
        "memory_create",
        "memory_delete",
        "memory_str_replace",
        "memory_view",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = ()
"""One description per name in `NAMES`, written from a read of the tool's code."""

DONE: Final[bool] = False
"""True once every name in `NAMES` is described."""
