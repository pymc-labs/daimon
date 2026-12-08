"""The tools `daimon.adapters.mcp.tools.hub` registers.

The hub registers seven more tools under names the main server also registers; each is
described in the family of the main server's module: `agent_chat`, and `sessions` for
`get_session`."""

from typing import Final

from daimon.core.described.shape import Described

NAMES: Final[frozenset[str]] = frozenset(
    {
        "describe_daimon",
        "list_daimons",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = ()
"""One description per name in `NAMES`, written from a read of the tool's code."""

DONE: Final[bool] = False
"""True once every name in `NAMES` is described."""
