"""The tools `daimon.adapters.mcp.tools.agent_coding_keys` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "list_coding_keys",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "list_coding_keys",
            "List the access keys coding apps use that still work, without showing their secrets.",
            OpDecl("read", "list_coding_keys"),
        ),
        family="agent_coding_keys",
        today=Today(sealed_exempt="reads"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
