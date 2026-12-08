"""The tools `daimon.adapters.mcp.tools.here` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "where_am_i",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "where_am_i",
            "Say which agent answers here and which rules apply in this conversation.",
            OpDecl("read", "where_am_i"),
        ),
        family="here",
        today=Today(sealed_exempt="reads"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
