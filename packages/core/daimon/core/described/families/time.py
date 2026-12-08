"""The tools `daimon.adapters.mcp.tools.time` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "convert",
        "now",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "convert", "Convert a time from one time zone to another.", OpDecl("read", "convert")
        ),
        family="time",
        today=Today(sealed_exempt="live"),
    ),
    Described(
        tool=ToolDecl("now", "Tell the current time in a time zone.", OpDecl("read", "now")),
        family="time",
        today=Today(sealed_exempt="reads"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
