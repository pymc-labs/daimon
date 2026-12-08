"""The tools `daimon.adapters.mcp.tools.models` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "list_models",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "list_models",
            "List the models an agent here can use, with their prices.",
            OpDecl("read", "list_models"),
        ),
        family="models",
        today=Today(sealed_exempt="reads"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
