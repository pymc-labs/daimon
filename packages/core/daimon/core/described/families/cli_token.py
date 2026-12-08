"""The tools `daimon.adapters.mcp.tools.cli_token` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "get_cli_token",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "get_cli_token",
            "Get a short-lived sign-in for the Google command line, from the agent's linked "
            "account.",
            OpDecl("write", "get_cli_token", NOT_UNDOABLE, destination="target"),
        ),
        family="cli_token",
        today=Today(sealed_exempt="reads"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
