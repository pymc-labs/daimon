"""The tools `daimon.adapters.mcp.tools.setup_target` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "set_setup_target",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "set_setup_target",
            "Choose which agent this setup conversation is setting up.",
            OpDecl("configure", "set_setup_target", NOT_UNDOABLE, destination="target"),
        ),
        family="setup_target",
        today=Today(setter=True),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
