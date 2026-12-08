"""The tools `daimon.adapters.mcp.tools.operator_token_renew` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "renew_operator_token",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "renew_operator_token",
            "Swap an integration's API key for a fresh one that lasts longer.",
            OpDecl(
                "configure",
                "renew_operator_token",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="operator_token_renew",
        today=Today(sealed_exempt=("own_token")),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
