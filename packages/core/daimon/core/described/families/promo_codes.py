"""The tools `daimon.adapters.mcp.tools.promo_codes` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "redeem_promo_code",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `_redeem_promo_code_impl` -> `promo_credit.redeem_promo_code`: adds the code's credit
    # to the workspace's balance.
    Described(
        tool=ToolDecl(
            "redeem_promo_code",
            "Add credit to the team's balance with a promo code.",
            OpDecl("write", "redeem_promo_code", NOT_UNDOABLE, destination="target"),
        ),
        family="promo_codes",
        today=Today(sealed_exempt="tenant"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
