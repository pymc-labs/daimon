"""The tools `daimon.adapters.mcp.tools.promo_issuing` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "create_promo_code",
        "list_promo_codes",
        "revoke_promo_code",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `_create_promo_code_impl` -> `promo_store.insert_promo_code`: stores a deployment-wide
    # code and returns it once; any workspace's admin holding it can redeem it.
    Described(
        tool=ToolDecl(
            "create_promo_code",
            "Make a new promo code that adds credit to whichever team redeems it.",
            OpDecl("write", "create_promo_code", NOT_UNDOABLE, destination="anyone"),
        ),
        family="promo_issuing",
        today=Today(sealed_exempt="tenant"),
    ),
    Described(
        tool=ToolDecl(
            "list_promo_codes",
            "List the promo codes that were made, and how often each was used.",
            OpDecl("read", "list_promo_codes"),
        ),
        family="promo_issuing",
        today=Today(sealed_exempt="reads"),
    ),
    # `_revoke_promo_code_impl` -> `promo_store.revoke_promo_code`.
    Described(
        tool=ToolDecl(
            "revoke_promo_code",
            "Stop a promo code from being redeemed again.",
            OpDecl("write", "revoke_promo_code", NOT_UNDOABLE, destination="target"),
        ),
        family="promo_issuing",
        today=Today(sealed_exempt="tenant"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
