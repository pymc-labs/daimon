"""The tools `daimon.adapters.mcp.tools.allowances` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "create_allowance",
        "delete_allowance",
        "list_allowances",
        "set_allowance_amount",
    }
)
"""Every tool of this family, as the built servers register them."""


# An allowance decides whether a person may run a turn at all (`daimon.core.allowances`):
# a visitor with none is blocked, and a spent allowance or cap blocks anyone it governs.
# Adding one, raising it or removing one can each let a blocked person in, so each opens
# access.
DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `_create_impl` -> `web_allowances.create_allowance`.
    Described(
        tool=ToolDecl(
            "create_allowance",
            "Set how much a person, a group or an invited guest may spend, or a monthly cap.",
            OpDecl(
                "configure",
                "create_allowance",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="allowances",
        today=Today(sealed_exempt="tenant"),
    ),
    # `_delete_impl` -> `web_allowances.delete_allowance`.
    Described(
        tool=ToolDecl(
            "delete_allowance",
            "Remove a spending allowance or cap.",
            OpDecl(
                "configure",
                "delete_allowance",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="allowances",
        today=Today(confirming="allowance_id", card="carded", sealed_exempt="tenant"),
    ),
    Described(
        tool=ToolDecl(
            "list_allowances",
            "List the team's spending allowances and caps.",
            OpDecl("read", "list_allowances"),
        ),
        family="allowances",
        today=Today(sealed_exempt="reads"),
    ),
    # `_set_impl` -> `web_allowances.set_allowance_amount`.
    Described(
        tool=ToolDecl(
            "set_allowance_amount",
            "Change the amount of a spending allowance or cap.",
            OpDecl(
                "configure",
                "set_allowance_amount",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="allowances",
        today=Today(sealed_exempt="tenant"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
