"""The tools `daimon.adapters.mcp.tools.admins` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "grant_admin",
        "list_admins",
        "revoke_admin",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "grant_admin",
            "Make a person or a role a Daimon admin.",
            OpDecl(
                "configure", "grant_admin", NOT_UNDOABLE, destination="target", opens_access=True
            ),
        ),
        family="admins",
        today=Today(setter=True, sealed_exempt="tenant"),
    ),
    Described(
        tool=ToolDecl(
            "list_admins",
            "List who has been made a Daimon admin.",
            OpDecl("read", "list_admins"),
        ),
        family="admins",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "revoke_admin",
            "Take away someone's Daimon admin role.",
            OpDecl("configure", "revoke_admin", NOT_UNDOABLE, destination="target"),
        ),
        family="admins",
        today=Today(setter=True, sealed_exempt="tenant"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
