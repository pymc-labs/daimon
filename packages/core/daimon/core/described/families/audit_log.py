"""The tools `daimon.adapters.mcp.tools.audit_log` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "list_audit_kinds",
        "list_audit_log",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "list_audit_kinds",
            "List the kinds of entry in the team's record of changes.",
            OpDecl("read", "list_audit_kinds"),
        ),
        family="audit_log",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "list_audit_log",
            "Show the team's record of who changed what, and when.",
            OpDecl("read", "list_audit_log"),
        ),
        family="audit_log",
        today=Today(sealed_exempt="reads"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
