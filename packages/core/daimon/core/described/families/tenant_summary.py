"""The tools `daimon.adapters.mcp.tools.tenant_summary` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "get_tenant_summary",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "get_tenant_summary",
            "Show the team's billing and setup, channel by channel.",
            OpDecl("read", "get_tenant_summary"),
        ),
        family="tenant_summary",
        today=Today(sealed_exempt="reads"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
