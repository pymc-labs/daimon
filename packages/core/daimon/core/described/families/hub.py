"""The tools `daimon.adapters.mcp.tools.hub` registers.

The hub registers seven more tools under names the main server also registers; each is
described in the family of the main server's module: `agent_chat`, and `sessions` for
`get_session`."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "describe_daimon",
        "list_daimons",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "describe_daimon",
            "Describe one Daimon you can reach: its role, its skills and the team it belongs to.",
            OpDecl("read", "describe_daimon"),
        ),
        family="hub",
        today=Today(hub_exempt=True),
    ),
    Described(
        tool=ToolDecl(
            "list_daimons",
            "List every Daimon you can reach, in every team you belong to.",
            OpDecl("read", "list_daimons"),
        ),
        family="hub",
        today=Today(hub_exempt=True),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
