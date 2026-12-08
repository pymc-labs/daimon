"""The tools `daimon.adapters.mcp.tools.monitored_activity` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "get_monitored_conversation",
        "list_monitored_activity",
    }
)
"""Every tool of this family, as the built servers register them."""


# Both record the read in the audit log (`_audited`); that entry is the read's own trace,
# not a change to what is read, so both are reads.
DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "get_monitored_conversation",
            "Read one conversation people had with a monitored agent.",
            OpDecl("read", "get_monitored_conversation"),
        ),
        family="monitored_activity",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "list_monitored_activity",
            "List the conversations kept for a monitored agent, most recent first.",
            OpDecl("read", "list_monitored_activity"),
        ),
        family="monitored_activity",
        today=Today(sealed_exempt="reads"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
