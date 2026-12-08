"""The tools `daimon.adapters.mcp.tools.propagation` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "clear_agent_default",
        "explain_agent_resolution",
        "set_agent_default",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "clear_agent_default",
            "Remove the agent chosen for a channel, or for everywhere, so the wider choice "
            "answers there.",
            # The channel falls back to the wider default, which can be another agent on
            # another model provider (`channel_changes`), so it can open access.
            OpDecl(
                "configure",
                "clear_agent_default",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="propagation",
        today=Today(setter=True),
    ),
    Described(
        tool=ToolDecl(
            "explain_agent_resolution",
            "Show which agent answers in a channel, the environment it works in, and why.",
            OpDecl("read", "explain_agent_resolution"),
        ),
        family="propagation",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "set_agent_default",
            "Make an agent answer in a channel, or everywhere.",
            OpDecl(
                "configure",
                "set_agent_default",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="propagation",
        today=Today(setter=True),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
