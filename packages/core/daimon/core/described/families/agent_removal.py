"""The tools `daimon.adapters.mcp.tools.agent_removal` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "detach_mcp_server",
        "list_agent_keys",
        "remove_agent_key",
        "remove_skill",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "detach_mcp_server",
            "Disconnect an outside service from an agent and forget its saved key.",
            OpDecl("configure", "detach_mcp_server", NOT_UNDOABLE, destination="target"),
        ),
        family="agent_removal",
        today=Today(setter=True),
    ),
    Described(
        tool=ToolDecl(
            "list_agent_keys",
            "List the names of the keys an agent has saved, never their values.",
            OpDecl("read", "list_agent_keys"),
        ),
        family="agent_removal",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "remove_agent_key",
            "Remove a saved key from an agent.",
            OpDecl("configure", "remove_agent_key", NOT_UNDOABLE, destination="target"),
        ),
        family="agent_removal",
        today=Today(setter=True),
    ),
    Described(
        tool=ToolDecl(
            "remove_skill",
            "Stop an agent using one of its skills.",
            OpDecl("configure", "remove_skill", NOT_UNDOABLE, destination="target"),
        ),
        family="agent_removal",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
