"""The tools `daimon.adapters.mcp.tools.agents` registers."""

from typing import Final

from daimon.core.described.shape import Described

NAMES: Final[frozenset[str]] = frozenset(
    {
        "archive_agent",
        "attach_mcp_server",
        "create_agent",
        "fork_agent",
        "get_agent",
        "list_agents",
        "request_agent_backend_switch",
        "set_agent_backend",
        "set_agent_builtin_tool",
        "update_agent",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = ()
"""One description per name in `NAMES`, written from a read of the tool's code."""

DONE: Final[bool] = False
"""True once every name in `NAMES` is described."""
