"""The tools `daimon.adapters.mcp.tools.agent_chat` registers."""

from typing import Final

from daimon.core.described.shape import Described

NAMES: Final[frozenset[str]] = frozenset(
    {
        "archive_my_session",
        "ask",
        "await_turn",
        "cancel_turn",
        "continue_turn",
        "deliver_turn_charts",
        "describe_agent",
        "get_my_session",
        "get_turn_cost",
        "list_events",
        "list_my_sessions",
        "start_turn",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = ()
"""One description per name in `NAMES`, written from a read of the tool's code."""

DONE: Final[bool] = False
"""True once every name in `NAMES` is described."""
