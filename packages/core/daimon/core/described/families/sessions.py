"""The tools `daimon.adapters.mcp.tools.sessions` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "get_session",
        "list_session_events",
        "list_sessions",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "get_session",
            "Look up one of your conversations with an agent.",
            OpDecl("read", "get_session"),
        ),
        family="sessions",
        today=Today(sealed_exempt="reads", hub_exempt=True),
    ),
    Described(
        tool=ToolDecl(
            "list_session_events",
            "Read what happened in one of your conversations with an agent.",
            OpDecl("read", "list_session_events"),
        ),
        family="sessions",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "list_sessions",
            "List your conversations with the team's agents.",
            OpDecl("read", "list_sessions"),
        ),
        family="sessions",
        today=Today(sealed_exempt="reads"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
