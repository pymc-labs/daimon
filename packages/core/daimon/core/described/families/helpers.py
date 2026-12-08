"""The tools `daimon.adapters.mcp.tools.helpers` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "ask_helper",
        "list_helpers",
        "wait_for_helpers",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `_ask_helper_impl` -> `helper_asks.create_ask`: an ask the turn's process runs on the
    # helper agent, with the passed files behind the ask's files link.
    Described(
        tool=ToolDecl(
            "ask_helper",
            "Ask a helper agent to do part of the work and get its reply.",
            OpDecl("publish", "ask_helper", NOT_UNDOABLE, destination="anyone", opens_access=True),
        ),
        family="helpers",
        today=Today(sealed_exempt="turn"),
    ),
    Described(
        tool=ToolDecl(
            "list_helpers",
            "List the helper agents that may be asked for help in this reply.",
            OpDecl("read", "list_helpers"),
        ),
        family="helpers",
        today=Today(sealed_exempt="reads"),
    ),
    # `_wait_for_helpers_impl` polls `helper_asks.list_asks`; it writes nothing.
    Described(
        tool=ToolDecl(
            "wait_for_helpers",
            "Wait for the helper agents' replies.",
            OpDecl("read", "wait_for_helpers"),
        ),
        family="helpers",
        today=Today(sealed_exempt="turn"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
