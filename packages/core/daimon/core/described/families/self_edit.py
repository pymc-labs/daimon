"""The tools `daimon.adapters.mcp.tools.self_edit` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "self_delete_file",
        "self_list_files",
        "self_read_file",
        "self_write_file",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "self_delete_file",
            "Remove one of the agent's own saved keys.",
            OpDecl("configure", "self_delete_file", NOT_UNDOABLE, destination="target"),
        ),
        family="self_edit",
        today=Today(sealed_exempt="memory"),
    ),
    Described(
        tool=ToolDecl(
            "self_list_files",
            "List the names of the agent's own saved keys, never their values.",
            OpDecl("read", "self_list_files"),
        ),
        family="self_edit",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "self_read_file",
            "Check whether the agent has a saved key by that name, and when it was set.",
            OpDecl("read", "self_read_file"),
        ),
        family="self_edit",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "self_write_file",
            "Save a new key for the agent to use with a service.",
            OpDecl(
                "configure",
                "self_write_file",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="self_edit",
        today=Today(sealed_exempt="memory"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
