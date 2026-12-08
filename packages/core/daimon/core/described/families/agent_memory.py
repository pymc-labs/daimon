"""The tools `daimon.adapters.mcp.tools.agent_memory` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "memory_create",
        "memory_delete",
        "memory_str_replace",
        "memory_view",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "memory_create",
            "Save a new note to an agent's memory.",
            OpDecl("write", "memory_create", NOT_UNDOABLE, destination="target"),
        ),
        family="agent_memory",
        today=Today(sealed_exempt="memory"),
    ),
    Described(
        tool=ToolDecl(
            "memory_delete",
            "Delete a note from an agent's memory.",
            OpDecl("write", "memory_delete", NOT_UNDOABLE, destination="target"),
        ),
        family="agent_memory",
        today=Today(sealed_exempt="memory"),
    ),
    Described(
        tool=ToolDecl(
            "memory_str_replace",
            "Change some words in a note in an agent's memory.",
            OpDecl("write", "memory_str_replace", NOT_UNDOABLE, destination="target"),
        ),
        family="agent_memory",
        today=Today(sealed_exempt="memory"),
    ),
    Described(
        tool=ToolDecl(
            "memory_view",
            "Read a note in an agent's memory, or list its notes.",
            OpDecl("read", "memory_view"),
        ),
        family="agent_memory",
        today=Today(sealed_exempt="reads"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
