"""The tools `daimon.adapters.mcp.tools.repo_memory` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "repo_memory_delete",
        "repo_memory_list",
        "repo_memory_save",
        "repo_memory_view",
    }
)
"""Every tool of this family, as the built servers register them."""

_READ: Final = Today(sealed_exempt="reads")
_MEMORY: Final = Today(sealed_exempt=("memory"))

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `repo_memory_impl(operation="delete")` -> `delete_entry`.
    Described(
        tool=ToolDecl(
            "repo_memory_delete",
            "Forget a saved note about a GitHub repository.",
            OpDecl("write", "repo_memory_delete", NOT_UNDOABLE, destination="target"),
        ),
        family="repo_memory",
        today=_MEMORY,
        feature="repo_memory",
    ),
    Described(
        tool=ToolDecl(
            "repo_memory_list",
            "List the notes saved about a GitHub repository.",
            OpDecl("read", "repo_memory_list"),
        ),
        family="repo_memory",
        today=_READ,
        feature="repo_memory",
    ),
    # `repo_memory_impl(operation="save")` -> `save_entry`: a shared note or rule, or a
    # personal one only its maker sees.
    Described(
        tool=ToolDecl(
            "repo_memory_save",
            "Save a note or a standing rule about a GitHub repository for later conversations.",
            OpDecl("write", "repo_memory_save", NOT_UNDOABLE, destination="target"),
        ),
        family="repo_memory",
        today=_MEMORY,
        feature="repo_memory",
    ),
    Described(
        tool=ToolDecl(
            "repo_memory_view",
            "Read one saved note about a GitHub repository.",
            OpDecl("read", "repo_memory_view"),
        ),
        family="repo_memory",
        today=_READ,
        feature="repo_memory",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
