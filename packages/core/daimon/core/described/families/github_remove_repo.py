"""The tools `daimon.adapters.mcp.tools.github_remove_repo` registers."""

from typing import Final

from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "remove_repo",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `remove_repo_impl` -> `remove_agent_repo`: the repo leaves this agent's list.
    Described(
        tool=ToolDecl(
            "remove_repo",
            "Take a GitHub repository away from one agent.",
            OpDecl("configure", "remove_repo", NOT_UNDOABLE, destination="target"),
        ),
        family="github_remove_repo",
        feature="github",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
