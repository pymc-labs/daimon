"""The tools `daimon.adapters.mcp.tools.github_working_repo` registers."""

from typing import Final

from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "set_working_repo",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `set_working_repo_impl` -> `set_working_repo`: one repo already on the agent's list
    # goes in its files, or none.
    Described(
        tool=ToolDecl(
            "set_working_repo",
            "Choose which of an agent's GitHub repositories it keeps in its files.",
            OpDecl("configure", "set_working_repo", NOT_UNDOABLE, destination="target"),
        ),
        family="github_working_repo",
        feature="github",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
