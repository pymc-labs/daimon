"""The tools `daimon.adapters.mcp.tools.github_connect` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "github_connect",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `_github_connect_impl`: an admin or owner naming a connected repo gets `stage_grant`
    # (read and write for the agent) at once; otherwise a single-use Connect GitHub link
    # is minted and its card posted, and a member's ask is recorded for an admin.
    Described(
        tool=ToolDecl(
            "github_connect",
            "Give an agent access to a GitHub repository, or post a button to connect one.",
            OpDecl(
                "configure",
                "github_connect",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="github_connect",
        today=Today(sealed_exempt=("card")),
        feature="github",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
