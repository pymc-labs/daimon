"""The tools `daimon.adapters.mcp.tools.github_requests` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "request_github_access",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `request_github_access_impl`: `request_access` records the request and its cards go
    # to the admins (`deliver_shared_admin_card`) or privately to the asker.
    Described(
        tool=ToolDecl(
            "request_github_access",
            "Ask an admin to give this agent access to a GitHub repository.",
            OpDecl("send", "request_github_access", NOT_UNDOABLE, destination="target"),
        ),
        family="github_requests",
        today=Today(sealed_exempt=("card")),
        feature="github",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
