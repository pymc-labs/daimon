"""The tools `daimon.adapters.mcp.tools.github_app` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "post_github_app_install_link",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `_post_app_install_link_impl`: posts a button opening GitHub's app install page in the
    # channel; nothing is stored.
    Described(
        tool=ToolDecl(
            "post_github_app_install_link",
            "Post a button in the channel that opens GitHub's page for installing the app.",
            OpDecl("send", "post_github_app_install_link", NOT_UNDOABLE, destination="target"),
        ),
        family="github_app",
        today=Today(sealed_exempt=("live")),
        feature="github",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
