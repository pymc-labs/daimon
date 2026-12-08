"""The tools `daimon.adapters.mcp.tools.web_invites` registers."""

from typing import Final

from daimon.core.described.shape import Described

NAMES: Final[frozenset[str]] = frozenset(
    {
        "create_web_invite",
        "issue_visitor_link",
        "list_web_invites",
        "revoke_web_link",
        "set_web_invite_files",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = ()
"""One description per name in `NAMES`, written from a read of the tool's code."""

DONE: Final[bool] = False
"""True once every name in `NAMES` is described."""
