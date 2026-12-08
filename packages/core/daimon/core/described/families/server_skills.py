"""The tools `daimon.adapters.mcp.tools.server_skills` registers."""

from typing import Final

from daimon.core.described.shape import Described

NAMES: Final[frozenset[str]] = frozenset(
    {
        "add_server_skill",
        "apply_server_skill_update",
        "approve_server_skill_update",
        "check_server_skill",
        "fork_server_skill",
        "set_server_skill_follow",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = ()
"""One description per name in `NAMES`, written from a read of the tool's code."""

DONE: Final[bool] = False
"""True once every name in `NAMES` is described."""
