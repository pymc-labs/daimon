"""The tools `daimon.adapters.mcp.tools.agent_edits` registers."""

from typing import Final

from daimon.core.described.shape import Described

NAMES: Final[frozenset[str]] = frozenset(
    {
        "resync_agent_skills",
        "revert_agent",
        "save_agent_skill_files",
        "set_agent_helpers",
        "set_agent_owners",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = ()
"""One description per name in `NAMES`, written from a read of the tool's code."""

DONE: Final[bool] = False
"""True once every name in `NAMES` is described."""
