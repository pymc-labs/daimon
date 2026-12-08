"""The tools `daimon.adapters.mcp.tools.web_people` registers."""

from typing import Final

from daimon.core.described.shape import Described

NAMES: Final[frozenset[str]] = frozenset(
    {
        "get_web_person",
        "list_agent_web_access",
        "list_web_groups",
        "list_web_people",
        "set_agent_web_access",
        "update_web_person",
    }
)
"""Every tool of this family, as the built servers register them."""

DESCRIPTIONS: Final[tuple[Described, ...]] = ()
"""One description per name in `NAMES`, written from a read of the tool's code."""

DONE: Final[bool] = False
"""True once every name in `NAMES` is described."""
