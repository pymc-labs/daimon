"""The tools `daimon.adapters.mcp.tools.never_tag` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "set_never_tag",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `_set_never_tag_impl` -> `tag_opt_outs.set_opt_out` or `clear_opt_out`: the caller's
    # own preference, read by every post Daimon makes.
    Described(
        tool=ToolDecl(
            "set_never_tag",
            "Stop or resume Daimon tagging the person who asks.",
            OpDecl(
                "configure", "set_never_tag", NOT_UNDOABLE, destination="target", opens_access=True
            ),
        ),
        family="never_tag",
        today=Today(sealed_exempt="own"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
