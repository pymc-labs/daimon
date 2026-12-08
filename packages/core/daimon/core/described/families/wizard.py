"""The tools `daimon.adapters.mcp.tools.wizard` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "post_wizard",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `_post_wizard_impl` (tools/wizard.py): posts the form on the platform, then stores
    # its wizard session.
    Described(
        tool=ToolDecl(
            "post_wizard",
            "Post a step-by-step form in a channel for a person to fill in.",
            OpDecl("send", "post_wizard", NOT_UNDOABLE, destination="target"),
        ),
        family="wizard",
        today=Today(sealed_exempt="live"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
