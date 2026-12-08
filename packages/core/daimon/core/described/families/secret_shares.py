"""The tools `daimon.adapters.mcp.tools.secret_shares` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "share_secret_with",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `share_secret_with_impl` -> `secret_share_flow.offer_share`: stores an encrypted copy
    # of the agent's saved key and posts a Reveal card to a server member's DMs (a Send
    # card to the asker first when an admin names someone else). The member then reads a
    # key kept in Daimon that they could not read before.
    Described(
        tool=ToolDecl(
            "share_secret_with",
            "Send one of an agent's saved keys to a person's direct messages, to reveal once.",
            OpDecl(
                "send", "share_secret_with", NOT_UNDOABLE, destination="target", opens_access=True
            ),
        ),
        family="secret_shares",
        today=Today(sealed_exempt="live"),
        feature="secret_sharing",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
