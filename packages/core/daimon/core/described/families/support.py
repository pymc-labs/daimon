"""The tools `daimon.adapters.mcp.tools.support` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "support_channel_get",
        "support_channel_set",
        "support_limit_clear",
        "support_limit_list",
        "support_limit_set",
        "support_menu_get",
        "support_menu_set",
        "support_menu_use",
        "support_requests_list",
        "support_requests_settle",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    Described(
        tool=ToolDecl(
            "support_channel_get",
            "Show which channel the team's requests for help from a person go to.",
            OpDecl("read", "support_channel_get"),
        ),
        family="support",
        today=Today(sealed_exempt="reads"),
    ),
    # `_set_channel_impl` -> `support_changes.set_support_channel`: the workspace's own
    # channel, whose members then read each new request, in place of the default one.
    Described(
        tool=ToolDecl(
            "support_channel_set",
            "Choose which channel gets requests for help from a person, or use the default.",
            OpDecl(
                "configure",
                "support_channel_set",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="support",
        today=Today(sealed_exempt="tenant"),
    ),
    # `_clear_limit_impl` -> `support_changes.clear_limit`; it also declines the place's
    # pending requests at no charge.
    Described(
        tool=ToolDecl(
            "support_limit_clear",
            "Remove a limit on help from a person, and decline the requests still waiting there.",
            OpDecl(
                "configure",
                "support_limit_clear",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="support",
        today=Today(sealed_exempt="tenant"),
    ),
    Described(
        tool=ToolDecl(
            "support_limit_list",
            "List the limits on help from a person, with how much of each is used.",
            OpDecl("read", "support_limit_list"),
        ),
        family="support",
        today=Today(sealed_exempt="reads"),
    ),
    # `_set_limit_impl` -> `support_changes.set_limit`.
    Described(
        tool=ToolDecl(
            "support_limit_set",
            "Set how much help from a person the team, an agent, a channel or one person may use.",
            OpDecl(
                "configure",
                "support_limit_set",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="support",
        today=Today(sealed_exempt="tenant"),
    ),
    Described(
        tool=ToolDecl(
            "support_menu_get",
            "Show a menu of the kinds of help people can ask a person for.",
            OpDecl("read", "support_menu_get"),
        ),
        family="support",
        today=Today(sealed_exempt="reads"),
    ),
    # `_set_menu_impl` -> `support_changes.set_menu` or `remove_menu`; a menu may name the
    # workspace channel its requests go to, whose members then read them.
    Described(
        tool=ToolDecl(
            "support_menu_set",
            "Create, change or remove a menu of kinds of help, with their prices.",
            OpDecl(
                "configure",
                "support_menu_set",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="support",
        today=Today(sealed_exempt="tenant"),
    ),
    # `_use_menu_impl` -> `support_changes.set_menu_use`.
    Described(
        tool=ToolDecl(
            "support_menu_use",
            "Choose which help menu a channel, an agent or the whole team offers.",
            OpDecl(
                "configure",
                "support_menu_use",
                NOT_UNDOABLE,
                destination="target",
                opens_access=True,
            ),
        ),
        family="support",
        today=Today(sealed_exempt="tenant"),
    ),
    Described(
        tool=ToolDecl(
            "support_requests_list",
            "List requests for help from a person; by default only those still waiting.",
            OpDecl("read", "support_requests_list"),
        ),
        family="support",
        today=Today(sealed_exempt="reads"),
    ),
    # `_settle_request_impl` -> `support_changes.settle`: charges, refunds or declines.
    Described(
        tool=ToolDecl(
            "support_requests_settle",
            "Charge for a request for help from a person, or decline it.",
            OpDecl("write", "support_requests_settle", NOT_UNDOABLE, destination="target"),
        ),
        family="support",
        today=Today(sealed_exempt="tenant"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
