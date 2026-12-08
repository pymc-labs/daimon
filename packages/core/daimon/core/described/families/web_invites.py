"""The tools `daimon.adapters.mcp.tools.web_invites` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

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


_REVOKE_INVITE: Final = OpDecl(
    "configure", "revoke_web_link_invite", NOT_UNDOABLE, destination="target"
)
_REVOKE_SIGN_IN: Final = OpDecl(
    "write", "revoke_web_link_sign_in_links", NOT_UNDOABLE, destination="target"
)
_FILES_OFF: Final = OpDecl(
    "configure", "set_web_invite_files_off", NOT_UNDOABLE, destination="target"
)
_FILES_ON: Final = OpDecl(
    "configure", "set_web_invite_files_on", NOT_UNDOABLE, destination="target", opens_access=True
)


def revoke_part(args: Args) -> str:
    """`_revoke_impl`: `kind="visitor_link"` revokes a person's sign-in links; an invite, or
    no telling, is `invite`."""
    return "sign_in_links" if args.get("kind") == "visitor_link" else "invite"


def invite_files_part(args: Args) -> str:
    """`web_admin.set_invite_files`: `allow=False` turns files off; anything else may turn
    them on."""
    return "off" if args.get("allow") is False else "on"


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `_create_impl` -> `web_admin.create_invite` -> `issue_link` stores a one-time invite
    # token; the link goes to the caller's direct messages (`send_privately`). The web
    # app's `/api/invites/{token}/accept` (adapters/web/invites.py) joins whoever holds it,
    # with no check of the email, as a member or a visitor with the invite's credit.
    Described(
        tool=ToolDecl(
            "create_web_invite",
            "Make a web app invitation for an email address and send you its join link privately.",
            OpDecl(
                "configure",
                "create_web_invite",
                NOT_UNDOABLE,
                destination="anyone",
                opens_access=True,
            ),
        ),
        family="web_invites",
        today=Today(sealed_exempt="tenant"),
        feature="web_awareness",
    ),
    # `_issue_link_impl` -> `web_admin.issue_sign_in_link` stores a one-time sign-in token
    # for a visitor, sent to the caller's direct messages; whoever opens it is signed in as
    # that visitor (`_sign_in` in adapters/web/invites.py).
    Described(
        tool=ToolDecl(
            "issue_visitor_link",
            "Make a one-time sign-in link for a visitor and send it to you privately.",
            OpDecl(
                "write", "issue_visitor_link", NOT_UNDOABLE, destination="anyone", opens_access=True
            ),
        ),
        family="web_invites",
        today=Today(sealed_exempt="tenant"),
        feature="web_awareness",
    ),
    Described(
        tool=ToolDecl(
            "list_web_invites",
            "List the web app's invites, and whether each is open, accepted or expired.",
            OpDecl("read", "list_web_invites"),
        ),
        family="web_invites",
        today=Today(sealed_exempt="reads"),
        feature="web_awareness",
    ),
    # `_revoke_impl` -> `web_admin.revoke_invite` or `web_admin.revoke_sign_in_link`.
    Described(
        tool=ToolDecl(
            "revoke_web_link",
            "Cancel a web app invite, or a person's open sign-in links.",
            _REVOKE_INVITE,
        ),
        family="web_invites",
        today=Today(confirming="kind", card="carded", sealed_exempt="tenant"),
        parts=(Part("invite", _REVOKE_INVITE), Part("sign_in_links", _REVOKE_SIGN_IN)),
        pick=revoke_part,
        samples=(
            {"kind": "invite", "id": "i"},
            {"kind": "visitor_link", "id": "p"},
            {"id": "i"},
        ),
        feature="web_awareness",
    ),
    # `_files_impl` -> `web_admin.set_invite_files` (`web_invites.set_allow_files`).
    Described(
        tool=ToolDecl(
            "set_web_invite_files",
            "Let visitors who came in through an invite attach files, or stop them.",
            _FILES_ON,
        ),
        family="web_invites",
        today=Today(sealed_exempt="tenant"),
        parts=(Part("off", _FILES_OFF), Part("on", _FILES_ON)),
        pick=invite_files_part,
        samples=(
            {"invite_id": "i", "allow": False},
            {"invite_id": "i", "allow": True},
            {"invite_id": "i"},
        ),
        feature="web_awareness",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
