"""The tools `daimon.adapters.mcp.tools.microsoft` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "connect_microsoft",
        "microsoft_get",
        "microsoft_search",
        "microsoft_send",
        "microsoft_write",
    }
)
"""Every tool of this family, as the built servers register them."""


# `microsoft_send_impl`: `POST /me/sendMail` or `POST /me/events` with attendees, from the
# person's own mailbox to any email address the call names.
_SEND_MAIL: Final = OpDecl("send", "microsoft_send_mail", NOT_UNDOABLE, destination="recipients")
_SEND_EVENT: Final = OpDecl("send", "microsoft_send_event", NOT_UNDOABLE, destination="recipients")


def send_part(args: Args) -> str:
    """`microsoft_send_impl` branches on `action`: `create_event` sends invites; mail, or no
    telling, is `mail`."""
    return "event" if args.get("action") == "create_event" else "mail"


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `connect_microsoft_impl` stores a ten-minute sign-in (`microsoft_sign_ins.create_sign_in`)
    # and posts its card to the caller's own chat with Daimon (`send_card_to_caller`).
    # Nothing is connected until that person signs in there.
    Described(
        tool=ToolDecl(
            "connect_microsoft",
            "Send a person a private card to connect their Microsoft 365 account.",
            OpDecl("send", "connect_microsoft", NOT_UNDOABLE, destination="target"),
        ),
        family="microsoft",
        today=Today(sealed_exempt="live"),
        feature="microsoft_365",
    ),
    # A GET of `.../content` in the person's 1:1 chat returns Microsoft's own short-lived
    # download link; Daimon mints nothing.
    Described(
        tool=ToolDecl(
            "microsoft_get",
            "Read a person's Microsoft 365 files, mail, calendar or notes, as them.",
            OpDecl("read", "microsoft_get"),
        ),
        family="microsoft",
        today=Today(sealed_exempt="reads"),
        feature="microsoft_365",
    ),
    # `POST /search/query` is Microsoft Graph's search; it changes nothing.
    Described(
        tool=ToolDecl(
            "microsoft_search",
            "Search a person's Microsoft 365 files, mail or calendar, as them.",
            OpDecl("read", "microsoft_search"),
        ),
        family="microsoft",
        today=Today(sealed_exempt="reads"),
        feature="microsoft_365",
    ),
    Described(
        tool=ToolDecl(
            "microsoft_send",
            "Send an email or a calendar invite from a person's Microsoft account.",
            _SEND_MAIL,
        ),
        family="microsoft",
        today=Today(confirming="action", card="microsoft_send", sealed_exempt="live"),
        parts=(Part("mail", _SEND_MAIL), Part("event", _SEND_EVENT)),
        pick=send_part,
        samples=(
            {"action": "send_mail", "to": ["a@example.com"], "subject": "s", "body": "b"},
            {"action": "create_event", "to": ["a@example.com"], "subject": "s", "body": "b"},
            {"to": ["a@example.com"], "subject": "s", "body": "b"},
        ),
        feature="microsoft_365",
    ),
    # `microsoft_write_impl`: POST, PATCH or PUT on the person's OneDrive, SharePoint, Excel
    # or OneNote, as them; those files keep their own readers.
    Described(
        tool=ToolDecl(
            "microsoft_write",
            "Change a person's Microsoft 365 files or notes, as them.",
            OpDecl("write", "microsoft_write", NOT_UNDOABLE, destination="target"),
        ),
        family="microsoft",
        today=Today(confirming="method", card="microsoft_write", sealed_exempt="live"),
        feature="microsoft_365",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
