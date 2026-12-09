"""The tools `daimon.adapters.mcp.tools.channels` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "approve_reach",
        "create_thread",
        "get_message",
        "list_channels",
        "list_threads",
        "parse_link",
        "post",
        "read_channel",
        "read_thread",
        "rename_thread",
        "replace_channel_file",
        "search_messages",
        "send_direct_message",
        "send_message",
        "set_display_identity",
    }
)
"""Every tool of this family, as the built servers register them."""


_POST_MESSAGE: Final = OpDecl("send", "post_message", NOT_UNDOABLE, destination="target")
_POST_THREAD: Final = OpDecl("send", "post_thread", NOT_UNDOABLE, destination="target")


def _post_part(args: Args) -> str:
    """`post_for`: an empty or missing `new_thread` posts a message; a title opens a thread."""
    return "thread" if args.get("new_thread") else "message"


def _post_old_names(args: Args) -> frozenset[str]:
    """The older tool a call stands for: `create_thread` with a `new_thread` title, else
    `send_message`."""
    return frozenset({"create_thread" if args.get("new_thread") else "send_message"})


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `approve_reach_impl` -> `approve` (tools/_outbound.py): after the card's Approve,
    # saves the wider reach plan on the turn's tally, so the agent may post past its limit.
    Described(
        tool=ToolDecl(
            "approve_reach",
            "Ask the person to approve posting to more places than one reply usually may.",
            OpDecl("write", "approve_reach", NOT_UNDOABLE, destination="target", opens_access=True),
        ),
        family="channels",
        today=Today(confirming="threads", card="reach", sealed_exempt="live"),
    ),
    # `create_threads` -> the platform's create-thread call (tools/channels.py).
    Described(
        tool=ToolDecl(
            "create_thread",
            "Start a new thread in a channel with a first message.",
            OpDecl("send", "create_thread", NOT_UNDOABLE, destination="target"),
        ),
        family="channels",
        today=Today(sealed_exempt="live"),
        own_set="old",
    ),
    Described(
        tool=ToolDecl(
            "get_message",
            "Read one message from a channel or thread.",
            OpDecl("read", "get_message"),
        ),
        family="channels",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "list_channels",
            "List the channels here that Daimon can see.",
            OpDecl("read", "list_channels"),
        ),
        family="channels",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "list_threads", "List the threads in a channel.", OpDecl("read", "list_threads")
        ),
        family="channels",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "parse_link",
            "Work out which channel, thread or message a link points to.",
            OpDecl("read", "parse_link"),
        ),
        family="channels",
        today=Today(sealed_exempt="reads"),
    ),
    # `post_for` -> `send_messages` or `create_threads` (tools/channels.py).
    Described(
        tool=ToolDecl(
            "post",
            "Post a message, or start a new thread, in one of the team's channels or threads.",
            _POST_MESSAGE,
        ),
        family="channels",
        today=Today(sealed_exempt="live"),
        parts=(Part("message", _POST_MESSAGE), Part("thread", _POST_THREAD)),
        pick=_post_part,
        old_names=_post_old_names,
        samples=(
            {"to": "#general", "text": "Done."},
            {"to": "#general", "text": "Notes inside.", "new_thread": "Weekly notes"},
            {"to": "#general", "text": "Done.", "new_thread": ""},
            {},
        ),
        own_set="new",
        replaces=frozenset({"send_message", "create_thread"}),
    ),
    Described(
        tool=ToolDecl(
            "read_channel", "Read the messages in a channel.", OpDecl("read", "read_channel")
        ),
        family="channels",
        today=Today(sealed_exempt="reads"),
    ),
    Described(
        tool=ToolDecl(
            "read_thread", "Read the messages in a thread.", OpDecl("read", "read_thread")
        ),
        family="channels",
        today=Today(sealed_exempt="reads"),
    ),
    # `rename_thread_on_platform` -> `_rename_thread_impl` (tools/discord).
    Described(
        tool=ToolDecl(
            "rename_thread",
            "Give a thread a new title.",
            OpDecl("write", "rename_thread", NOT_UNDOABLE, destination="target"),
        ),
        family="channels",
        today=Today(sealed_exempt="live"),
        own_set="old",
    ),
    # `_teams_replace_file_impl` (tools/teams/_send.py): a new version of a channel file.
    Described(
        tool=ToolDecl(
            "replace_channel_file",
            "Save an edited file over a file in a Teams channel as its new version.",
            OpDecl("write", "replace_channel_file", NOT_UNDOABLE, destination="target"),
        ),
        family="channels",
        today=Today(sealed_exempt="live"),
    ),
    Described(
        tool=ToolDecl(
            "search_messages",
            "Search the messages in the channels Daimon can see.",
            OpDecl("read", "search_messages"),
        ),
        family="channels",
        today=Today(sealed_exempt="reads"),
    ),
    # `send_direct_message_impl` (tools/direct_messages.py): a DM to a member of this
    # workspace only.
    Described(
        tool=ToolDecl(
            "send_direct_message",
            "Send a private message to a member of the team.",
            OpDecl("send", "send_direct_message", NOT_UNDOABLE, destination="target"),
        ),
        family="channels",
        today=Today(sealed_exempt="live"),
    ),
    # `send_messages` -> the platform's send call (tools/channels.py).
    Described(
        tool=ToolDecl(
            "send_message",
            "Post a message, with files if given, in a channel or thread.",
            OpDecl("send", "send_message", NOT_UNDOABLE, destination="target"),
        ),
        family="channels",
        today=Today(sealed_exempt="live"),
        own_set="old",
    ),
    # `_set_display_identity_impl` (tools/discord/_identity.py): edits the bot's own member
    # in the server, its nickname and avatar.
    Described(
        tool=ToolDecl(
            "set_display_identity",
            "Change the name or picture Daimon shows in this Discord server.",
            OpDecl("configure", "set_display_identity", NOT_UNDOABLE, destination="target"),
        ),
        family="channels",
        today=Today(setter=True, sealed_exempt="live"),
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
