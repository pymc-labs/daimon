"""The tools `daimon.adapters.mcp.tools.tidy` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "archive_thread",
        "delete_message",
        "delete_reply",
        "delete_thread",
        "edit_message",
    }
)
"""Every tool of this family, as the built servers register them."""


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `archive_thread_for` -> `_archive_thread_impl` (tools/discord/_tidy.py).
    Described(
        tool=ToolDecl(
            "archive_thread",
            "Archive a thread Daimon opened, keeping its messages readable.",
            OpDecl("write", "archive_thread", NOT_UNDOABLE, destination="target"),
        ),
        family="tidy",
        today=Today(sealed_exempt="live"),
        own_set="old",
    ),
    # `delete_message_for` -> the platform's delete of one of the agent's own posts.
    Described(
        tool=ToolDecl(
            "delete_message",
            "Delete one message Daimon posted.",
            OpDecl("write", "delete_message", NOT_UNDOABLE, destination="target"),
        ),
        family="tidy",
        today=Today(sealed_exempt="live"),
        own_set="old",
    ),
    # `delete_reply_for` -> every message and card of one of the agent's replies.
    Described(
        tool=ToolDecl(
            "delete_reply",
            "Delete a whole reply Daimon posted, with its cards.",
            OpDecl("write", "delete_reply", NOT_UNDOABLE, destination="target"),
        ),
        family="tidy",
        today=Today(sealed_exempt="live"),
        own_set="old",
    ),
    # `delete_thread_for` -> the agent's own messages in a thread it opened.
    Described(
        tool=ToolDecl(
            "delete_thread",
            "Remove Daimon's own messages from a thread it opened.",
            OpDecl("write", "delete_thread", NOT_UNDOABLE, destination="target"),
        ),
        family="tidy",
        today=Today(sealed_exempt="live"),
        own_set="old",
    ),
    # `edit_message_for` -> the platform's edit of one of the agent's own posts.
    Described(
        tool=ToolDecl(
            "edit_message",
            "Change the text of a message Daimon posted.",
            OpDecl("write", "edit_message", NOT_UNDOABLE, destination="target"),
        ),
        family="tidy",
        today=Today(sealed_exempt="live"),
        own_set="old",
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
