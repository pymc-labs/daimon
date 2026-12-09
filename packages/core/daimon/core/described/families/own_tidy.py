"""The tools `daimon.adapters.mcp.tools.own_tidy` registers."""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "delete_post",
        "fix_post",
    }
)
"""Every tool of this family, as the built servers register them."""


_FIX_POST_REPLACES: Final = frozenset({"edit_message", "rename_thread", "archive_thread"})

_FIX_EDIT: Final = OpDecl("write", "fix_post_edit", NOT_UNDOABLE, destination="target")
_FIX_RENAME: Final = OpDecl("write", "fix_post_rename", NOT_UNDOABLE, destination="target")
_FIX_ARCHIVE: Final = OpDecl("write", "fix_post_archive", NOT_UNDOABLE, destination="target")


def _fix_post_part(args: Args) -> str:
    """`fix_post_impl` acts on the first of `text`, `rename` and `archive` given (it refuses
    more than one); none given cannot tell, so the edit, which replaces what people read."""
    if args.get("text") is not None:
        return "edit"
    if args.get("rename") is not None:
        return "rename"
    if args.get("archive") is not None:
        return "archive"
    return "edit"


def _fix_post_old_names(args: Args) -> frozenset[str]:
    """The older tool the first of `text`, `rename` and `archive` given stands for; with
    none given, any of them."""
    if args.get("text") is not None:
        return frozenset({"edit_message"})
    if args.get("rename") is not None:
        return frozenset({"rename_thread"})
    if args.get("archive") is not None:
        return frozenset({"archive_thread"})
    return _FIX_POST_REPLACES


DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `delete_post_impl`: only after the card (`require_delete_card`), then
    # `delete_message_for`, `delete_reply_for` or `delete_thread_for` (tools/tidy.py).
    Described(
        tool=ToolDecl(
            "delete_post",
            "Delete a post Daimon made, once the person approves.",
            OpDecl("write", "delete_post", NOT_UNDOABLE, destination="target"),
        ),
        family="own_tidy",
        today=Today(confirming="message", card="delete", sealed_exempt="live"),
        own_set="new",
        replaces=frozenset({"delete_message", "delete_reply", "delete_thread"}),
    ),
    # `fix_post_impl` -> `edit_message_for`, `rename_thread_on_platform` or
    # `archive_thread_for` (archive=False reopens the thread).
    Described(
        tool=ToolDecl(
            "fix_post",
            "Correct a post Daimon made, rename its thread or archive the thread.",
            _FIX_EDIT,
        ),
        family="own_tidy",
        today=Today(sealed_exempt="live"),
        parts=(
            Part("edit", _FIX_EDIT),
            Part("rename", _FIX_RENAME),
            Part("archive", _FIX_ARCHIVE),
        ),
        pick=_fix_post_part,
        old_names=_fix_post_old_names,
        samples=(
            {"message": "1234", "text": "Fixed text."},
            {"in": "#general", "rename": "Weekly notes"},
            {"message": "1234", "archive": True},
            {"message": "1234", "archive": False},
            {"message": "1234", "text": "Fixed text.", "rename": "Weekly notes"},
            {"message": "1234"},
            {},
        ),
        own_set="new",
        replaces=_FIX_POST_REPLACES,
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
