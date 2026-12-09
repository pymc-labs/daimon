"""The tools `daimon.adapters.mcp.tools.demo_workspace` registers.

The rename's declaration here is the one the change runner takes: `daimon.data.demo_edit`
declares this very object (`RENAME_DAY`), so the tool is declared once.
"""

from typing import Final

from daimon.core.described.facts import Today
from daimon.core.described.shape import Described
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl, UndoDecl

NAMES: Final[frozenset[str]] = frozenset(
    {
        "read_demo_records",
        "rename_demo_record",
        "undo_change",
    }
)
"""Every tool of this family, as the built servers register them."""

_EDIT: Final = Today(sealed_exempt="demo_edit")

DESCRIPTIONS: Final[tuple[Described, ...]] = (
    # `read_for_caller` -> the data store's read entry, under the asking person's audience.
    Described(
        tool=ToolDecl(
            "read_demo_records",
            "Read saved days of the demo chat that the person asking may read here.",
            OpDecl("read", "read_demo_records"),
        ),
        family="demo_workspace",
        today=Today(sealed_exempt="reads"),
        feature="demo_workspace",
    ),
    # `rename_for_caller` -> `run_change` with `RenameDay`: the day's `title_override`, which
    # everyone who may read the day reads; its undo puts the old title back.
    Described(
        tool=ToolDecl(
            name="rename_demo_record",
            summary="Give a saved day of the demo chat a new title.",
            op=OpDecl("write", "rename", UndoDecl("restore"), destination="target"),
        ),
        family="demo_workspace",
        today=_EDIT,
        feature="demo_workspace",
    ),
    # `undo_for_caller` -> by the journal row's tool: `undo_change` with `RenameDay` puts the
    # title a rename replaced back; `take_down.press` takes a read-only notebook down. For the
    # person who made it; an undo is never undone. No feature: a notebook is undone with the
    # demo chat off, and the tool is registered only with a data store.
    Described(
        tool=ToolDecl(
            "undo_change",
            "Undo a change made for the person asking.",
            OpDecl("write", "undo_change", NOT_UNDOABLE, destination="target"),
        ),
        family="demo_workspace",
        today=_EDIT,
    ),
)
"""One description per name in `NAMES`, written from a read of the tool's code."""
