"""What a tool says about itself, written once, so that one place can decide what it may do.

`decl` holds the declaration types: `ToolDecl` for a tool, `OpDecl` for what one call of it
does, its `OpEffect` and `OpDestination`, `UndoDecl` and `UndoHow` for how a change is
undone, and `DeclarationRefused` for a declaration that breaks a rule of its type. Import
them from this package; only the package itself imports `decl`.
"""

from daimon.core.extend.decl import (
    NOT_UNDOABLE,
    DeclarationRefused,
    OpDecl,
    OpDestination,
    OpEffect,
    ToolDecl,
    UndoDecl,
    UndoHow,
)

__all__ = [
    "NOT_UNDOABLE",
    "DeclarationRefused",
    "OpDecl",
    "OpDestination",
    "OpEffect",
    "ToolDecl",
    "UndoDecl",
    "UndoHow",
]
