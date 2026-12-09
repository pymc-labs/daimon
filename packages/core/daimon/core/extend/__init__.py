"""What a tool says about itself, written once, so that one place can decide what it may do.

Two kinds of declaration live here, kept apart. `decl` holds Daimon's own tools: `ToolDecl`
for a tool, `OpDecl` for what one call of it does, its `OpEffect` and `OpDestination`,
`UndoDecl` and `UndoHow` for how a change is undone, and `DeclarationRefused` for a
declaration that breaks a rule of its type.

`addons` is the add-on interface: a package installed beside Daimon declares a read-only
tool family (`FamilyDecl`) under the entry-point group `GROUP`, and `installed()` is what
this process loaded. An add-on imports nothing of Daimon's but this package, which
re-exports what it needs from elsewhere: `TenantId`, and Pydantic's `BaseModel`. Its own
tests use `daimon.core.extend.conformance`. Import every name from this package; only the
package itself imports its inner modules.
"""

from daimon.core.extend.addons import (
    API_VERSION,
    CALL_SECONDS,
    GROUP,
    MAX_FETCHED_ITEMS,
    MAX_ITEMS,
    MAX_REF,
    MAX_RESULT_BYTES,
    MAX_TEXT,
    MAX_TITLE,
    Adapter,
    Binding,
    FamilyDecl,
    Item,
    Loaded,
    ReadCall,
    ReadTool,
    Refusal,
)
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
from daimon.core.extend.loader import installed, load
from daimon.core.ids import TenantId
from pydantic import BaseModel

__all__ = [
    "API_VERSION",
    "CALL_SECONDS",
    "GROUP",
    "MAX_FETCHED_ITEMS",
    "MAX_ITEMS",
    "MAX_REF",
    "MAX_RESULT_BYTES",
    "MAX_TEXT",
    "MAX_TITLE",
    "NOT_UNDOABLE",
    "Adapter",
    "BaseModel",
    "Binding",
    "DeclarationRefused",
    "FamilyDecl",
    "Item",
    "Loaded",
    "OpDecl",
    "OpDestination",
    "OpEffect",
    "ReadCall",
    "ReadTool",
    "Refusal",
    "TenantId",
    "ToolDecl",
    "UndoDecl",
    "UndoHow",
    "installed",
    "load",
]
