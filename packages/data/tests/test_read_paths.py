"""One rule, every path: each read of the store goes through one of its two read entries, found
from the product code itself. A read of copied Discord history opens only through `read_for`
(main's facts checked at open, at each statement and at release); a source that is not
Discord's has `open_generic`, which the database refuses for a Discord source. Both call the raw
open, `open_read`, which nothing else in the product calls. Only the store's read module writes
a read context.

The callers are found from today's code by name; a call through an alias, or a caller added
later, is not proved safe by this test.
"""

from __future__ import annotations

import ast
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
READ_MODULE = REPO / "packages/data/daimon/data/store/read.py"
#: Every product caller of each read entry, by file and function. `read_demo` is the read tool
#: (server history's read, search or not); `_shown` is a rename's and an undo's read, before
#: the change is locked, under the lock and after the write; `live_call` is an add-on's live
#: read, decided by the store's records and the whole person under the same read.
#: `open_generic` has no product caller: the generic sources' reads are the test world's.
CALLERS = {
    "read_for": {
        ("packages/data/daimon/data/read_tool.py", "read_demo"),
        ("packages/data/daimon/data/demo_edit.py", "_shown"),
        ("packages/data/daimon/data/live_read.py", "live_call"),
    },
    "open_generic": set[tuple[str, str]](),
    "open_read": {
        ("packages/data/daimon/data/store/read.py", "open_generic"),
        ("packages/data/daimon/data/store/read.py", "read_for"),
    },
}


def _product_files(naming: tuple[str, ...]) -> list[Path]:
    """Every module that ships (the packages and apps, without tests, migrations or the test
    world) whose text names one of ``naming``: only those are parsed."""
    roots = [*REPO.glob("packages/*/daimon"), *REPO.glob("packages/adapters/*/daimon"),
             *REPO.glob("apps/*")]  # fmt: skip
    return [
        path
        for root in roots
        for path in root.rglob("*.py")
        if "tests" not in path.parts
        and "testing" not in path.parts
        and ".venv" not in path.parts
        and any(name in path.read_text() for name in naming)
    ]


def _calls(path: Path) -> set[tuple[str, str]]:
    """Each (function called by name, function it is called in) of the module."""
    found: set[tuple[str, str]] = set()

    def visit(node: ast.AST, inside: str) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef):
                visit(child, child.name)
                continue
            if isinstance(child, ast.Call):
                func = child.func
                name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)
                if name in CALLERS:
                    found.add((name, inside))
            visit(child, inside)

    visit(ast.parse(path.read_text()), "<module>")
    return found


def test_every_read_of_the_store_goes_through_its_entries() -> None:
    files = _product_files(tuple(CALLERS))
    assert READ_MODULE in files
    got: dict[str, set[tuple[str, str]]] = {name: set() for name in CALLERS}
    for path in files:
        for name, inside in _calls(path):
            got[name].add((str(path.relative_to(REPO)), inside))
    assert got == CALLERS


def test_only_the_read_module_writes_a_read_context() -> None:
    writers = {
        str(path.relative_to(REPO))
        for path in _product_files(("read_contexts",))
        for node in ast.walk(ast.parse(path.read_text()))
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and "read_contexts" in node.value
        and any(verb in node.value.upper() for verb in ("INSERT", "UPDATE", "DELETE"))
    }
    assert writers == {str(READ_MODULE.relative_to(REPO))}
