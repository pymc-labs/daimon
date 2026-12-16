"""Helpers for source scans: tests that read product files to hold a rule behaviour cannot show.

A scan names the rule and the file it found, never the function around a finding, and
carries one small test on sample source (`sample_findings`) so a scan broken into finding
nothing cannot pass on the real tree.
"""

from __future__ import annotations

import ast
import textwrap
from collections.abc import Callable, Collection, Iterable
from pathlib import Path
from typing import Final

#: The checkout this package is installed from (the workspace installs it editable).
REPO_ROOT: Final = Path(__file__).resolve().parents[4]


def docstring_ids(tree: ast.AST) -> set[int]:
    """The `id()` of every module, class and function docstring constant under `tree`."""
    ids: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef):
            first = node.body[0] if node.body else None
            if (
                isinstance(first, ast.Expr)
                and isinstance(first.value, ast.Constant)
                and isinstance(first.value.value, str)
            ):
                ids.add(id(first.value))
    return ids


def _is_value(node: ast.AST) -> bool:
    return isinstance(node, ast.Attribute) and node.attr == "value"


def _names_on(node: ast.AST) -> bool:
    """Whether `node` is "on", or a tuple, list or set that holds it."""
    if isinstance(node, ast.Tuple | ast.List | ast.Set):
        return any(_names_on(element) for element in node.elts)
    return isinstance(node, ast.Constant) and node.value == "on"


def is_value_on_test(node: ast.AST) -> bool:
    """Whether `node` is `<x>.value == "on"` (either way round), the one reading of a switch
    that opens only at On."""
    if not isinstance(node, ast.Compare) or [type(op) for op in node.ops] != [ast.Eq]:
        return False
    left, right = node.left, node.comparators[0]
    return (_is_value(left) and _names_on(right) and isinstance(right, ast.Constant)) or (
        _is_value(right) and _names_on(left) and isinstance(left, ast.Constant)
    )


def on_reads(node: ast.AST, keys: Collection[str]) -> list[ast.Attribute]:
    """Each read under `node` of a switch's `.on`, which is true for Report only as well as
    On: a loaded `.on` property, or an `.on(key)` call for one of `keys`. Setting `.on`, an
    object's own `self.on`, and `.on(...)` for another key are not reads of a switch."""
    calls = {id(n.func): n for n in ast.walk(node) if isinstance(n, ast.Call)}
    found: list[ast.Attribute] = []
    for child in ast.walk(node):
        if not isinstance(child, ast.Attribute) or child.attr != "on":
            continue
        if not isinstance(child.ctx, ast.Load):
            continue
        if isinstance(child.value, ast.Name) and child.value.id in ("self", "cls"):
            continue
        call = calls.get(id(child))
        if call is not None and not any(
            isinstance(arg, ast.Constant) and arg.value in keys for arg in call.args
        ):
            continue
        found.append(child)
    return found


def loose_value_tests(node: ast.AST) -> list[ast.Compare]:
    """Each comparison under `node` of a `.value` with "on" (alone or in a tuple, list or
    set) other than `<x>.value == "on"`, which may open below On. Other comparisons with
    "on" (a mode already read) are not a switch's."""
    found: list[ast.Compare] = []
    for child in ast.walk(node):
        if not isinstance(child, ast.Compare) or is_value_on_test(child):
            continue
        sides = (child.left, *child.comparators)
        if any(_names_on(side) for side in sides) and any(_is_value(side) for side in sides):
            found.append(child)
    return found


def sample_findings[Finding](
    scan: Callable[[ast.Module], Iterable[Finding]], source: str
) -> list[Finding]:
    """What `scan` finds in `source`, sample code a test writes as an indented block."""
    return list(scan(ast.parse(textwrap.dedent(source))))
