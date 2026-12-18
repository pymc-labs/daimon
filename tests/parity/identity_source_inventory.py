"""Count reviewed identity spellings in production Python syntax."""

from __future__ import annotations

import ast
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
READ_SPELLINGS = frozenset({"servers"})
SIGNING_SPELLINGS = frozenset(
    {
        "signing_key",
        "_key",
        "_encode",
        "subject_token",
        "load_signing_key",
        "IdentitySigner",
        "identity_signer",
        "token",
        "encode",
    }
)
ATTRIBUTE_OR_STRING = READ_SPELLINGS | (SIGNING_SPELLINGS - {"token", "encode"})
NAME_OR_IMPORT = frozenset({"load_signing_key", "IdentitySigner", "identity_signer"})
Inventory = Counter[tuple[str, str, str]]


def occurrences(source: str, path: str) -> Inventory:
    found: Inventory = Counter()

    def visit(node: ast.AST, scope: tuple[str, ...]) -> None:
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            scope = (*scope, node.name)
        spelling: str | None = None
        if isinstance(node, ast.Attribute) and node.attr in ATTRIBUTE_OR_STRING:
            spelling = node.attr
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            if node.value in ATTRIBUTE_OR_STRING:
                spelling = node.value
        elif isinstance(node, ast.Name) and node.id in NAME_OR_IMPORT:
            spelling = node.id
        elif isinstance(node, ast.alias) and node.name in NAME_OR_IMPORT:
            spelling = node.name
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if node.func.attr == "token":
                spelling = "token"
            elif node.func.attr == "encode" and (
                len(node.args) >= 2 or any(keyword.arg == "key" for keyword in node.keywords)
            ):
                spelling = "encode"
        if spelling is not None:
            found[path, ".".join(scope), spelling] += 1
        for child in ast.iter_child_nodes(node):
            visit(child, scope)

    visit(ast.parse(source, feature_version=(3, 12)), ())
    return found


def production_inventory() -> tuple[int, Inventory]:
    found: Inventory = Counter()
    files = 0
    for path in ROOT.glob("packages/**/*.py"):
        if "tests" in path.parts:
            continue
        files += 1
        source = path.read_text()
        if any(
            spelling in source
            for spelling in ATTRIBUTE_OR_STRING | NAME_OR_IMPORT | {"token", "encode"}
        ):
            found.update(occurrences(source, path.relative_to(ROOT).as_posix()))
    return files, found
