#!/usr/bin/env python3
"""Inventory patches of production timing constants and ratchet new sites.

Static analysis cannot follow dynamic imports, computed attribute names, aliases made
by assignment, or production values built from calls and runtime configuration.
Those sites need direct review; this check does not claim that a scoped patch is safe.
"""

from __future__ import annotations

import argparse
import ast
import json
import operator
import os
import re
from collections import Counter
from pathlib import Path
from typing import Any

from check_test_patches import dotted, imports

BASELINE = "scripts/short_deadlines.jsonl"
TIMING = re.compile(
    r"(?:^|_)(?:TIMEOUT|DEADLINE|INTERVAL|DELAY|PAUSE|WAIT|BUDGET|RETRY|ATTEMPTS?|POLL|WINDOW|COOLDOWN|TTL|SECONDS)(?:_|$)"
    r"|(?:^|_)(?:DRAIN|GRACE|SETTLE|CHECK|RECHECK)(?:_[A-Z]+)*_(?:S|SECONDS)$",
    re.I,
)
TIMING_END = re.compile(
    r"(?:^|_)(?:TIMEOUT|DEADLINE|WAIT|BUDGET|WINDOW|ATTEMPTS|INTERVAL|DELAY|PAUSE|TTL|COOLDOWN)$|(?:_S|_MS|_SECONDS)$",
    re.I,
)
OPERATORS = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
}


def python_files(root: Path) -> list[Path]:
    found: list[Path] = []
    for directory, names, files in os.walk(root):
        names[:] = [
            name
            for name in names
            if name not in {".git", ".venv", "node_modules", ".mypy_cache", ".pytest_cache"}
        ]
        found.extend(Path(directory) / name for name in files if name.endswith(".py"))
    return sorted(found)


def module_name(path: Path, root: Path) -> str | None:
    parts = path.relative_to(root).parts
    if len(parts) >= 4 and parts[0] == "packages" and parts[1] == "adapters":
        rest = parts[3:]
    elif len(parts) >= 3 and parts[0] == "packages":
        rest = parts[2:]
    elif len(parts) >= 4 and parts[0] == "apps" and parts[2] == "src":
        rest = parts[3:]
    else:
        return None
    if not rest or "tests" in rest or "testing" in rest:
        return None
    return ".".join((*rest[:-1], path.stem)).removesuffix(".__init__")


def value(node: ast.AST, known: dict[str, float]) -> float | None:
    if isinstance(node, ast.Constant) and type(node.value) in (int, float):
        return float(node.value)
    if isinstance(node, ast.Name):
        return known.get(node.id)
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.UAdd, ast.USub)):
        inner = value(node.operand, known)
        return (-inner if isinstance(node.op, ast.USub) else inner) if inner is not None else None
    if isinstance(node, ast.BinOp) and type(node.op) in OPERATORS:
        left, right = value(node.left, known), value(node.right, known)
        if left is not None and right is not None:
            try:
                return float(OPERATORS[type(node.op)](left, right))
            except ZeroDivisionError:
                return None
    return None


class Sources:
    def __init__(self, root: Path) -> None:
        self.bindings: dict[str, dict[str, str]] = {}
        self.values: dict[str, dict[str, float]] = {}
        self.definitions: dict[str, dict[str, str]] = {}
        for path in python_files(root):
            if (module := module_name(path, root)) is None:
                continue
            try:
                tree = ast.parse(path.read_text())
            except (SyntaxError, UnicodeError):
                continue
            self.bindings[module] = imports(tree, module, path.name == "__init__.py")
            known: dict[str, float] = {}
            defined: dict[str, str] = {}
            for statement in tree.body:
                if isinstance(statement, ast.Assign):
                    targets = statement.targets
                    expression = statement.value
                elif isinstance(statement, ast.AnnAssign):
                    targets = [statement.target]
                    expression = statement.value
                else:
                    continue
                if expression is None:
                    continue
                result = value(expression, known)
                for target in targets:
                    if isinstance(target, ast.Name):
                        defined[target.id] = ast.unparse(expression)
                        if result is not None:
                            known[target.id] = result
            self.values[module] = known
            self.definitions[module] = defined

    def home(self, name: str) -> str:
        for _ in range(12):
            module, _, attr = name.rpartition(".")
            if module in self.definitions and attr in self.definitions[module]:
                return name
            if module not in self.bindings or attr not in self.bindings[module]:
                return name
            next_name = self.bindings[module][attr]
            if next_name == name:
                return name
            name = next_name
        return name

    def production_value(self, name: str) -> float | str | None:
        module, _, attr = name.rpartition(".")
        return self.values.get(module, {}).get(attr, self.definitions.get(module, {}).get(attr))


def resolve(node: ast.AST, bindings: dict[str, str]) -> str:
    raw = dotted(node)
    head, _, tail = raw.partition(".")
    base = bindings.get(head, head)
    return base + (f".{tail}" if tail else "")


def patch_target(call: ast.Call, bindings: dict[str, str]) -> tuple[str, ast.AST] | None:
    how = resolve(call.func, bindings)
    args = call.args
    given = {word.arg: word.value for word in call.keywords}
    if (
        how in {"unittest.mock.patch", "mock.patch", "patch", "mocker.patch"}
        and args
        and isinstance(args[0], ast.Constant)
        and isinstance(args[0].value, str)
    ):
        replacement = args[1] if len(args) > 1 else given.get("new")
        return args[0].value, replacement or ast.Name(id="<mock>", ctx=ast.Load())
    if how.endswith((".setattr", "patch.object")) or how == "setattr":
        if args and isinstance(args[0], ast.Constant) and isinstance(args[0].value, str):
            replacement = args[1] if len(args) > 1 else given.get("value")
            if replacement is not None:
                return args[0].value, replacement
        if len(args) >= 2 and isinstance(args[1], ast.Constant) and isinstance(args[1].value, str):
            replacement = args[2] if len(args) > 2 else given.get("value", given.get("new"))
            if replacement is None and how.endswith("patch.object"):
                replacement = ast.Name(id="<mock>", ctx=ast.Load())
            if replacement is not None:
                return resolve(args[0], bindings) + "." + args[1].value, replacement
    return None


def test_files(root: Path) -> list[Path]:
    return [
        path
        for path in python_files(root)
        if ("tests" in path.relative_to(root).parts or "testing" in path.relative_to(root).parts)
    ]


def inventory(root: Path) -> list[dict[str, Any]]:
    sources = Sources(root)
    rows: list[dict[str, Any]] = []
    for path in test_files(root):
        try:
            tree = ast.parse(path.read_text())
        except (SyntaxError, UnicodeError):
            continue
        bindings = imports(tree, "", False)
        local: dict[str, float] = {}
        for statement in tree.body:
            if isinstance(statement, ast.Assign) and isinstance(statement.value, ast.Constant):
                for target in statement.targets:
                    if isinstance(target, ast.Name) and type(statement.value.value) in (int, float):
                        local[target.id] = float(statement.value.value)
        counts: Counter[tuple[str, str, float | str]] = Counter()

        # Called before the loop advances; these per-file bindings cannot change mid-walk.
        def walk(
            node: ast.AST,
            scope: str,
            with_blocks: tuple[ast.With | ast.AsyncWith, ...],
            steps: list[ast.AST],
        ) -> None:
            if isinstance(node, ast.ClassDef):
                scope = node.name if scope == "<module>" else f"{scope}::{node.name}"
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                scope = node.name if scope == "<module>" else f"{scope}::{node.name}"
                steps = [
                    item for item in ast.walk(node) if isinstance(item, (ast.Assert, ast.Await))
                ]
                for decorator in node.decorator_list:
                    walk(decorator, scope, (), steps)
            if isinstance(node, ast.With | ast.AsyncWith):
                for item in node.items:
                    walk(item.context_expr, scope, with_blocks + (node,), steps)
                for item in node.body:
                    walk(item, scope, with_blocks + (node,), steps)
                return
            if isinstance(node, ast.Call) and (patch := patch_target(node, bindings)):  # noqa: B023
                target, replacement = patch
                name = sources.home(target)
                constant = name.rpartition(".")[2]
                test_value = value(replacement, local)  # noqa: B023
                if test_value is None:
                    test_value = ast.unparse(replacement)
                production = sources.production_value(name)
                if (
                    TIMING.search(constant)
                    and TIMING_END.search(constant)
                    and production is not None
                ):
                    # A patch is scoped only if its with block closes before a later step.
                    scoped = any(
                        any(step.lineno > block.end_lineno for step in steps)
                        for block in with_blocks
                        if any(
                            item.context_expr is node
                            or (
                                isinstance(item.context_expr, ast.Call)
                                and resolve(item.context_expr.func, bindings).endswith(".context")  # noqa: B023
                            )
                            for item in block.items
                        )
                    )
                    key = (scope, name, test_value)
                    counts[key] += 1  # noqa: B023
                    rows.append(
                        {
                            "test": f"{path.relative_to(root).as_posix()}::{scope}",  # noqa: B023
                            "constant": name,
                            "test_value": test_value,
                            "production_value": production,
                            "scoped": scoped,
                            "site": counts[key],  # noqa: B023
                        }
                    )
            for child in ast.iter_child_nodes(node):
                if (
                    not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
                    or child not in node.decorator_list
                ):
                    walk(child, scope, with_blocks, steps)

        walk(tree, "<module>", (), [])
    return sorted(rows, key=lambda row: (row["test"], row["constant"], row["site"]))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--write-baseline", action="store_true")
    args = parser.parse_args()
    root = args.root.resolve()
    baseline = root / BASELINE
    rows = inventory(root)
    old = (
        [json.loads(line) for line in baseline.read_text().splitlines()]
        if baseline.exists()
        else []
    )

    def key(row: dict[str, Any]) -> tuple[str, str, float | str, int]:
        return row["test"], row["constant"], row["test_value"], row["site"]

    if args.write_baseline:
        reasons = {key(row): row["reason"] for row in old if row.get("reason")}
        for row in rows:
            if reason := reasons.get(key(row)):
                row["reason"] = reason
        baseline.parent.mkdir(parents=True, exist_ok=True)
        baseline.write_text("".join(json.dumps(row, sort_keys=True) + "\n" for row in rows))
        old = rows

    before = {key(row): row for row in old}
    current = {key(row): row for row in rows}
    stale = before.keys() - current.keys()
    changed = {
        item
        for item in before.keys() & current.keys()
        if {k: v for k, v in before[item].items() if k != "reason"}
        != {k: v for k, v in current[item].items() if k != "reason"}
    }
    new = [row for item, row in current.items() if item not in before and not row["scoped"]]
    for item in sorted(stale):
        print(f"stale baseline: {item}")
    for item in sorted(changed):
        print(f"outdated baseline: {item}")
    for row in new:
        print(f"new unscoped timing patch: {row['test']} {row['constant']}")
    by_package = Counter(
        row["test"].split("/")[1] if row["test"].startswith(("packages/", "apps/")) else "root"
        for row in rows
    )
    reasoned = sum(bool(row.get("reason")) for row in old)
    package_summary = dict(sorted(by_package.items()))
    print(f"short deadlines: {len(rows)} sites; packages: {package_summary}; reasoned: {reasoned}")
    return int(bool(stale or changed or new))


if __name__ == "__main__":
    raise SystemExit(main())
