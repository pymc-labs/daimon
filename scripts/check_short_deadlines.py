#!/usr/bin/env python3
"""Ratchet every unscoped test patch of a classified timing constant.

The baseline stores (test, constant, site) keys. A new unscoped timing patch
or a patched numeric constant missing from classification fails. Scoped patches
and vanished baseline rows do not. Use --write-classification to propose entries
for review, then --write-baseline after reviewing new sites.

This static scan does not follow dynamic imports, computed attribute names,
module aliases made by assignment, or dynamic patch factories.
"""

from __future__ import annotations

import argparse
import ast
import json
import os
import subprocess
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from check_test_patches import dotted, imports

BASELINE = "scripts/short_deadlines.jsonl"
CLASSIFICATION = "scripts/timing_constants.json"
TIMING_PARTS = frozenset(
    {
        "TIMEOUT",
        "DEADLINE",
        "INTERVAL",
        "INTERVALS",
        "DELAY",
        "DELAYS",
        "PAUSE",
        "WAIT",
        "WAITS",
        "BUDGET",
        "RETRY",
        "ATTEMPT",
        "ATTEMPTS",
        "POLL",
        "WINDOW",
        "COOLDOWN",
        "TTL",
        "BACKOFF",
        "DEBOUNCE",
        "LEASE",
        "DRAIN",
        "GRACE",
        "SETTLE",
        "CHECK",
        "RECHECK",
        "SECONDS",
        "TRIES",
        "RETRIES",
    }
)
TIMING_END = TIMING_PARTS | {"S", "MS", "SECONDS", "MINUTES", "HOURS", "CAP", "FOR"}


def python_files(root: Path) -> list[Path]:
    if (root / ".git").exists():
        result = subprocess.run(
            ["git", "-C", str(root), "ls-files", "-co", "--exclude-standard", "--", "*.py"],
            capture_output=True,
            text=True,
            check=True,
        )
        return sorted(
            root / name for name in set(result.stdout.splitlines()) if (root / name).is_file()
        )
    found: list[Path] = []
    for directory, names, files in os.walk(root):
        names[:] = [name for name in names if name not in {".git", ".venv", "node_modules"}]
        found.extend(Path(directory) / name for name in files if name.endswith(".py"))
    return sorted(found)


def module_name(path: Path, root: Path) -> str | None:
    parts = path.relative_to(root).parts
    if len(parts) >= 4 and parts[:2] == ("packages", "adapters"):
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


def number(node: ast.AST, known: dict[str, float]) -> float | None:
    if (
        isinstance(node, ast.Constant)
        and isinstance(node.value, (int, float))
        and not isinstance(node.value, bool)
    ):
        return float(node.value)
    if isinstance(node, ast.Name):
        return known.get(node.id)
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.UAdd, ast.USub)):
        inner = number(node.operand, known)
        return (-inner if isinstance(node.op, ast.USub) else inner) if inner is not None else None
    if isinstance(node, ast.BinOp) and isinstance(node.op, (ast.Add, ast.Sub, ast.Mult, ast.Div)):
        left, right = number(node.left, known), number(node.right, known)
        if left is not None and right is not None:
            try:
                if isinstance(node.op, ast.Add):
                    return left + right
                if isinstance(node.op, ast.Sub):
                    return left - right
                if isinstance(node.op, ast.Mult):
                    return left * right
                return left / right
            except ZeroDivisionError:
                return None
    return None


def assignments(body: list[ast.stmt]) -> list[tuple[str, ast.expr, int]]:
    found: list[tuple[str, ast.expr, int]] = []

    def visit(node: ast.AST) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            return
        if isinstance(node, ast.Assign):
            found.extend(
                (target.id, node.value, node.lineno)
                for target in node.targets
                if isinstance(target, ast.Name)
            )
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value:
            found.append((node.target.id, node.value, node.lineno))
        for child in ast.iter_child_nodes(node):
            visit(child)

    for statement in body:
        visit(statement)
    return found


class Sources:
    def __init__(self, root: Path, files: list[Path]) -> None:
        self.bindings: dict[str, dict[str, str]] = {}
        self.expressions: dict[str, dict[str, ast.expr]] = {}
        self.values: dict[str, dict[str, float]] = {}
        for path in files:
            if (module := module_name(path, root)) is None:
                continue
            try:
                tree = ast.parse(path.read_text())
            except (SyntaxError, UnicodeError):
                continue
            self.bindings[module] = direct_imports(tree.body, module, path.name == "__init__.py")
            expressions: dict[str, ast.expr] = {}
            known: dict[str, float] = {}

            def add(name: str, expression: ast.expr, values: dict[str, float]) -> None:
                expressions[name] = expression  # noqa: B023  # Called before the file loop advances.
                if (result := number(expression, values)) is not None:
                    known[name] = result  # noqa: B023

            for statement in tree.body:
                if isinstance(statement, ast.Assign):
                    for target in statement.targets:
                        if isinstance(target, ast.Name):
                            add(target.id, statement.value, known)
                elif (
                    isinstance(statement, ast.AnnAssign)
                    and isinstance(statement.target, ast.Name)
                    and statement.value
                ):
                    add(statement.target.id, statement.value, known)
                elif isinstance(statement, ast.ClassDef):
                    class_values = known.copy()
                    for name, expression, _ in assignments(statement.body):
                        add(f"{statement.name}.{name}", expression, class_values)
                        if (result := number(expression, class_values)) is not None:
                            class_values[name] = result
            self.expressions[module] = expressions
            self.values[module] = known

    def split(self, name: str) -> tuple[str, str]:
        parts = name.split(".")
        for cut in range(len(parts) - 1, 0, -1):
            module = ".".join(parts[:cut])
            if module in self.expressions:
                return module, ".".join(parts[cut:])
        return "", ""

    def home(self, name: str) -> str:
        for _ in range(12):
            module, member = self.split(name)
            if not module or member in self.expressions[module]:
                return name
            first, _, tail = member.partition(".")
            imported = self.bindings[module].get(first)
            if not imported:
                return name
            name = imported + (f".{tail}" if tail else "")
        return name

    def expression(self, name: str) -> ast.expr | None:
        module, member = self.split(name)
        return self.expressions.get(module, {}).get(member)

    def numeric(self, name: str) -> float | None:
        module, member = self.split(name)
        return self.values.get(module, {}).get(member)


def resolve(node: ast.AST, bindings: dict[str, str]) -> str:
    raw = dotted(node)
    head, _, tail = raw.partition(".")
    base = bindings.get(head, head)
    return base + (f".{tail}" if tail else "")


def argument(call: ast.Call, index: int, *names: str) -> ast.expr | None:
    if len(call.args) > index:
        return call.args[index]
    return next((word.value for word in call.keywords if word.arg in names), None)


def literal(node: ast.AST | None) -> str | None:
    return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else None


def patch_targets(call: ast.Call, bindings: dict[str, str]) -> list[tuple[str, ast.expr, str, str]]:
    how = resolve(call.func, bindings)
    mock = ast.Name(id="<mock>", ctx=ast.Load())
    target = argument(call, 0, "target")
    if how in {"unittest.mock.patch", "mock.patch", "patch", "mocker.patch"}:
        name = literal(target)
        replacement = argument(call, 1, "new") or mock
        return [(name, replacement, "patch", "")] if name else []
    if how.endswith("patch.multiple"):
        owner = literal(target) or (resolve(target, bindings) if target else "")
        return [
            (f"{owner}.{word.arg}", word.value, "patch", "")
            for word in call.keywords
            if owner and word.arg and word.arg != "target"
        ]
    if how.endswith("patch.object") or how.endswith(".setattr") or how == "setattr":
        receiver = dotted(call.func.value) if isinstance(call.func, ast.Attribute) else ""
        attr = argument(call, 1, "name", "attribute")
        replacement = argument(call, 2, "new", "value")
        if how.endswith("patch.object") and replacement is None:
            replacement = mock
        if literal(target) and replacement is None:
            replacement = argument(call, 1, "new", "value")
        if literal(target) and attr is not None and literal(attr) is None:
            # Two-argument dotted-string setattr; the second argument is the value.
            replacement = attr
            attr = None
        if literal(target) and attr is None:
            return (
                [(literal(target) or "", replacement, "setattr", receiver)] if replacement else []
            )
        name = literal(attr)
        owner = resolve(target, bindings) if target else ""
        if name and owner and replacement:
            return [
                (
                    f"{owner}.{name}",
                    replacement,
                    "patch" if how.endswith("patch.object") else "setattr",
                    receiver,
                )
            ]
    return []


def suggests_timing(name: str) -> bool:
    parts = name.upper().strip("_").split("_")
    return bool(TIMING_PARTS.intersection(parts) or (len(parts) > 1 and parts[-1] in TIMING_END))


def own_steps(node: ast.FunctionDef | ast.AsyncFunctionDef) -> list[ast.Assert | ast.Await]:
    found: list[ast.Assert | ast.Await] = []

    def visit(child: ast.AST) -> None:
        if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            return
        if isinstance(child, (ast.Assert, ast.Await)):
            found.append(child)
        for member in ast.iter_child_nodes(child):
            visit(member)

    for statement in node.body:
        visit(statement)
    return found


@dataclass(frozen=True)
class Block:
    node: ast.With | ast.AsyncWith
    direct: ast.expr | None = None
    bound: str = ""


def block_yields(block: ast.With | ast.AsyncWith) -> bool:
    return any(isinstance(item, (ast.Yield, ast.YieldFrom)) for item in ast.walk(block))


def scoped(
    call: ast.AST,
    kind: str,
    receiver: str,
    blocks: tuple[Block, ...],
    steps: list[ast.Assert | ast.Await],
) -> bool:
    for block in blocks:
        end = block.node.end_lineno or block.node.lineno
        if block_yields(block.node) or not any(step.lineno > end for step in steps):
            continue
        if kind == "patch" and block.direct is call:
            return True
        if kind == "setattr" and block.bound and receiver == block.bound:
            return True
    return False


def direct_imports(body: list[ast.stmt], module: str = "", package: bool = False) -> dict[str, str]:
    """Collect imports in one lexical scope, without leaking later functions' aliases."""
    return imports(
        ast.Module(
            body=[node for node in body if isinstance(node, (ast.Import, ast.ImportFrom))],
            type_ignores=[],
        ),
        module,
        package,
    )


def own_imports(body: list[ast.stmt]) -> dict[str, str]:
    found: list[ast.stmt] = []

    def visit(node: ast.AST) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            return
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            found.append(node)
        for child in ast.iter_child_nodes(node):
            visit(child)

    for statement in body:
        visit(statement)
    return direct_imports(found)


def inventory(
    root: Path, classification: dict[str, set[str]]
) -> tuple[list[dict[str, Any]], Counter[str], set[str]]:
    files = python_files(root)
    sources = Sources(root, files)
    rows: list[dict[str, Any]] = []
    skipped: Counter[str] = Counter()
    unclassified: set[str] = set()
    for path in files:
        if (
            "tests" not in path.relative_to(root).parts
            and "testing" not in path.relative_to(root).parts
        ):
            continue
        try:
            tree = ast.parse(path.read_text())
        except (SyntaxError, UnicodeError):
            continue
        module_bindings = direct_imports(tree.body)
        counts: Counter[tuple[str, str]] = Counter()

        def walk(
            node: ast.AST,
            scope: str,
            blocks: tuple[Block, ...],
            steps: list[ast.Assert | ast.Await],
            bindings: dict[str, str],
            depth: int,
        ) -> None:
            if isinstance(node, ast.ClassDef) and depth == 0:
                scope = node.name if scope == "<module>" else f"{scope}::{node.name}"
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if depth == 0:
                    scope = node.name if scope == "<module>" else f"{scope}::{node.name}"
                depth += 1
                steps = own_steps(node)
                blocks = ()  # A nested helper is not executed when its enclosing with runs.
                bindings = bindings | own_imports(node.body)
                for decorator in node.decorator_list:
                    walk(decorator, scope, (), steps, bindings, depth)
            if isinstance(node, (ast.With, ast.AsyncWith)):
                contexts: list[Block] = []
                for item in node.items:
                    contexts.append(Block(node, direct=item.context_expr))
                    walk(item.context_expr, scope, blocks + (contexts[-1],), steps, bindings, depth)
                    if isinstance(item.context_expr, ast.Call) and isinstance(
                        item.optional_vars, ast.Name
                    ):
                        how = resolve(item.context_expr.func, bindings)
                        if how in {"monkeypatch.context", "pytest.MonkeyPatch.context"}:
                            contexts.append(Block(node, bound=item.optional_vars.id))
                for statement in node.body:
                    walk(statement, scope, blocks + tuple(contexts), steps, bindings, depth)
                return
            sites: list[tuple[str, ast.expr, str, str]] = []
            if isinstance(node, ast.Call):
                sites = patch_targets(node, bindings)
            elif isinstance(node, (ast.Assign, ast.AnnAssign, ast.AugAssign)):
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                expression = (
                    ast.Name(id="<augmented>", ctx=ast.Load())
                    if isinstance(node, ast.AugAssign)
                    else node.value
                )
                if expression is not None:
                    sites = [
                        (resolve(target, bindings), expression, "assign", "")
                        for target in targets
                        if isinstance(target, ast.Attribute)
                    ]
            for target, _replacement, kind, receiver in sites:
                name = sources.home(target)
                category = next(
                    (
                        label
                        for label in ("timing", "not_timing")
                        if target in classification[label]
                    ),
                    None,
                )
                if category is None:
                    category = next(
                        (
                            label
                            for label in ("timing", "not_timing")
                            if name in classification[label]
                        ),
                        None,
                    )
                if category is None and sources.numeric(name) is not None:
                    unclassified.add(name)
                    continue
                if category is None or category == "not_timing":
                    continue
                if scoped(node, kind, receiver, blocks, steps):
                    skipped["scoped"] += 1
                    continue
                test = f"{path.relative_to(root).as_posix()}::{scope}"  # noqa: B023
                key = (test, target)
                counts[key] += 1  # noqa: B023
                rows.append({"test": test, "constant": target, "site": counts[key], "home": name})  # noqa: B023
            for child in ast.iter_child_nodes(node):
                if (
                    not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                    or child not in node.decorator_list
                ):
                    walk(child, scope, blocks, steps, bindings, depth)

        walk(tree, "<module>", (), [], module_bindings, 0)
    return (
        sorted(rows, key=lambda row: (row["test"], row["constant"], row["site"])),
        skipped,
        unclassified,
    )


def key(row: dict[str, Any]) -> tuple[str, str, int]:
    return row["test"], row["constant"], row["site"]


def matches(row: dict[str, Any], old: dict[str, Any]) -> bool:
    return (
        row["test"] == old["test"]
        and row["site"] == old["site"]
        and old["constant"] in {row["constant"], row["home"]}
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--write-baseline", action="store_true")
    parser.add_argument("--write-classification", action="store_true")
    args = parser.parse_args()
    root = args.root.resolve()
    baseline = root / BASELINE
    classification_path = root / CLASSIFICATION
    try:
        old = (
            [json.loads(line) for line in baseline.read_text().splitlines() if line.strip()]
            if baseline.exists()
            else []
        )
        old_keys = [key(row) for row in old]
        classified = (
            cast(dict[str, list[str]], json.loads(classification_path.read_text()))
            if classification_path.exists()
            else {}
        )
        classification: dict[str, set[str]] = {
            "timing": set(classified.get("timing", [])),
            "not_timing": set(classified.get("not_timing", [])),
        }
    except (ValueError, KeyError, TypeError) as error:
        print(f"invalid baseline: {error}")
        return 2
    if len(old_keys) != len(set(old_keys)):
        print("invalid baseline: duplicate keys")
        return 2
    if classification["timing"] & classification["not_timing"] or any(
        len(classified.get(label, [])) != len(classification[label])
        for label in ("timing", "not_timing")
    ):
        print("invalid classification: duplicate constants")
        return 2
    rows, skipped, unclassified = inventory(root, classification)
    if args.write_classification:
        for name in unclassified:
            expression_name = name.rpartition(".")[2]
            # The name rule proposes the initial list; the committed lists decide.
            bucket = "timing" if suggests_timing(expression_name) else "not_timing"
            classification[bucket].add(name)
        classification_path.parent.mkdir(parents=True, exist_ok=True)
        classification_path.write_text(
            json.dumps({name: sorted(values) for name, values in classification.items()}, indent=2)
            + "\n"
        )
        rows, skipped, unclassified = inventory(root, classification)
    remaining = old.copy()
    new_rows: list[dict[str, Any]] = []
    for row in rows:
        match = next((item for item in remaining if matches(row, item)), None)
        if match is None:
            new_rows.append(row)
        else:
            remaining.remove(match)
    stale = {key(row) for row in remaining}
    for item in sorted(stale):
        print(f"note: vanished baseline site: {item}")
    if args.write_baseline and not unclassified:
        baseline.parent.mkdir(parents=True, exist_ok=True)
        baseline.write_text(
            "".join(
                json.dumps(
                    {field: row[field] for field in ("test", "constant", "site")}, sort_keys=True
                )
                + "\n"
                for row in rows
            )
        )
        new_rows = []
    for row in new_rows:
        print(f"new unscoped timing patch: {key(row)}")
    for name in sorted(unclassified):
        print(f"unclassified patched numeric constant: {name}; classify it in {CLASSIFICATION}")
    by_package = Counter(
        row["test"].split("/")[1] if row["test"].startswith(("packages/", "apps/")) else "root"
        for row in rows
    )
    package_summary = dict(sorted(by_package.items()))
    print(f"short deadlines: {len(rows)} unscoped timing patches; packages: {package_summary}")
    print(
        f"timing classification: timing {len(classification['timing'])}; "
        f"not timing {len(classification['not_timing'])}; scoped {skipped['scoped']}"
    )
    print(f"timing scan: vanished notes {len(stale)}")
    return int(bool(new_rows or unclassified))


if __name__ == "__main__":
    raise SystemExit(main())
