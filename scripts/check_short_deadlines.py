#!/usr/bin/env python3
"""Ratchet unscoped test patches that shorten production timing constants.

The baseline stores only (test, constant, site) keys, with site counting the
unscoped shortenings of that constant in one test. A missing baseline row is a
note; a new unscoped shortening is an error. Scoped and provably non-shortening
patches never need rows. Run with --write-baseline after reviewing new sites.

This static scan cannot follow dynamic imports, computed attribute names, module
aliases made by assignment, or dynamic patch factories. Unknown values count as
shortenings unless they restore the same constant saved in an enclosing function.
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
            self.bindings[module] = imports(tree, module, path.name == "__init__.py")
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


def is_timing(name: str, expression: ast.expr) -> bool:
    parts = name.upper().strip("_").split("_")
    if not TIMING_PARTS.intersection(parts) or parts[-1] not in TIMING_END:
        return False
    if isinstance(expression, ast.Call) and isinstance(expression.func, ast.Name):
        constructor = expression.func.id
        if constructor[:1].isupper() and constructor != "timedelta":
            return False  # A named budget object is not a duration.
    return True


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


type Saved = dict[str, list[tuple[int, str | None, float | None]]]


def known_before(saved: Saved, line: int) -> dict[str, float]:
    known: dict[str, float] = {}
    for name, entries in saved.items():
        earlier = [entry for entry in entries if entry[0] < line]
        if earlier:
            latest = max(earlier, key=lambda entry: entry[0])[2]
            if latest is not None:
                known[name] = latest
    return known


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


def inventory(root: Path) -> tuple[list[dict[str, Any]], Counter[str]]:
    files = python_files(root)
    sources = Sources(root, files)
    rows: list[dict[str, Any]] = []
    skipped: Counter[str] = Counter()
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
        bindings = imports(tree, "", False)
        counts: Counter[tuple[str, str]] = Counter()

        def walk(
            node: ast.AST,
            scope: str,
            blocks: tuple[Block, ...],
            steps: list[ast.Assert | ast.Await],
            saved: Saved,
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
                saved = {name: entries.copy() for name, entries in saved.items()}
                for name, expression, line in sorted(
                    assignments(node.body), key=lambda item: item[2]
                ):
                    target = sources.home(resolve(expression, bindings))  # noqa: B023
                    saved.setdefault(name, []).append(
                        (
                            line,
                            target if sources.expression(target) is not None else None,
                            number(expression, known_before(saved, line)),
                        )
                    )
                for decorator in node.decorator_list:
                    walk(decorator, scope, (), steps, saved, depth)
            if isinstance(node, (ast.With, ast.AsyncWith)):
                contexts: list[Block] = []
                for item in node.items:
                    contexts.append(Block(node, direct=item.context_expr))
                    walk(item.context_expr, scope, blocks + (contexts[-1],), steps, saved, depth)
                    if isinstance(item.context_expr, ast.Call) and isinstance(
                        item.optional_vars, ast.Name
                    ):
                        how = resolve(item.context_expr.func, bindings)  # noqa: B023
                        if how in {"monkeypatch.context", "pytest.MonkeyPatch.context"}:
                            contexts.append(Block(node, bound=item.optional_vars.id))
                for statement in node.body:
                    walk(statement, scope, blocks + tuple(contexts), steps, saved, depth)
                return
            sites: list[tuple[str, ast.expr, str, str]] = []
            if isinstance(node, ast.Call):
                sites = patch_targets(node, bindings)  # noqa: B023
            elif isinstance(node, (ast.Assign, ast.AnnAssign, ast.AugAssign)):
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                expression = (
                    ast.Name(id="<augmented>", ctx=ast.Load())
                    if isinstance(node, ast.AugAssign)
                    else node.value
                )
                if expression is not None:
                    sites = [
                        (resolve(target, bindings), expression, "assign", "")  # noqa: B023
                        for target in targets
                        if isinstance(target, ast.Attribute)
                    ]
            for target, replacement, kind, receiver in sites:
                name = sources.home(target)
                expression = sources.expression(name)
                if expression is None or not is_timing(name.rpartition(".")[2], expression):
                    continue
                if scoped(node, kind, receiver, blocks, steps):
                    skipped["scoped"] += 1
                    continue
                original = sources.numeric(name)
                node_line = cast(int, getattr(node, "lineno", 0))
                replacement_number = number(replacement, known_before(saved, node_line))
                if (
                    original is not None
                    and replacement_number is not None
                    and replacement_number >= original
                ):
                    skipped["non_shortening"] += 1
                    continue
                if isinstance(replacement, ast.Name):
                    earlier = [
                        (line, prior)
                        for line, prior, _ in saved.get(replacement.id, ())
                        if line < node_line
                    ]
                    if earlier and max(earlier, key=lambda item: item[0])[1] == name:
                        skipped["non_shortening"] += 1
                        continue
                test = f"{path.relative_to(root).as_posix()}::{scope}"  # noqa: B023
                key = (test, name)
                counts[key] += 1  # noqa: B023
                rows.append({"test": test, "constant": name, "site": counts[key]})  # noqa: B023
            for child in ast.iter_child_nodes(node):
                if (
                    not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                    or child not in node.decorator_list
                ):
                    walk(child, scope, blocks, steps, saved, depth)

        walk(tree, "<module>", (), [], {}, 0)
    return sorted(rows, key=lambda row: (row["test"], row["constant"], row["site"])), skipped


def key(row: dict[str, Any]) -> tuple[str, str, int]:
    return row["test"], row["constant"], row["site"]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--write-baseline", action="store_true")
    args = parser.parse_args()
    root = args.root.resolve()
    baseline = root / BASELINE
    try:
        old = (
            [json.loads(line) for line in baseline.read_text().splitlines() if line.strip()]
            if baseline.exists()
            else []
        )
        old_keys = [key(row) for row in old]
    except (ValueError, KeyError, TypeError) as error:
        print(f"invalid baseline: {error}")
        return 2
    if len(old_keys) != len(set(old_keys)):
        print("invalid baseline: duplicate keys")
        return 2
    rows, skipped = inventory(root)
    current = {key(row) for row in rows}
    stale = set(old_keys) - current
    new: set[tuple[str, str, int]] = current - set(old_keys)
    for item in sorted(stale):
        print(f"note: vanished baseline site: {item}")
    if args.write_baseline:
        baseline.parent.mkdir(parents=True, exist_ok=True)
        baseline.write_text("".join(json.dumps(row, sort_keys=True) + "\n" for row in rows))
        new = set()
    for item in sorted(new):
        print(f"new unscoped shortening: {item}")
    by_package = Counter(
        row["test"].split("/")[1] if row["test"].startswith(("packages/", "apps/")) else "root"
        for row in rows
    )
    package_summary = dict(sorted(by_package.items()))
    print(f"short deadlines: {len(rows)} unscoped shortened sites; packages: {package_summary}")
    print(f"timing scan: scoped {skipped['scoped']}; non-shortening {skipped['non_shortening']}")
    print(f"timing scan: vanished notes {len(stale)}")
    return int(bool(new))


if __name__ == "__main__":
    raise SystemExit(main())
