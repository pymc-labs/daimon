"""Advise on new real sleeps and short wait limits in test code. Stdlib only.

Compare resolved calls in changed test files at two commits. Match a wait by its
resolved name and delay or limit; changes to other arguments keep the old wait.
A call may move or be rewrapped without becoming new. On a push, omit --base to skip this advice.
Pass --blocking when the rule is ready to fail pull requests.
"""

from __future__ import annotations

import argparse
import ast
import os
import re
import subprocess
import sys
from collections import Counter
from dataclasses import dataclass, replace
from pathlib import Path
from typing import cast

from check_test_patches import dotted, imports

_OK = re.compile(r"#\s*sleep-ok:\s*\S")
_MESSAGE = (
    "Use daimon.testing.hang_limit (the shared 60-second hang limit), "
    "an event, stopped_clock for event-loop time, or eventually instead. "
    "stopped_clock does not stop time.sleep. "
    "A wait reached through a helper or fixture needs an opt-out. "
    "For a necessary exception, add `# sleep-ok: <reason>` in the call."
)
_SLEEPS = {"time.sleep", "asyncio.sleep", "anyio.sleep"}
_LIMITS = {
    "asyncio.wait_for": (1, ("timeout",)),
    "asyncio.wait": (None, ("timeout",)),
    "asyncio.timeout": (0, ("delay",)),
    "anyio.fail_after": (0, ("delay",)),
    "anyio.move_on_after": (0, ("delay",)),
    "daimon.testing.eventually": (None, ("seconds",)),
    "daimon.testing.eventually.eventually": (None, ("seconds",)),
}
_STOPPED_CLOCK = {"daimon.testing.stopped_clock", "daimon.testing.stopped_clock.stopped_clock"}
_HUNK = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@")


@dataclass(frozen=True)
class Finding:
    path: str
    line: int
    end_line: int
    exact: str
    kind: str
    match: str
    scope: tuple[str, ...]
    indent: int


def git(root: Path, *args: str) -> str:
    done = subprocess.run(
        ["git", "-C", str(root), *args],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if done.returncode:
        raise RuntimeError(f"git {' '.join(args)}: {done.stderr.strip()}")
    return done.stdout


def is_test(path: str) -> bool:
    if not path.endswith(".py"):
        return False
    parts = path.split("/")
    if parts[0] == "tests" or parts[:3] == ["qa", "live", "tests"]:
        return True
    if len(parts) >= 4 and parts[0] in ("packages", "apps") and parts[2] == "tests":
        return True
    if len(parts) >= 5 and parts[:2] == ["packages", "adapters"] and parts[3] == "tests":
        return True
    return parts[:2] == ["packages", "testing"] or parts[:4] == [
        "packages",
        "mux",
        "mux",
        "testing",
    ]


def number(node: ast.expr) -> int | float | None:
    if isinstance(node, ast.Constant) and type(node.value) in (int, float):
        return cast(int | float, node.value)
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.UAdd, ast.USub)):
        value = number(node.operand)
        if value is not None:
            return -value if isinstance(node.op, ast.USub) else value
    return None


def argument(call: ast.Call, position: int | None, keywords: tuple[str, ...]) -> ast.expr | None:
    if position is not None and len(call.args) > position:
        return call.args[position]
    return next((word.value for word in call.keywords if word.arg in keywords), None)


def scan(path: str, source: str) -> list[Finding]:
    try:
        tree = ast.parse(source)
    except SyntaxError:
        return []  # Python syntax is checked separately by ruff.
    lines = source.splitlines()
    bindings = imports(tree, "", False)
    found: list[Finding] = []

    def resolved(node: ast.expr) -> str:
        raw = dotted(node)
        first, _, rest = raw.partition(".")
        bound = bindings.get(first, "")
        return f"{bound}.{rest}" if bound and rest else bound

    class Calls(ast.NodeVisitor):
        def __init__(self) -> None:
            self.clock_stopped = False
            self.scope: list[str] = []

        def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
            # Defaults and decorators run while the function is defined.
            for decorator in node.decorator_list:
                self.visit(decorator)
            self.visit(node.args)
            if node.returns:
                self.visit(node.returns)
            before = self.clock_stopped
            self.clock_stopped = False
            self.scope.append(node.name)
            for statement in node.body:
                self.visit(statement)
            self.scope.pop()
            self.clock_stopped = before

        def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
            self.visit_FunctionDef(node)

        def visit_ClassDef(self, node: ast.ClassDef) -> None:
            for decorator in node.decorator_list:
                self.visit(decorator)
            for base in node.bases:
                self.visit(base)
            for keyword in node.keywords:
                self.visit(keyword.value)
            self.scope.append(node.name)
            for statement in node.body:
                self.visit(statement)
            self.scope.pop()

        def visit_Lambda(self, node: ast.Lambda) -> None:
            self.visit(node.args)
            before = self.clock_stopped
            self.clock_stopped = False
            self.visit(node.body)
            self.clock_stopped = before

        def visit_GeneratorExp(self, node: ast.GeneratorExp) -> None:
            before = self.clock_stopped
            self.clock_stopped = False
            self.generic_visit(node)
            self.clock_stopped = before

        def visit_With(self, node: ast.With | ast.AsyncWith) -> None:
            for item in node.items:
                self.visit(item.context_expr)
                if item.optional_vars:
                    self.visit(item.optional_vars)
            before = self.clock_stopped
            self.clock_stopped |= any(
                isinstance(item.context_expr, ast.Call)
                and resolved(item.context_expr.func) in _STOPPED_CLOCK
                for item in node.items
            )
            for statement in node.body:
                self.visit(statement)
            self.clock_stopped = before

        def visit_AsyncWith(self, node: ast.AsyncWith) -> None:
            self.visit_With(node)

        def visit_Call(self, node: ast.Call) -> None:
            name = resolved(node.func)
            if (not self.clock_stopped or name == "time.sleep") and name in _SLEEPS:
                delay = argument(node, 0, ("delay", "seconds"))
                if delay is not None and not (
                    isinstance(delay, ast.Constant)
                    and type(delay.value) in (int, float)
                    and delay.value == 0
                ):
                    self.add(node, name, delay)
            elif not self.clock_stopped and name in _LIMITS:
                position, keywords = _LIMITS[name]
                limit = argument(node, position, keywords)
                value = number(limit) if limit is not None else None
                if limit is not None and value is not None and 0 < value < 10:
                    self.add(node, name, limit)
            self.generic_visit(node)

        def add(self, call: ast.Call, name: str, timing: ast.expr) -> None:
            if not any(_OK.search(line) for line in lines[call.lineno - 1 : call.end_lineno]):
                found.append(
                    Finding(
                        path,
                        call.lineno,
                        call.end_lineno or call.lineno,
                        ast.unparse(call),
                        name,
                        ast.unparse(timing),
                        tuple(self.scope),
                        len(lines[call.lineno - 1]) - len(lines[call.lineno - 1].lstrip()),
                    )
                )

    Calls().visit(tree)
    return found


def read(root: Path, rev: str, path: str) -> str:
    done = subprocess.run(
        ["git", "-C", str(root), "show", f"{rev}:{path}"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    return done.stdout if done.returncode == 0 else ""


def added_ranges(root: Path, base: str, head: str, paths: list[str]) -> dict[str, list[range]]:
    ranges: dict[str, list[range]] = {}
    for path in paths:
        diff = git(
            root,
            "-c",
            "core.quotepath=false",
            "diff",
            "--unified=0",
            "--inter-hunk-context=0",
            "--no-renames",
            "--no-ext-diff",
            "--no-color",
            base,
            head,
            "--",
            path,
        )
        for line in diff.splitlines():
            if not (match := _HUNK.match(line)):
                continue
            start = int(match[1])
            count = int(match[2]) if match[2] is not None else 1
            if count:
                ranges.setdefault(path, []).append(range(start, start + count))
    return ranges


def added_line(item: Finding, ranges: list[range]) -> int | None:
    for lines in ranges:
        first = max(item.line, lines.start)
        if first <= item.end_line and first < lines.stop:
            return first
    return None


def added(root: Path, base: str, head: str) -> list[Finding]:
    paths = [
        path
        for path in git(
            root, "-c", "core.quotepath=false", "diff", "--name-only", "--no-renames", base, head
        ).splitlines()
        if is_test(path)
    ]
    old_by_path = {path: scan(path, read(root, base, path)) for path in paths}
    new_by_path = {path: scan(path, read(root, head, path)) for path in paths}
    ranges = added_ranges(root, base, head, paths)
    old_items = [item for path in paths for item in old_by_path[path]]
    new_items = [item for path in paths for item in new_by_path[path]]

    def local_key(item: Finding) -> tuple[str, tuple[str, ...], str, str]:
        return item.path, item.scope, item.match, item.kind

    old_counts = Counter(local_key(item) for item in old_items)
    new_counts = Counter(local_key(item) for item in new_items)
    paired_old: set[Finding] = set()
    paired_new: set[Finding] = set()
    forced: list[Finding] = []
    for path in paths:
        calls = [(item, added_line(item, ranges.get(path, []))) for item in new_by_path[path]]
        for previous in old_by_path[path]:
            key = local_key(previous)
            if new_counts[key] <= old_counts[key] or previous in paired_old:
                continue
            moved = next(
                (
                    item
                    for item, line in calls
                    if line is not None
                    and item not in paired_new
                    and local_key(item) == key
                    and item.indent > previous.indent
                ),
                None,
            )
            if moved is None:
                continue
            duplicate = next(
                (
                    item
                    for item, line in calls
                    if line is None
                    and item not in paired_new
                    and local_key(item) == key
                    and item.indent == previous.indent
                    and item.line < moved.line
                ),
                None,
            )
            if duplicate is not None:
                # Git may align the new duplicate with the old line, then blame the reindent.
                paired_old.add(previous)
                paired_new.update((moved, duplicate))
                forced.append(duplicate)

    remaining_old = [item for item in old_items if item not in paired_old]
    remaining_new = [item for item in new_items if item not in paired_new]
    # Exact calls can move between files or functions. Credit them before the local fallback.
    remaining_new.sort(
        key=lambda item: (
            added_line(item, ranges.get(item.path, [])) is not None,
            item.path,
            item.line,
        )
    )
    matched_new: set[Finding] = set()
    for item in remaining_new:
        match = next(
            (old for old in remaining_old if (old.exact, old.kind) == (item.exact, item.kind)),
            None,
        )
        if match is not None:
            remaining_old.remove(match)
            matched_new.add(item)
    for item in remaining_new:
        if item in matched_new:
            continue
        match = next((old for old in remaining_old if local_key(old) == local_key(item)), None)
        if match is not None:
            remaining_old.remove(match)
            matched_new.add(item)
    found = forced + [
        replace(item, line=line)
        for item in remaining_new
        if item not in matched_new
        if (line := added_line(item, ranges.get(item.path, []))) is not None
    ]
    return sorted(found, key=lambda item: (item.path, item.line, item.kind))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", help="the pull request base revision")
    parser.add_argument("--head", default="HEAD", help="revision to check (default: HEAD)")
    parser.add_argument("--blocking", action="store_true", help="fail when findings are present")
    args = parser.parse_args(argv)
    if not args.base:
        print("new test timing: no base; skipped")
        return 0
    try:
        findings = added(Path.cwd(), args.base, args.head)
    except Exception as error:
        level = "error" if args.blocking else "warning"
        reason = str(error).replace("\n", " ")
        message = f"new test timing could not run: {reason}"
        if os.environ.get("GITHUB_ACTIONS") == "true":
            print(f"::{level} title=new test timing::{message}")
        else:
            print(f"{level}: {message}")
        return 2 if args.blocking else 0
    for item in findings:
        if os.environ.get("GITHUB_ACTIONS") == "true":
            level = "error" if args.blocking else "warning"
            print(f"::{level} file={item.path},line={item.line},title=new test timing::{_MESSAGE}")
        print(f"{item.path}:{item.line}: new {item.kind}: {_MESSAGE}")
    print(f"new test timing: {len(findings)} finding(s)")
    return 1 if args.blocking and findings else 0


if __name__ == "__main__":
    sys.exit(main())
