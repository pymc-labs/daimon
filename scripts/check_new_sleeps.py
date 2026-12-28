"""Advise on new test waits: base and head calls participate only when a diff hunk
touches them through changed lines or a gap strictly inside a multiline call.
A base call pays for a head call with the same API and exact text anywhere, or
the same API and timing in the same file and function.
Unpaid head calls without an opt-out are findings; a gap-only finding uses
the call's first line.
"""

from __future__ import annotations

import argparse
import ast
import os
import re
import subprocess
import sys
from collections import deque
from dataclasses import dataclass, replace
from pathlib import Path
from typing import cast

from check_test_patches import dotted, imports

_OK = re.compile(r"#\s*sleep-ok:\s*\S")
_MESSAGE = (
    "Use daimon.testing.hang_limit (the shared 60-second hang limit), "
    "an event, stopped_clock for event-loop time, or eventually instead. "
    "stopped_clock does not stop time.sleep. "
    "A wait that runs under stopped_clock through a helper or fixture needs an opt-out. "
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
_HUNK = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")


@dataclass(frozen=True)
class Call:
    path: str
    line: int
    end_line: int
    exact: str
    kind: str
    timing: str
    scope: tuple[str, ...]
    opted_out: bool = False
    gap_only: bool = False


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


def scan(path: str, source: str) -> list[Call]:
    try:
        tree = ast.parse(source)
    except SyntaxError:
        return []  # Python syntax is checked separately by ruff.
    lines = source.splitlines()
    bindings = imports(tree, "", False)
    found: list[Call] = []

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
            for parameter in node.type_params:
                self.visit(parameter)
            self.visit(node.args)
            if node.returns:
                self.visit(node.returns)
            self.scope.append(node.name)
            for statement in node.body:
                self.visit(statement)
            self.scope.pop()

        def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
            self.visit_FunctionDef(node)

        def visit_ClassDef(self, node: ast.ClassDef) -> None:
            for decorator in node.decorator_list:
                self.visit(decorator)
            for parameter in node.type_params:
                self.visit(parameter)
            for base in node.bases:
                self.visit(base)
            for keyword in node.keywords:
                self.visit(keyword.value)
            self.scope.append(node.name)
            for statement in node.body:
                self.visit(statement)
            self.scope.pop()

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
            found.append(
                Call(
                    path,
                    call.lineno,
                    call.end_lineno or call.lineno,
                    ast.unparse(call),
                    name,
                    ast.unparse(timing),
                    tuple(self.scope),
                    opted_out=any(
                        _OK.search(line) for line in lines[call.lineno - 1 : call.end_lineno]
                    ),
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


def diff_ranges(
    root: Path, base: str, head: str, paths: list[str]
) -> tuple[dict[str, list[range | int]], dict[str, list[range | int]]]:
    removed: dict[str, list[range | int]] = {}
    added: dict[str, list[range | int]] = {}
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
            for ranges, start_text, count_text in (
                (removed, match[1], match[2]),
                (added, match[3], match[4]),
            ):
                start = int(start_text)
                count = int(count_text) if count_text is not None else 1
                if count:
                    ranges.setdefault(path, []).append(range(start, start + count))
                else:
                    # A zero-count side names the gap after start.
                    ranges.setdefault(path, []).append(start)
    return removed, added


def touched_line(item: Call, changes: list[range | int]) -> tuple[int, bool] | None:
    for lines in changes:
        if not isinstance(lines, range):
            continue
        first = max(item.line, lines.start)
        if first <= item.end_line and first < lines.stop:
            return first, False
    if any(item.line <= gap < item.end_line for gap in changes if isinstance(gap, int)):
        return item.line, True
    return None


def priority(previous: Call, item: Call) -> int | None:
    if previous.kind != item.kind:
        return None
    same_place = previous.path == item.path and previous.scope == item.scope
    if previous.opted_out:
        return 0 if item.opted_out and same_place and previous.exact == item.exact else None
    if same_place and previous.exact == item.exact:
        return 1 if item.opted_out else 0
    if item.opted_out:
        return None
    if same_place and previous.timing == item.timing:
        return 2
    return 3 if previous.exact == item.exact else None


def unpaid(old: list[Call], new: list[Call]) -> list[int]:
    """Find added calls unpaid by a maximum matching with removed calls."""

    edges: list[list[tuple[int, int]]] = []
    for item in new:
        choices = sorted(
            (rank, index)
            for index, previous in enumerate(old)
            if (rank := priority(previous, item)) is not None
        )
        edges.append(choices)
    order = sorted(
        range(len(new)),
        key=lambda index: (
            new[index].opted_out,
            not new[index].gap_only,
            new[index].path,
            new[index].line,
            index,
        ),
    )
    owner = [-1] * len(old)
    matched_old = [-1] * len(new)
    locked_old = [False] * len(old)

    def augment(start: int, stage: int) -> bool:
        for rank, old_index in edges[start]:
            if rank > stage:
                break
            if locked_old[old_index]:
                continue
            if owner[old_index] < 0:
                owner[old_index] = start
                matched_old[start] = old_index
                return True
        queue = deque([start])
        seen_new = [False] * len(new)
        seen_new[start] = True
        seen_old = [False] * len(old)
        parent = [-1] * len(old)
        while queue:
            new_index = queue.popleft()
            for rank, old_index in edges[new_index]:
                if rank > stage:
                    break
                if locked_old[old_index]:
                    continue
                if seen_old[old_index]:
                    continue
                seen_old[old_index] = True
                parent[old_index] = new_index
                previous = owner[old_index]
                if previous < 0:
                    while old_index >= 0:
                        new_index = parent[old_index]
                        old_index, matched_old[new_index] = matched_old[new_index], old_index
                        owner[matched_old[new_index]] = new_index
                    return True
                if not seen_new[previous]:
                    seen_new[previous] = True
                    queue.append(previous)
        return False

    for stage in (0, 1, 2, 3):
        for index in order:
            if matched_old[index] < 0:
                augment(index, stage)
        if stage in (0, 1):
            locked_old = [new_index >= 0 for new_index in owner]
    return [index for index in range(len(new)) if matched_old[index] < 0]


def added(root: Path, base: str, head: str) -> list[Call]:
    paths = sorted(
        path
        for path in git(
            root, "-c", "core.quotepath=false", "diff", "--name-only", "--no-renames", base, head
        ).splitlines()
        if is_test(path)
    )
    removed, added_lines = diff_ranges(root, base, head, paths)
    old = [
        item
        for path in paths
        for item in scan(path, read(root, base, path))
        if touched_line(item, removed.get(path, [])) is not None
    ]
    new = [
        replace(item, line=touch[0], gap_only=touch[1])
        for path in paths
        for item in scan(path, read(root, head, path))
        if (touch := touched_line(item, added_lines.get(path, []))) is not None
    ]
    found = [new[index] for index in unpaid(old, new) if not new[index].opted_out]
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
