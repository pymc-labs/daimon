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

from check_test_patches import dotted, imports

_OK = re.compile(r"#\s*sleep-ok:\s*\S")
_MESSAGE = (
    "Use daimon.testing.hang_limit (the shared 60-second hang limit), "
    "an event, stopped_clock for event-loop time, or eventually instead. "
    "stopped_clock does not stop time.sleep. "
    "A helper closure outside stopped_clock needs an opt-out. "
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
    source: str
    kind: str
    match: str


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
        return node.value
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
    owned: list[tuple[Finding, str | None]] = []
    usages: dict[str, list[tuple[str | None, bool]]] = {}

    def resolved(node: ast.expr) -> str:
        raw = dotted(node)
        first, _, rest = raw.partition(".")
        bound = bindings.get(first, "")
        return f"{bound}.{rest}" if bound and rest else bound

    functions = {
        node.name: node
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }

    def clock_context(node: ast.With | ast.AsyncWith) -> bool:
        return any(
            isinstance(item.context_expr, ast.Call)
            and resolved(item.context_expr.func) in _STOPPED_CLOCK
            for item in node.items
        )

    def stopped_fixture(node: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
        if not any(
            resolved(decorator.func if isinstance(decorator, ast.Call) else decorator)
            in {"pytest.fixture", "pytest_asyncio.fixture"}
            for decorator in node.decorator_list
        ):
            return False

        class YieldsUnderClock(ast.NodeVisitor):
            def __init__(self) -> None:
                self.stopped = False
                self.found = False

            def visit_With(self, context: ast.With | ast.AsyncWith) -> None:
                before = self.stopped
                self.stopped |= clock_context(context)
                for statement in context.body:
                    self.visit(statement)
                self.stopped = before

            visit_AsyncWith = visit_With

            def visit_Yield(self, value: ast.Yield | ast.YieldFrom) -> None:
                self.found |= self.stopped

            visit_YieldFrom = visit_Yield

        visitor = YieldsUnderClock()
        for statement in node.body:
            visitor.visit(statement)
        return visitor.found

    clock_fixtures = {name for name, node in functions.items() if stopped_fixture(node)}

    class Calls(ast.NodeVisitor):
        def __init__(self) -> None:
            self.clock_stopped = False
            self.owner: str | None = None

        def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
            before_owner, before_clock = self.owner, self.clock_stopped
            self.owner = node.name
            self.clock_stopped = node.name.startswith("test_") and bool(
                {arg.arg for arg in node.args.args} & clock_fixtures
            )
            for statement in node.body:
                self.visit(statement)
            self.owner, self.clock_stopped = before_owner, before_clock

        visit_AsyncFunctionDef = visit_FunctionDef

        def visit_With(self, node: ast.With | ast.AsyncWith) -> None:
            for item in node.items:
                self.visit(item.context_expr)
                if item.optional_vars:
                    self.visit(item.optional_vars)
            before = self.clock_stopped
            self.clock_stopped |= clock_context(node)
            for statement in node.body:
                self.visit(statement)
            self.clock_stopped = before

        visit_AsyncWith = visit_With

        def visit_Call(self, call: ast.Call) -> None:
            name = resolved(call.func)
            if isinstance(call.func, ast.Name) and call.func.id in functions:
                usages.setdefault(call.func.id, []).append((self.owner, self.clock_stopped))
            if (not self.clock_stopped or name == "time.sleep") and name in _SLEEPS:
                delay = argument(call, 0, ("delay", "seconds"))
                if delay is not None and not (
                    isinstance(delay, ast.Constant)
                    and type(delay.value) in (int, float)
                    and delay.value == 0
                ):
                    self.add(call, name, delay)
            elif not self.clock_stopped and name in _LIMITS:
                position, keywords = _LIMITS[name]
                limit = argument(call, position, keywords)
                value = number(limit) if limit is not None else None
                if value is not None and 0 < value < 10:
                    self.add(call, name, limit)
            self.generic_visit(call)

        def add(self, call: ast.Call, name: str, timing: ast.expr) -> None:
            if not any(_OK.search(line) for line in lines[call.lineno - 1 : call.end_lineno]):
                owned.append(
                    (
                        Finding(
                            path,
                            call.lineno,
                            call.end_lineno,
                            ast.unparse(call),
                            name,
                            ast.unparse(timing),
                        ),
                        self.owner,
                    )
                )

    Calls().visit(tree)
    exempt_helpers: set[str] = set()
    while True:
        newly_exempt = {
            name
            for name, sites in usages.items()
            if sites and all(stopped or owner in exempt_helpers for owner, stopped in sites)
        } - exempt_helpers
        if not newly_exempt:
            break
        exempt_helpers.update(newly_exempt)
    return [
        item for item, owner in owned if item.kind == "time.sleep" or owner not in exempt_helpers
    ]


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
    old = Counter(
        (item.match, item.kind) for path in paths for item in scan(path, read(root, base, path))
    )
    ranges = added_ranges(root, base, head, paths)
    changed: list[tuple[Finding, int]] = []
    for path in paths:
        for item in scan(path, read(root, head, path)):
            line = added_line(item, ranges.get(path, []))
            if line is None:
                if old[(item.match, item.kind)] > 0:
                    old[(item.match, item.kind)] -= 1
            else:
                changed.append((item, line))
    found: list[Finding] = []
    for item, line in changed:
        key = (item.match, item.kind)
        if old[key] > 0:
            old[key] -= 1
        else:
            found.append(replace(item, line=line))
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
