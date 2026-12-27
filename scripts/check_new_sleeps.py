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
    function_type = (ast.FunctionDef, ast.AsyncFunctionDef)
    scope_type = (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
    owned: list[tuple[Finding, ast.FunctionDef | ast.AsyncFunctionDef | None]] = []
    usages: dict[
        ast.FunctionDef | ast.AsyncFunctionDef, list[tuple[ast.AST | None, bool, bool]]
    ] = {}

    def resolved(node: ast.expr) -> str:
        raw = dotted(node)
        first, _, rest = raw.partition(".")
        bound = bindings.get(first, "")
        return f"{bound}.{rest}" if bound and rest else bound

    class Bindings(ast.NodeVisitor):
        def __init__(self) -> None:
            self.names: dict[str, ast.FunctionDef | ast.AsyncFunctionDef | None] = {}

        def bind(self, name: str, node: ast.FunctionDef | ast.AsyncFunctionDef | None) -> None:
            if name in self.names:
                self.names[name] = None
            else:
                self.names[name] = node

        def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
            self.bind(node.name, node)

        def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
            self.visit_FunctionDef(node)

        def visit_ClassDef(self, node: ast.ClassDef) -> None:
            self.bind(node.name, None)

        def visit_Name(self, node: ast.Name) -> None:
            if isinstance(node.ctx, (ast.Store, ast.Del)):
                self.bind(node.id, None)

        def visit_Import(self, node: ast.Import) -> None:
            for alias in node.names:
                self.bind(alias.asname or alias.name.partition(".")[0], None)

        def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
            for alias in node.names:
                self.bind(alias.asname or alias.name, None)

    scope_bindings: dict[ast.AST, dict[str, ast.FunctionDef | ast.AsyncFunctionDef | None]] = {}
    for scope in (node for node in ast.walk(tree) if isinstance(node, scope_type)):
        collector = Bindings()
        if isinstance(scope, function_type):
            for parameter in (*scope.args.posonlyargs, *scope.args.args, *scope.args.kwonlyargs):
                collector.bind(parameter.arg, None)
            if scope.args.vararg:
                collector.bind(scope.args.vararg.arg, None)
            if scope.args.kwarg:
                collector.bind(scope.args.kwarg.arg, None)
        for statement in scope.body:
            collector.visit(statement)
        scope_bindings[scope] = collector.names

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
                self.yields = 0
                self.unsafe = False

            def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
                pass

            def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
                self.visit_FunctionDef(node)

            def visit_ClassDef(self, node: ast.ClassDef) -> None:
                pass

            def visit_Lambda(self, node: ast.Lambda) -> None:
                pass

            def visit_With(self, node: ast.With | ast.AsyncWith) -> None:
                for item in node.items:
                    self.visit(item.context_expr)
                    if item.optional_vars:
                        self.visit(item.optional_vars)
                before = self.stopped
                self.stopped |= clock_context(node)
                for statement in node.body:
                    self.visit(statement)
                self.stopped = before

            def visit_AsyncWith(self, node: ast.AsyncWith) -> None:
                self.visit_With(node)

            def visit_Yield(self, node: ast.Yield | ast.YieldFrom) -> None:
                self.yields += 1
                self.unsafe |= not self.stopped

            def visit_YieldFrom(self, node: ast.YieldFrom) -> None:
                self.visit_Yield(node)

            def visit_Return(self, node: ast.Return) -> None:
                self.unsafe = True

        visitor = YieldsUnderClock()
        for statement in node.body:
            visitor.visit(statement)
        return visitor.yields > 0 and not visitor.unsafe

    clock_fixtures = {
        node for node in ast.walk(tree) if isinstance(node, function_type) and stopped_fixture(node)
    }

    class Calls(ast.NodeVisitor):
        def __init__(self) -> None:
            self.clock_stopped = False
            self.scopes: list[ast.AST] = [tree]
            self.awaited_call: ast.Call | None = None

        def owner(self) -> ast.FunctionDef | ast.AsyncFunctionDef | None:
            return next(
                (scope for scope in reversed(self.scopes) if isinstance(scope, function_type)), None
            )

        def helper(self, name: str) -> ast.FunctionDef | ast.AsyncFunctionDef | None:
            for scope in reversed(self.scopes):
                if isinstance(scope, ast.ClassDef) and self.owner() is not None:
                    continue  # Method bodies do not close over their class namespace.
                names = scope_bindings[scope]
                if name in names:
                    candidate = names[name]
                    if (
                        isinstance(scope, ast.ClassDef)
                        or candidate is None
                        or candidate.name.startswith("test_")
                        or candidate.decorator_list
                    ):
                        return None
                    return candidate
            return None

        def fixture_for(self, name: str) -> ast.FunctionDef | ast.AsyncFunctionDef | None:
            parent = self.scopes[-1]
            for scope in (parent, tree) if parent is not tree else (tree,):
                names = scope_bindings[scope]
                if name in names:
                    return names[name]
            return None

        def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
            for decorator in node.decorator_list:
                self.visit(decorator)
            self.visit(node.args)
            if node.returns:
                self.visit(node.returns)
            before_clock = self.clock_stopped
            parameters = (*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs)
            self.clock_stopped = (
                node.name.startswith("test_")
                and isinstance(self.scopes[-1], (ast.Module, ast.ClassDef))
                and any(
                    self.fixture_for(parameter.arg) in clock_fixtures for parameter in parameters
                )
            )
            self.scopes.append(node)
            for statement in node.body:
                self.visit(statement)
            self.scopes.pop()
            self.clock_stopped = before_clock

        def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
            self.visit_FunctionDef(node)

        def visit_ClassDef(self, node: ast.ClassDef) -> None:
            for decorator in node.decorator_list:
                self.visit(decorator)
            for base in node.bases:
                self.visit(base)
            for keyword in node.keywords:
                self.visit(keyword.value)
            self.scopes.append(node)
            for statement in node.body:
                self.visit(statement)
            self.scopes.pop()

        def visit_Lambda(self, node: ast.Lambda) -> None:
            self.visit(node.args)
            before = self.clock_stopped
            self.clock_stopped = False
            self.visit(node.body)
            self.clock_stopped = before

        def visit_Name(self, node: ast.Name) -> None:
            if isinstance(node.ctx, ast.Load) and (helper := self.helper(node.id)) is not None:
                usages.setdefault(helper, []).append((None, False, False))

        def visit_Await(self, node: ast.Await) -> None:
            before = self.awaited_call
            self.awaited_call = node.value if isinstance(node.value, ast.Call) else None
            self.visit(node.value)
            self.awaited_call = before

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

        def visit_AsyncWith(self, node: ast.AsyncWith) -> None:
            self.visit_With(node)

        def visit_Call(self, node: ast.Call) -> None:
            name = resolved(node.func)
            if (
                isinstance(node.func, ast.Name)
                and (helper := self.helper(node.func.id)) is not None
            ):
                directly_run = (
                    not isinstance(helper, ast.AsyncFunctionDef) or self.awaited_call is node
                )
                usages.setdefault(helper, []).append(
                    (self.owner(), directly_run, self.clock_stopped)
                )
            else:
                self.visit(node.func)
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
            for value in node.args:
                self.visit(value)
            for keyword in node.keywords:
                self.visit(keyword.value)

        def add(self, call: ast.Call, name: str, timing: ast.expr) -> None:
            if not any(_OK.search(line) for line in lines[call.lineno - 1 : call.end_lineno]):
                owned.append(
                    (
                        Finding(
                            path,
                            call.lineno,
                            call.end_lineno or call.lineno,
                            name,
                            ast.unparse(timing),
                            tuple(
                                scope.name
                                for scope in self.scopes
                                if isinstance(
                                    scope, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
                                )
                            ),
                            len(lines[call.lineno - 1]) - len(lines[call.lineno - 1].lstrip()),
                        ),
                        self.owner(),
                    )
                )

    Calls().visit(tree)
    exempt_helpers: set[ast.FunctionDef | ast.AsyncFunctionDef] = set()
    while True:
        newly_exempt = {
            helper
            for helper, sites in usages.items()
            if sites
            and all(
                direct and (stopped or (owner in exempt_helpers and owner is not helper))
                for owner, direct, stopped in sites
            )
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
    old_by_path = {path: scan(path, read(root, base, path)) for path in paths}
    old = Counter((item.match, item.kind) for items in old_by_path.values() for item in items)
    ranges = added_ranges(root, base, head, paths)
    new_by_path = {path: scan(path, read(root, head, path)) for path in paths}
    paired: set[Finding] = set()
    forced: list[Finding] = []
    for path in paths:
        calls = [(item, added_line(item, ranges.get(path, []))) for item in new_by_path[path]]
        for previous in old_by_path[path]:
            key = (previous.match, previous.kind)
            if old[key] == 0:
                continue
            moved = next(
                (
                    item
                    for item, line in calls
                    if line is not None
                    and item not in paired
                    and (item.match, item.kind, item.scope) == (*key, previous.scope)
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
                    and item not in paired
                    and (item.match, item.kind, item.scope) == (*key, previous.scope)
                    and item.indent == previous.indent
                    and item.line < moved.line
                ),
                None,
            )
            if duplicate is not None:
                # Git may align the new duplicate with the old line, then blame the reindent.
                old[key] -= 1
                paired.update((moved, duplicate))
                forced.append(duplicate)
    changed: list[tuple[Finding, int]] = []
    for path in paths:
        for item in new_by_path[path]:
            if item in paired:
                continue
            line = added_line(item, ranges.get(path, []))
            if line is None:
                if old[(item.match, item.kind)] > 0:
                    old[(item.match, item.kind)] -= 1
            else:
                changed.append((item, line))
    found = forced.copy()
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
