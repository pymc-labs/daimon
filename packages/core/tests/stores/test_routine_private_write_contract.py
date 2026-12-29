"""Keep every production writer of routine privacy visible to review."""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

_PACKAGES = Path(__file__).parents[3]
_STORE = "core/daimon/core/stores/routines.py"
_CLI = "adapters/cli/daimon/adapters/cli/commands/routines.py"
_ALLOWED_WRITES = {
    f"{_STORE}:create_routine",  # initial classification
    f"{_STORE}:update_routine",  # the owner/operator switch
    f"{_STORE}:_save_routine_edit",  # automatic demotion on owner/recipient transfer
}
_ALLOWED_OPERATOR = {f"{_CLI}:run_private_change"}


def _private_key(node: ast.expr | None) -> bool:
    return (
        isinstance(node, ast.Constant)
        and node.value == "private"
        or isinstance(node, ast.Attribute)
        and node.attr == "private"
        and isinstance(node.value, ast.Name)
        and node.value.id == "Routine"
    )


def _private_dict(node: ast.expr) -> bool:
    return isinstance(node, ast.Dict) and any(_private_key(key) for key in node.keys)


def _scan(packages: Path) -> tuple[set[str], set[str]]:
    writes: set[str] = set()
    operators: set[str] = set()

    class Finder(ast.NodeVisitor):
        def __init__(self, path: str) -> None:
            self.path = path
            self.stack = ["<module>"]
            self.routine_context = [False]

        @property
        def site(self) -> str:
            return f"{self.path}:{self.stack[-1]}"

        def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
            self.stack.append(node.name)
            self.routine_context.append(
                any(isinstance(part, ast.Name) and part.id == "Routine" for part in ast.walk(node))
            )
            self.generic_visit(node)
            self.routine_context.pop()
            self.stack.pop()

        visit_AsyncFunctionDef = visit_FunctionDef

        def _target(self, node: ast.expr) -> None:
            if (
                isinstance(node, ast.Attribute)
                and node.attr == "private"
                or isinstance(node, ast.Subscript)
                and _private_key(node.slice)
            ):
                writes.add(self.site)
            elif isinstance(node, (ast.Tuple, ast.List)):
                for part in node.elts:
                    self._target(part)

        def visit_Assign(self, node: ast.Assign) -> None:
            for target in node.targets:
                self._target(target)
            self.generic_visit(node)

        def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
            self._target(node.target)
            self.generic_visit(node)

        def visit_AugAssign(self, node: ast.AugAssign) -> None:
            self._target(node.target)
            self.generic_visit(node)

        def visit_Dict(self, node: ast.Dict) -> None:
            if self.routine_context[-1] and _private_dict(node):
                writes.add(self.site)
            self.generic_visit(node)

        def visit_Constant(self, node: ast.Constant) -> None:
            if isinstance(node.value, str) and (
                re.search(
                    r"\bUPDATE\s+(?:public\.)?routines\s+SET\b[^;]*\bprivate\s*=",
                    node.value,
                    re.I | re.S,
                )
                or re.search(
                    r"\bINSERT\s+INTO\s+(?:public\.)?routines\s*\([^)]*\bprivate\b",
                    node.value,
                    re.I | re.S,
                )
            ):
                writes.add(self.site)

        def visit_Call(self, node: ast.Call) -> None:
            fn = node.func
            name = fn.id if isinstance(fn, ast.Name) else getattr(fn, "attr", None)
            if name == "Routine" and any(key.arg == "private" for key in node.keywords):
                writes.add(self.site)
            if name in {"values", "update"} and (
                any(key.arg == "private" for key in node.keywords)
                or any(_private_dict(arg) for arg in node.args)
                or any(_private_dict(key.value) for key in node.keywords)
            ):
                writes.add(self.site)
            if name == "setattr" and len(node.args) > 1 and _private_key(node.args[1]):
                writes.add(self.site)
            if name == "PrivateRequester":
                kind = (
                    node.args[0]
                    if node.args
                    else next((key.value for key in node.keywords if key.arg == "kind"), None)
                )
                if not isinstance(kind, ast.Constant) or kind.value != "owner":
                    operators.add(self.site)
            self.generic_visit(node)

    for path in packages.rglob("*.py"):
        relative = path.relative_to(packages)
        # Test suites and testing packages are fixture code, not production paths.
        if "tests" in relative.parts or "testing" in relative.parts:
            continue
        source = path.read_text()
        if "private" not in source and "PrivateRequester" not in source:
            continue
        Finder(relative.as_posix()).visit(ast.parse(source))
    return writes, operators


def test_private_flag_writes_and_operator_requester_have_one_reviewed_route() -> None:
    writes, operators = _scan(_PACKAGES)
    assert writes == _ALLOWED_WRITES
    assert operators == _ALLOWED_OPERATOR


def test_operator_audit_uses_the_saved_row_for_its_direction() -> None:
    tree = ast.parse((_PACKAGES / _STORE).read_text())
    update = next(
        node
        for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "update_routine"
    )
    audit = next(
        node
        for node in ast.walk(update)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "append_event"
        and any(
            key.arg == "operation"
            and isinstance(key.value, ast.Constant)
            and key.value.value == "operator_private"
            for key in node.keywords
        )
    )
    reason = next(key.value for key in audit.keywords if key.arg == "reason")
    assert ast.unparse(reason) == "'on' if changed.private else 'off'"
    assert any(
        isinstance(node, ast.Compare) and ast.unparse(node) == "current.private != changed.private"
        for node in ast.walk(update)
    )


@pytest.mark.parametrize(
    "body",
    [
        "Routine(private=True)",
        "update(Routine).values(private=True)",
        'values["private"] = True',
        "values.update(private=True)",
        "row.private = True",
        'setattr(row, "private", True)',
        'values = {"private": True}; update(Routine).values(**values)',
        'update(Routine).values(**{"private": True})',
        "update(Routine).values({Routine.private: True})",
        'text("UPDATE routines SET private = true WHERE id = 1")',
    ],
)
def test_scanner_finds_a_planted_private_write(tmp_path: Path, body: str) -> None:
    core = tmp_path / "core" / "daimon" / "core" / "new_route.py"
    core.parent.mkdir(parents=True)
    core.write_text(f"def third():\n    {body}\n")
    writes, operators = _scan(tmp_path)
    assert writes == {"core/daimon/core/new_route.py:third"}
    assert operators == set()


def test_scanner_finds_a_planted_chat_operator(tmp_path: Path) -> None:
    chat = tmp_path / "adapters" / "mcp" / "daimon" / "adapters" / "mcp" / "tools" / "routines.py"
    chat.parent.mkdir(parents=True)
    chat.write_text('def chat():\n    return PrivateRequester("operator", "ops")\n')
    writes, operators = _scan(tmp_path)
    assert writes == set()
    assert operators == {"adapters/mcp/daimon/adapters/mcp/tools/routines.py:chat"}
