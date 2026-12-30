"""Every caller of a compare-and-create private start carries its lost outcome."""

from __future__ import annotations

import ast
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# Each discovered caller states where its lost result ends. A new call fails until
# someone traces it to release, notice and log, or to a control that tells its presser.
CALLER_ENDS = {
    "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py:DirectMessageCog._start": "passes lost to a caller that releases waiting messages, tells once and logs",
    "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py:DirectMessageCog._discover": "first burst released, then one notice and log on a foreign winner",
    "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py:DirectMessageCog._open": "passes a lost marker; the first burst is released, told once and logged",
    "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py:DirectMessageCog.on_message": "closes the lost burst before one notice and log",
    "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py:DirectMessageCog._offer.start_pick": "held burst released, picker card tells once and suppression is logged",
    "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py:DirectMessageCog._make_move": "switch card tells and logs; held messages are released",
    "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py:DirectMessageCog._restart": "no burst waits; restart card tells once and suppression is logged",
    "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py:DirectMessageCog.start_private_answer": "no burst waits; busy result tells the presser and its outcome is logged",
    "packages/adapters/slack/daimon/adapters/slack/direct_messages.py:_start_cold": "passes lost to a caller that releases waiting messages, tells once and logs",
    "packages/adapters/slack/daimon/adapters/slack/direct_messages.py:_answer_burst": "first burst released, then one notice and log",
    "packages/adapters/slack/daimon/adapters/slack/direct_messages.py:handle_dm_agent_pick": "picker burst released, card tells once and loss is logged",
}


@dataclass(frozen=True)
class CallSite:
    key: str
    target: str
    discarded: bool


def _production_files() -> list[Path]:
    adapters_root = ROOT / "packages/adapters"
    adapters = (
        path
        for path in adapters_root.rglob("*.py")
        if "daimon" in path.relative_to(adapters_root).parts
    )
    core = (ROOT / "packages/core/daimon").rglob("*.py")
    return sorted([*adapters, *core])


def _inventory() -> tuple[list[CallSite], dict[str, ast.FunctionDef | ast.AsyncFunctionDef]]:
    calls: list[CallSite] = []
    functions: dict[str, ast.FunctionDef | ast.AsyncFunctionDef] = {}

    class Find(ast.NodeVisitor):
        def __init__(self, path: Path) -> None:
            self.path = path
            self.scope: list[str] = []
            self.parents: list[ast.AST] = []

        def visit_ClassDef(self, node: ast.ClassDef) -> None:
            self.scope.append(node.name)
            self.generic_visit(node)
            self.scope.pop()

        def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
            self.scope.append(node.name)
            functions[self.key] = node
            self.generic_visit(node)
            self.scope.pop()

        visit_AsyncFunctionDef = visit_FunctionDef

        @property
        def key(self) -> str:
            return f"{self.path.relative_to(ROOT)}:{'.'.join(self.scope)}"

        def generic_visit(self, node: ast.AST) -> None:
            self.parents.append(node)
            super().generic_visit(node)
            self.parents.pop()

        def visit_Call(self, node: ast.Call) -> None:
            name = node.func.id if isinstance(node.func, ast.Name) else None
            if name is None and isinstance(node.func, ast.Attribute):
                name = node.func.attr
            if name is not None:
                statement = next(
                    (parent for parent in reversed(self.parents) if isinstance(parent, ast.stmt)),
                    None,
                )
                calls.append(CallSite(self.key, name, isinstance(statement, ast.Expr)))
            self.generic_visit(node)

    for path in _production_files():
        Find(path).visit(ast.parse(path.read_text(encoding="utf-8")))
    return calls, functions


def test_every_cold_start_caller_carries_its_lost_result() -> None:
    calls, functions = _inventory()
    direct = [call for call in calls if call.target == "start_cold_dm"]

    # Follow the local functions that return a lost row or its explicit marker.
    # Derive them from their returns, so a new wrapper also exposes its callers.
    def returns_start_result(function: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
        assigned = {
            target.id
            for node in ast.walk(function)
            if isinstance(node, ast.Assign)
            and any(
                isinstance(child, ast.Call)
                and (
                    child.func.id
                    if isinstance(child.func, ast.Name)
                    else getattr(child.func, "attr", None)
                )
                == "start_cold_dm"
                for child in ast.walk(node.value)
            )
            for target in node.targets
            if isinstance(target, ast.Name)
        }
        return any(
            isinstance(node, ast.Return)
            and node.value is not None
            and (
                isinstance(node.value, ast.Name)
                and node.value.id in assigned
                or any(
                    isinstance(child, ast.Call)
                    and (
                        child.func.id
                        if isinstance(child.func, ast.Name)
                        else getattr(child.func, "attr", None)
                    )
                    == "start_cold_dm"
                    for child in ast.walk(node.value)
                )
            )
            for node in ast.walk(function)
        )

    wrappers = {call.key for call in direct if returns_start_result(functions[call.key])}
    wrappers.update(
        key
        for key, function in functions.items()
        if function.returns is not None and "_LostStart" in ast.unparse(function.returns)
    )

    def calls_wrapper(call: CallSite) -> bool:
        for wrapper in wrappers:
            path, scope = wrapper.split(":", 1)
            owner, _, name = scope.rpartition(".")
            if call.target != name or not call.key.startswith(f"{path}:"):
                continue
            if not owner or call.key.startswith(f"{path}:{owner}."):
                return True
        return False

    followed = [call for call in calls if call.target == "start_cold_dm" or calls_wrapper(call)]
    assert not [call.key for call in followed if call.discarded], (
        "a lost start result was discarded before its caller could settle it"
    )
    assert {call.key for call in followed} == set(CALLER_ENDS), (
        "review every new caller's released, told and logged end"
    )
