"""Every cold private start has an explicit lost-route outcome."""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MODULES = {
    "discord": ROOT
    / "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py",
    "slack": ROOT / "packages/adapters/slack/daimon/adapters/slack/direct_messages.py",
}


def _callers(path: Path, name: str) -> set[str]:
    class Calls(ast.NodeVisitor):
        def __init__(self) -> None:
            self.functions: list[str] = []
            self.found: set[str] = set()

        def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
            self.functions.append(node.name)
            self.generic_visit(node)
            self.functions.pop()

        visit_AsyncFunctionDef = visit_FunctionDef

        def visit_Call(self, node: ast.Call) -> None:
            if isinstance(node.func, ast.Name) and node.func.id == name:
                self.found.add(".".join(self.functions))
            self.generic_visit(node)

    visitor = Calls()
    visitor.visit(ast.parse(path.read_text(encoding="utf-8")))
    return visitor.found


def test_every_cold_start_has_a_winner_or_a_visible_refusal() -> None:
    starts = {platform: _callers(path, "start_cold_dm") for platform, path in MODULES.items()}
    assert starts == {
        "discord": {"_start", "start_private_answer"},
        "slack": {"_start_cold"},
    }, "review each new cold start's lost-route outcome"
    assert _callers(MODULES["discord"], "winning_cold_dm") == {
        "_discover",
        "_offer.start_pick",
    }, "first messages and held picker bursts reuse a same-workspace winner"
    assert _callers(MODULES["slack"], "winning_cold_dm") == {"_start_cold"}
    # Private-answer starts instead return busy to the button, which tells its presser.
    tree = ast.parse(MODULES["discord"].read_text(encoding="utf-8"))
    private = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "start_private_answer"
    )
    assert any(
        isinstance(node, ast.If)
        and ast.unparse(node.test) == "conversation is None"
        and len(node.body) == 1
        and isinstance(node.body[0], ast.Return)
        and isinstance(node.body[0].value, ast.Constant)
        and node.body[0].value.value == "busy"
        for node in ast.walk(private)
    )
