"""A refused GitHub connect approval stops before either chat adapter sends a link."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("platform", ["discord", "slack"])
def test_refused_connect_approval_stops_discord_or_slack_before_card_effects(
    platform: str,
) -> None:
    path = (
        ROOT
        / "packages/adapters"
        / platform
        / "daimon/adapters"
        / platform
        / "agent_setup/github_requests.py"
    )
    tree = ast.parse(path.read_text(encoding="utf-8"))
    guards = []
    for node in ast.walk(tree):
        for _, statements in ast.iter_fields(node):
            if not isinstance(statements, list):
                continue
            for index, statement in enumerate(statements[:-1]):
                if not isinstance(statement, ast.Try):
                    continue
                assignments = [
                    item
                    for item in statement.body
                    if isinstance(item, ast.Assign)
                    and isinstance(item.value, ast.Await)
                    and isinstance(item.value.value, ast.Call)
                    and isinstance(item.value.value.func, ast.Name)
                    and item.value.value.func.id == "approve_with_connect"
                ]
                if not assignments:
                    continue
                assert len(assignments) == 1
                assert len(assignments[0].targets) == 1
                assert ast.unparse(assignments[0].targets[0]) == "(url, changed)"
                guard = statements[index + 1]
                assert isinstance(guard, ast.If)
                assert ast.unparse(guard.test) == "not changed"
                assert any(isinstance(exit_, ast.Return) for exit_ in ast.walk(guard))
                guards.append(guard)
    assert len(guards) == 1, path
