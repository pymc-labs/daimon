"""Each place that can settle a waiting GitHub request calls the shared rule."""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
CALLERS = (
    "packages/adapters/mcp/daimon/adapters/mcp/oauth_github_personal.py",
    "packages/adapters/cli/daimon/adapters/cli/commands/github.py",
    "packages/adapters/mcp/daimon/adapters/mcp/tools/github_requests.py",
    "packages/adapters/scheduler/daimon/adapters/scheduler/github_requests_resume.py",
)


def test_github_request_resume_has_the_four_event_and_poll_callers() -> None:
    found: set[str] = set()
    for file in ROOT.glob("packages/**/daimon/**/*.py"):
        tree = ast.parse(file.read_text(encoding="utf-8"))
        calls = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "resume_settled"
        ]
        if calls:
            path = str(file.relative_to(ROOT))
            assert len(calls) == 1, path
            found.add(path)
    assert found == set(CALLERS)


def test_cli_pair_resumes_only_after_the_pair_is_committed() -> None:
    file = ROOT / "packages/adapters/cli/daimon/adapters/cli/commands/github.py"
    tree = ast.parse(file.read_text(encoding="utf-8"))
    command = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "_pair_verified_person"
    )
    pair = next(
        node
        for node in ast.walk(command)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "pair"
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == "github_person_identity"
    )
    resume = next(
        node
        for node in ast.walk(command)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "resume_settled"
    )
    transaction = next(
        node
        for node in ast.walk(command)
        if isinstance(node, ast.AsyncWith)
        and any(isinstance(child, ast.Call) and child is pair for child in ast.walk(node))
    )
    assert pair.lineno < resume.lineno
    assert resume not in ast.walk(transaction), "the provider check must follow the DB commit"
