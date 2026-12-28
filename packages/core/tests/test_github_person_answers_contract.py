"""One call path for GitHub answers and one caller of the switch mark."""

from __future__ import annotations

import ast
from pathlib import Path

CORE = Path(__file__).parents[1] / "daimon" / "core"
ROOT = Path(__file__).parents[3]
ANSWERS = CORE / "github_person_answers.py"


def test_switch_mark_has_one_caller_in_product_code() -> None:
    callers: set[str] = set()
    paths = [*CORE.rglob("*.py"), *(ROOT / "packages/adapters").glob("*/daimon/**/*.py")]
    for path in paths:
        tree = ast.parse(path.read_text())
        if any(
            isinstance(node, ast.Call)
            and (
                isinstance(node.func, ast.Name)
                and node.func.id == "person_access_epoch"
                or isinstance(node.func, ast.Attribute)
                and node.func.attr == "person_access_epoch"
            )
            for node in ast.walk(tree)
        ):
            callers.add(str(path.relative_to(ROOT)))
    assert callers == {"packages/core/daimon/core/github_person_answers.py"}


def test_all_answer_http_calls_use_the_admission_gate() -> None:
    tree = ast.parse(ANSWERS.read_text())
    sends = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "_send"
    ]
    assert len(sends) == 1
    calls = [ast.unparse(node.func) for node in ast.walk(sends[0]) if isinstance(node, ast.Call)]
    assert "github_installation_budget.admit" in calls
    assert "github_installation_budget.observe" in calls
    assert "self._http.request" in calls
    other_http = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and ast.unparse(node.func).startswith("self._http.")
    ]
    assert len(other_http) == 1


def test_access_answer_endpoints_have_one_owner() -> None:
    owners: set[str] = set()
    for path in CORE.rglob("*.py"):
        if "collaborators/" in path.read_text() or "/installation/repositories" in path.read_text():
            owners.add(str(path.relative_to(CORE)))
    assert owners == {
        "github_person_answers.py",
        "github_app_auth.py",  # installation inventory, not a person's access
        "github_reviews/client.py",  # a pull request review asks about its commenter
        "github_reviews/runner.py",  # checks the review call path when cancellation is requested
    }
