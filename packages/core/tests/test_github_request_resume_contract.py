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
KIND_QUERY_CALLERS = {
    "list_person_waits": {"packages/adapters/mcp/daimon/adapters/mcp/oauth_github_personal.py"},
    "list_linked_admin_waits": {
        "packages/adapters/mcp/daimon/adapters/mcp/oauth_github_personal.py"
    },
    "list_admin_waits": {"packages/core/daimon/core/integration_views.py"},
    "tenants_with_open_requests": {
        "packages/adapters/scheduler/daimon/adapters/scheduler/github_requests_resume.py"
    },
    "resume_settled": set(CALLERS),
}
DIRECT_ROW_CALLERS = {
    "packages/core/daimon/core/stores/github_access_requests.py",  # kind-specific store queries
    "packages/core/daimon/core/stores/github_request_actions.py",  # admin decisions
    "packages/core/daimon/core/stores/github_access.py",  # person warm-keep candidates
    "packages/core/daimon/core/stores/github_removal_notices.py",  # removal invalidates both kinds
    "packages/core/daimon/core/stores/retention.py",  # erasure retires both finished kinds
}


def test_every_request_queue_reader_names_its_kind() -> None:
    found = {name: set[str]() for name in KIND_QUERY_CALLERS}
    direct_rows: set[str] = set()
    for file in ROOT.glob("packages/**/daimon/**/*.py"):
        path = str(file.relative_to(ROOT))
        tree = ast.parse(file.read_text(encoding="utf-8"))
        if path.endswith("/_models.py"):
            continue
        if any(
            isinstance(node, ast.Name) and node.id == "GitHubAccessRequest"
            for node in ast.walk(tree)
        ):
            direct_rows.add(path)
        if path == "packages/core/daimon/core/stores/github_access_requests.py":
            continue
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            name = (
                node.func.id
                if isinstance(node.func, ast.Name)
                else node.func.attr
                if isinstance(node.func, ast.Attribute)
                else None
            )
            assert name not in {"list_asker_requests", "list_waiting"}, path
            if name in found:
                found[name].add(path)
    assert found == KIND_QUERY_CALLERS
    assert direct_rows == DIRECT_ROW_CALLERS


def test_request_writers_select_admin_or_person_explicitly() -> None:
    tool = ROOT / "packages/adapters/mcp/daimon/adapters/mcp/tools/github_requests.py"
    tree = ast.parse(tool.read_text(encoding="utf-8"))
    calls = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "request_access"
    ]
    assert len(calls) == 1
    assert {keyword.arg for keyword in calls[0].keywords} >= {"waits_for"}
    for file in ROOT.glob("packages/**/daimon/**/*.py"):
        tree = ast.parse(file.read_text(encoding="utf-8"))
        functions = set[str]()
        modules = set[str]()
        for node in ast.walk(tree):
            if not isinstance(node, ast.ImportFrom):
                continue
            if node.module == "daimon.core.stores.github_access_requests":
                functions.update(alias.asname or alias.name for alias in node.names)
            elif node.module == "daimon.core.stores":
                modules.update(
                    alias.asname or alias.name
                    for alias in node.names
                    if alias.name == "github_access_requests"
                )
        if file.name == "github_access_requests.py":
            functions.update({"cancel_request", "set_status", "ready_and_continue"})
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            direct = isinstance(node.func, ast.Name) and node.func.id in functions
            attribute = (
                isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id in modules
            )
            if (direct or attribute) and (node.func.id if direct else node.func.attr) in {
                "cancel_request",
                "set_status",
                "ready_and_continue",
            }:
                assert any(keyword.arg == "kind" for keyword in node.keywords), str(file)
    for path in (
        "packages/core/daimon/core/stores/github_access_requests.py",
        "packages/core/daimon/core/stores/github_request_actions.py",
    ):
        tree = ast.parse((ROOT / path).read_text(encoding="utf-8"))
        kinds: set[str] = set()
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Name):
                continue
            if node.func.id == "ready_and_continue":
                kind = next((kw.value for kw in node.keywords if kw.arg == "kind"), None)
                assert isinstance(kind, ast.Constant), path
                assert kind.value in {"person", "admin"}, path
                kinds.add(kind.value)
        assert kinds == (
            {"person", "admin"} if path.endswith("github_access_requests.py") else {"admin"}
        ), path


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
