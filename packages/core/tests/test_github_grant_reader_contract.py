"""Guard the two repository views across production call sites."""

from __future__ import annotations

import ast
from collections import Counter
from functools import cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
PRODUCTION = (ROOT / "packages/core/daimon", ROOT / "packages/adapters")
UNKNOWN_ASKERS = {
    ("packages/core/daimon/core/sessions.py", "DECLARED_REPOSITORIES"): (
        1,
        "session declaration must retain its asker",
    ),
    ("packages/core/daimon/core/sessions.py", "HEADLESS_SESSION"): (
        1,
        "routine owner or shared-thread identity must reach session creation",
    ),
    ("packages/core/daimon/core/github_app_session.py", "HEADLESS_SESSION"): (
        3,
        "nullable session account must become a typed requester identity",
    ),
    ("packages/core/daimon/core/github_app_session.py", "TOKEN_ROTATION"): (
        1,
        "rotation must read the original asker from the session",
    ),
    ("packages/core/daimon/core/stores/github_issued_tokens.py", "TOKEN_ROTATION"): (
        1,
        "rotation check must read the original asker from the session",
    ),
    ("packages/adapters/mcp/daimon/adapters/mcp/github_router.py", "ROUTER_SESSION"): (
        1,
        "router record must retain its original asker",
    ),
    ("packages/core/daimon/core/here_card.py", "AGENT_DETAILS"): (
        1,
        "details must carry the viewing account",
    ),
    ("packages/core/daimon/core/github_repo_auth.py", "SKILL_TOKEN"): (
        1,
        "skill import must identify the request or stay agent inventory",
    ),
    ("packages/adapters/slack/daimon/adapters/slack/agent_setup/read.py", "AGENT_DETAILS"): (
        1,
        "Slack details loader must carry the viewing account",
    ),
    ("packages/adapters/teams/daimon/adapters/teams/setup_panel.py", "AGENT_DETAILS"): (
        1,
        "Teams details loader must carry the viewing account",
    ),
}


@cache
def _modules() -> list[tuple[str, ast.Module]]:
    result: list[tuple[str, ast.Module]] = []
    for folder in PRODUCTION:
        for path in folder.rglob("*.py"):
            if "tests" in path.parts:
                continue
            source = path.read_text()
            if not any(
                name in source
                for name in (
                    "AgentGitHubGrant",
                    "agent_github_grants",
                    "list_live_grant_repositories",
                    "list_agent_grants",
                    "request_repositories",
                    "AskerNotKnown",
                )
            ):
                continue
            result.append((str(path.relative_to(ROOT)), ast.parse(source)))
    return result


def test_grant_table_reads_stay_in_stores() -> None:
    violations: list[tuple[str, int, str]] = []
    for path, tree in _modules():
        if "/stores/" in path or path.endswith("/_models.py"):
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and any(
                imported.name
                in {"AgentGitHubGrant", "list_live_grant_repositories", "list_agent_grants"}
                for imported in node.names
            ):
                violations.append((path, node.lineno, "direct grant import"))
            if isinstance(node, ast.Name) and node.id in {
                "AgentGitHubGrant",
                "list_live_grant_repositories",
                "list_agent_grants",
            }:
                violations.append((path, node.lineno, node.id))
            if isinstance(node, ast.Attribute) and node.attr in {
                "list_live_grant_repositories",
                "list_agent_grants",
            }:
                violations.append((path, node.lineno, node.attr))
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                sql = node.value.lower()
                if "from agent_github_grants" in sql or "join agent_github_grants" in sql:
                    violations.append((path, node.lineno, "direct grant SQL"))
    assert violations == []


def test_request_reader_calls_supply_an_asker() -> None:
    calls: list[tuple[str, int]] = []
    missing: list[tuple[str, int]] = []
    for path, tree in _modules():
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
            if name != "request_repositories":
                continue
            calls.append((path, node.lineno))
            if not any(keyword.arg == "asker" for keyword in node.keywords):
                missing.append((path, node.lineno))
    assert len(calls) >= 3, "the request reader must be used by each GitHub reach path"
    assert missing == []


def test_unknown_askers_have_one_reviewed_allow_list() -> None:
    observed: Counter[tuple[str, str]] = Counter()
    for path, tree in _modules():
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Attribute)
                and isinstance(node.value, ast.Name)
                and node.value.id == "AskerNotKnown"
            ):
                observed[(path, node.attr)] += 1
    assert observed == {key: count for key, (count, _reason) in UNKNOWN_ASKERS.items()}
