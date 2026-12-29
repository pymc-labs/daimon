"""Prevent a GitHub writer from bypassing the shared lock order."""

from __future__ import annotations

import ast
import re
from pathlib import Path

PRODUCT = Path(__file__).resolve().parents[2]
LOCK_MODULE = PRODUCT / "core/daimon/core/stores/github_lock_order.py"
OLD_LOCKS = {
    "lock_tenant_grants",
    "lock_repo_grants",
    "lock_repo_grants_batch",
    "lock_request_switch",
}
ROW_MODELS = {"GitHubAccessRequest", "TenantGitHubRepo"}


def _direct_locks(path: Path, source: str) -> list[int]:
    tree = ast.parse(source, filename=str(path))
    found: list[int] = []
    github_area = "github" in path.stem
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            sql = re.sub(r"\s+", " ", node.value.lower())
            target = bool(re.search(r"\b(github_access_requests|tenant_github_repos)\b", sql))
            target |= github_area and bool(re.search(r"\btenants\b", sql))
            if target and re.search(r"\bfor (?:update|share|key share)\b", sql):
                found.append(node.lineno)
        if not isinstance(node, ast.Call):
            continue
        method = node.func.attr if isinstance(node.func, ast.Attribute) else None
        name = node.func.id if isinstance(node.func, ast.Name) else method
        if name in OLD_LOCKS:
            found.append(node.lineno)
            continue
        if name == "with_for_update" and isinstance(node.func, ast.Attribute):
            names = {item.id for item in ast.walk(node.func.value) if isinstance(item, ast.Name)}
            if names & ROW_MODELS or github_area and "Tenant" in names:
                found.append(node.lineno)
        if name == "get" and node.args:
            model = node.args[0]
            if not isinstance(model, ast.Name) or model.id not in ROW_MODELS:
                continue
            if any(
                keyword.arg == "with_for_update"
                and isinstance(keyword.value, ast.Constant)
                and keyword.value.value is True
                for keyword in node.keywords
            ):
                found.append(node.lineno)
    return found


def test_github_resource_locks_have_one_owner() -> None:
    violations: list[str] = []
    for path in PRODUCT.rglob("*.py"):
        if path == LOCK_MODULE or "tests" in path.parts:
            continue
        source = path.read_text()
        if (
            not any(name in source for name in OLD_LOCKS)
            and not (
                "with_for_update" in source
                and (
                    any(name in source for name in ROW_MODELS)
                    or "github" in path.stem
                    and "Tenant" in source
                )
            )
            and not (
                "FOR " in source
                and any(
                    table in source
                    for table in ("github_access_requests", "tenant_github_repos", "tenants")
                )
            )
        ):
            continue
        violations.extend(
            f"{path.relative_to(PRODUCT)}:{line}" for line in _direct_locks(path, source)
        )
    assert violations == []
