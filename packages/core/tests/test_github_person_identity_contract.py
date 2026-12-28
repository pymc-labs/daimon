"""GitHub identity has one production read path."""

from __future__ import annotations

import ast
import re
from pathlib import Path


def test_github_identity_tables_have_no_separate_reader() -> None:
    root = Path(__file__).resolve().parents[3]
    core = root / "packages/core/daimon/core"
    adapters = root / "packages/adapters"
    # These modules own the schema, writes, privacy/erasure, or the one resolver.
    owners = {
        "packages/core/daimon/core/_models.py",
        "packages/core/daimon/core/erasure.py",
        "packages/core/daimon/core/privacy.py",
        "packages/core/daimon/core/purge.py",
        "packages/core/daimon/core/stores/external_ids.py",
        "packages/core/daimon/core/stores/github_links.py",
        "packages/core/daimon/core/stores/github_person_identity.py",
        "packages/core/daimon/core/stores/personal_evidence.py",
        "packages/core/daimon/core/stores/tenant_retirement.py",
        "packages/adapters/cli/daimon/adapters/cli/commands/cutover/links.py",
    }
    for base in (core, adapters):
        for path in base.rglob("*.py"):
            if "tests" in path.parts or path.relative_to(root).as_posix() in owners:
                continue
            tree = ast.parse(path.read_text())
            models = {
                "AccountGitHubLink",
                "AccountExternalId",
                "GitHubUserLink",
                "PendingIdentityLink",
            }
            tables = {
                "account_github_links",
                "account_external_ids",
                "github_user_links",
                "pending_identity_links",
            }
            for node in ast.walk(tree):
                if isinstance(node, ast.Name):
                    assert node.id not in models, (path, node.id)
                elif isinstance(node, ast.Attribute):
                    assert node.attr not in models, (path, node.attr)
                elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                    assert not (tables & set(re.findall(r"\b[a-z_]+\b", node.value))), path
