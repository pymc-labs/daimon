"""GitHub identity has one production read path."""

from __future__ import annotations

from pathlib import Path


def test_github_identity_tables_have_no_separate_reader() -> None:
    root = Path(__file__).resolve().parents[3]
    core = root / "packages/core/daimon/core"
    adapters = root / "packages/adapters"
    # These modules own the schema, writes, privacy/erasure, or the one resolver.
    owners = {
        "_models.py",
        "erasure.py",
        "privacy.py",
        "purge.py",
        "external_ids.py",
        "github_links.py",
        "github_person_identity.py",
        "personal_evidence.py",
        "tenant_retirement.py",
    }
    for base in (core, adapters):
        for path in base.rglob("*.py"):
            if "tests" in path.parts or path.name in owners:
                continue
            source = path.read_text()
            assert "AccountGitHubLink" not in source, path
            assert "AccountExternalId" not in source, path
            assert "account_github_links" not in source, path
            assert "account_external_ids" not in source, path
