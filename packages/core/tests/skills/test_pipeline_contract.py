"""Every repository import enters the core pipeline that owns its write locks."""

from __future__ import annotations

import ast
from pathlib import Path


def test_repository_import_paths_share_the_core_pipeline() -> None:
    root = Path(__file__).resolve().parents[4]
    callers: set[str] = set()
    direct_writers: set[str] = set()
    for path in (root / "packages").rglob("*.py"):
        if "tests" in path.parts:
            continue
        relative = path.relative_to(root).as_posix()
        tree = ast.parse(path.read_text())
        imports = (node for node in ast.walk(tree) if isinstance(node, ast.ImportFrom))
        for node in imports:
            names = {alias.name for alias in node.names}
            if node.module == "daimon.core.skills.pipeline" and "run_skill_sync" in names:
                callers.add(relative)
            if node.module == "daimon.core.skills.sync" and "sync_skills" in names:
                direct_writers.add(relative)

    assert callers == {
        "packages/core/daimon/core/skill_library.py",
        "packages/adapters/cli/daimon/adapters/cli/commands/skills.py",
        "packages/adapters/discord/daimon/adapters/discord/credential_modals.py",
        "packages/adapters/slack/daimon/adapters/slack/credential_submissions.py",
        "packages/adapters/teams/daimon/adapters/teams/credential_requests.py",
        "packages/adapters/mcp/daimon/adapters/mcp/tools/skills.py",
    }
    assert direct_writers == {"packages/core/daimon/core/skills/pipeline.py"}
