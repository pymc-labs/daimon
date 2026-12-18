"""Pin production server-list reads so new identity readers need review."""

from __future__ import annotations

import ast
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
_SERVER_ATTRIBUTES = {
    "packages/adapters/cli/daimon/adapters/cli/commands/cutover/names.py": 6,
    "packages/adapters/discord/daimon/adapters/discord/commands/cold_dm_views.py": 4,
    "packages/adapters/scheduler/daimon/adapters/scheduler/daimon_actions.py": 2,
    "packages/adapters/web/daimon/adapters/web/integrations.py": 1,
    "packages/core/daimon/core/config.py": 3,
    "packages/core/daimon/core/integration_views.py": 2,
    "packages/core/daimon/core/tool_safety.py": 1,
    "packages/mux/mux/drivers/openai/mcp_auth.py": 2,
    "packages/testing/daimon/testing/headless_bindings.py": 1,
    "packages/testing/daimon/testing/qa_mcp_host.py": 1,
}


def test_identity_server_list_readers_stay_in_validation_and_projection() -> None:
    found = {}
    for path in _ROOT.glob("packages/**/*.py"):
        if "tests" in path.parts:
            continue
        tree = ast.parse(path.read_text())
        count = sum(
            isinstance(node, ast.Attribute) and node.attr == "servers" for node in ast.walk(tree)
        )
        if count:
            found[str(path.relative_to(_ROOT))] = count
    assert found == _SERVER_ATTRIBUTES, "a production server-list read needs review"
