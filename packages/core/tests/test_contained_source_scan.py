"""A contained decision cannot own a second reader of live connection policy."""

from __future__ import annotations

import ast
import uuid
from pathlib import Path
from typing import cast

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.contained_access import decide_contained
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.stores.domain import Role

_CORE = Path(__file__).parents[1] / "daimon/core"
_CONTAINED = (
    _CORE / "contained_run.py",
    _CORE / "stores/contained_run.py",
    Path(__file__).parents[2] / "adapters/mcp/daimon/adapters/mcp/contained_access.py",
)
# These rows belong to the live connection, approval, share, and rule readers.
_LIVE_TABLES = frozenset(
    {
        "Connection",
        "ConnectionApproval",
        "ConnectionConsent",
        "ConnectionShare",
        "ConnectionTool",
        "AgentToolRuleRecord",
    }
)
_SECOND_READERS = frozenset(
    {"connector_allows", "consent_for_server", "connection_for_server", "list_connections"}
)


def test_contained_modules_do_not_query_live_policy_tables() -> None:
    for path in _CONTAINED:
        tree = ast.parse(path.read_text())
        imported = {
            alias.asname or alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.module == "daimon.core._models"
            for alias in node.names
            if alias.name in _LIVE_TABLES
        }
        used = {
            node.id
            for node in ast.walk(tree)
            if isinstance(node, ast.Name) and node.id in _LIVE_TABLES | _SECOND_READERS
        }
        assert not imported and not used, (path, sorted(imported | used))


async def test_ordinary_credential_never_builds_a_contained_turn() -> None:
    identity = AuthIdentity(account_id=uuid.uuid4(), tenant_id=uuid.uuid4(), role=Role.USER)
    # A runtime without a session or provider is sufficient: the ordinary branch touches neither.
    assert await decide_contained(cast(McpRuntime, object()), identity) is None
