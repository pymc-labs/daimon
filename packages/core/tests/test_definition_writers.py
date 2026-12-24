"""Every writer of an agent's definition asks one rule which servers it may hold."""

from __future__ import annotations

import ast
from pathlib import Path

from daimon.core.mcp_connection_names import DOOR_CONNECTION_REFUSAL, definition_refusal
from daimon.testing.shared_helpers import door_settings

PACKAGES = Path(__file__).resolve().parents[2]
CORE = "core/daimon/core/"
CLI = "adapters/cli/daimon/adapters/cli/commands/"

WRITES = {"create_agent", "update_agent", "create_owned_agent", "create_owned_record"}
SEAMS = {"daimon.core.mux_compat", "daimon.core.defaults.owned"}

ASKS = {
    CORE + "agent_editing.py",
    CORE + "agent_fork.py",
    CORE + "connections/definitions.py",
    CORE + "defaults/owned.py",
    CORE + "defaults/reconcile_agents.py",
}
OTHERS: dict[str, tuple[str, ...]] = {
    "moves the agent as it is, with its rows, so what is not moved yet keeps working": (
        CORE + "agent_convert.py",
        CLI + "cutover/swap_apply.py",
    ),
    "adds no server": (
        CORE + "defaults/preflight.py",
        CORE + "defaults/rename_agents.py",
        CORE + "mcp_attach.py",
        CORE + "reader_agent.py",
        CORE + "server_skills/anthropic.py",
        CORE + "skill_sync/orchestrator.py",
        CORE + "skills/add.py",
        CORE + "skills/attachments.py",
        "adapters/discord/daimon/adapters/discord/credential_modals.py",
        "adapters/mcp/daimon/adapters/mcp/tools/agent_removal.py",
        "adapters/mcp/daimon/adapters/mcp/tools/skills.py",
        "adapters/slack/daimon/adapters/slack/credential_submissions.py",
        "adapters/teams/daimon/adapters/teams/credential_repos.py",
    ),
    "makes an evaluation's own short-lived agents": (CORE + "evals/runner/turns.py",),
}


def test_a_module_that_writes_agents_asks_the_rule_or_says_why_not() -> None:
    writers: dict[str, set[str]] = {}
    for path in PACKAGES.rglob("*.py"):
        name = path.relative_to(PACKAGES).as_posix()
        if "/tests/" in name or name.startswith("testing/"):
            continue
        imported = {
            (node.module, alias.name)
            for node in ast.walk(ast.parse(path.read_text()))
            if isinstance(node, ast.ImportFrom)
            for alias in node.names
        }
        if any(module in SEAMS and each in WRITES for module, each in imported):
            writers[name] = {each for _, each in imported}
    listed = ASKS | {name for names in OTHERS.values() for name in names}
    assert set(writers) == listed
    for name in ASKS:
        assert writers[name] & {"definition_refusal", "definition_may_hold"}, name


def test_refusal_is_about_new_servers_and_names_the_connection_instead() -> None:
    settings = door_settings("ledger")
    docs = ("docs", "https://docs.example.com/mcp")
    assert definition_refusal([docs], [docs], settings) is None, "one it holds stays until moved"
    assert definition_refusal([], [("github", "https://api.githubcopilot.com/mcp")], None) is None
    ledger = ("ledger", "https://daimon.example.com/mcp-identity/ledger")
    assert definition_refusal([], [ledger], settings) == DOOR_CONNECTION_REFUSAL
    for changed in ([docs], [("docs", "https://other.example.com/mcp")]):
        refusal = definition_refusal([("docs", "https://old.example.com/mcp")], changed, settings)
        assert refusal is not None
        assert "docs" in refusal and "Add it as a connection" in refusal
