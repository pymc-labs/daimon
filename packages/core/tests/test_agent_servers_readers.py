"""Who may read the servers of an agent's definition.

A connection of the person an agent works for is not in its definition, so a reader that means
"what this agent can reach" asks `agent_servers.usable_by`. The rest are listed here with the
reason the definition alone is right for them.
"""

from __future__ import annotations

import ast
from pathlib import Path

PACKAGES = Path(__file__).resolve().parents[2]
CORE = "core/daimon/core/"
MCP = "adapters/mcp/daimon/adapters/mcp/"
WEB = "adapters/web/daimon/adapters/web/"

ALLOWED: dict[str, tuple[str, ...]] = {
    "the one reader": (CORE + "agent_servers.py",),
    "edits, copies or syncs the definition itself": (
        *(
            CORE + f"{name}.py"
            for name in [
                "agent_changes",
                "agent_convert",
                "agent_editing",
                "agent_fork",
                "agent_record_facts",
                "agent_view",
                "config",
                "connections/definitions",
                "connections/move",
                "defaults/owned",
                "defaults/reconcile_agents",
                "defaults/spec_merge",
                "mcp_oauth/handshake",
                "mux_compat",
                "neutral_resources",
                "specs",
            ]
        ),
        MCP + "tools/agents.py",
        WEB + "agents.py",
        WEB + "nodes/data_server.py",
    ),
    "builds, checks or updates a session, which carries the definition's servers": (
        *(
            CORE + f"{name}.py"
            for name in [
                "channel_backend",
                "connector_relay",
                "continuity/watch_turn",
                "evals/runner/tools",
                "headless_runner",
                "mcp_personal_servers",
                "session_preparation_stages",
                "session_snapshot",
                "session_update_ops",
                "sessions",
                "skill_loading",
                "turn/admission",
                "turn/gemini_deployment",
                "turn/openai_deployment",
                "turn/run",
                "turn/runtime_manifest",
                "turn/selfhosted_deployment",
                "turn/template_mcp",
                "turn/unattended",
                "turn/unattended_capabilities",
            ]
        ),
        MCP + "tools/_session_gate.py",
        MCP + "tools/agent_chat.py",
        "adapters/cli/daimon/adapters/cli/commands/sessions.py",
        "adapters/cli/daimon/adapters/cli/run/command.py",
    ),
    "looks for Daimon's own or the operator's servers, which stay in the definition": (
        *(
            CORE + f"{name}.py"
            for name in [
                "door_comparison",
                "door_registration",
                "door_routine",
                "door_selection",
                "relay_scope",
                "signed_evidence",
            ]
        ),
        MCP + "tools/task_continuity.py",
        "adapters/cli/daimon/adapters/cli/commands/agents.py",
        "adapters/cli/daimon/adapters/cli/commands/mcp_signed_pairs.py",
        *(
            f"adapters/cli/daimon/adapters/cli/commands/cutover/{name}.py"
            for name in ("swap", "swap_apply", "swap_report", "swap_spaces")
        ),
    ),
    "the servers a space or a personal agent's spec declares, not an agent's": (
        CORE + "connections/access.py",
        CORE + "personal_access.py",
        CORE + "place_decision.py",
        CORE + "spaces.py",
        "adapters/cli/daimon/adapters/cli/commands/spaces.py",
    ),
    "the servers an operator's sign-in client is for": (CORE + "mcp_oauth/connector_tokens.py",),
    "the recorded servers of an eval case": (MCP + "eval_mcp.py",),
    "`AgentDetails.mcp_servers`, which shows the definition alone": (
        CORE + "here_card.py",
        "adapters/discord/daimon/adapters/discord/agent_setup/details_view.py",
        "adapters/slack/daimon/adapters/slack/agent_setup/panel_views.py",
        "adapters/teams/daimon/adapters/teams/setup_card.py",
    ),
    "reads the definition first, then the connections": (
        CORE + "turn/mcp_context.py",
        CORE + "workflows/tool_client.py",
        MCP + "tools/skill_uploads.py",
        MCP + "watch_polling.py",
    ),
    "bounds a contained grant by the prepared target and current local definition": (
        CORE + "contained_run.py",
        CORE + "stores/contained_run.py",
    ),
}


def _readers() -> set[str]:
    found: set[str] = set()
    for path in PACKAGES.rglob("daimon/**/*.py"):
        name = path.relative_to(PACKAGES).as_posix()
        if "/tests/" in name or name.startswith("testing/"):
            continue
        source = path.read_text()
        if "mcp_servers" in source and any(
            isinstance(node, ast.Attribute)
            and node.attr == "mcp_servers"
            and isinstance(node.ctx, ast.Load)
            for node in ast.walk(ast.parse(source))
        ):
            found.add(name)
    return found


def test_a_definitions_servers_are_read_alone_only_where_that_is_meant() -> None:
    listed = [name for names in ALLOWED.values() for name in names]
    readers = _readers()
    assert len(listed) == len(set(listed)), "each reader has one reason"
    assert not (new := readers - set(listed)), (
        f"{sorted(new)} read an agent's definition servers. A connection of its person is "
        "not there: use `agent_servers.usable_by`, or list the file with its reason."
    )
    assert not (gone := set(listed) - readers), f"no longer readers, drop them: {sorted(gone)}"
