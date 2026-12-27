"""Does a session narrowed for a private routine run really keep only that run's tools?

Creates an agent, an environment and two sessions, and removes them. Sends no message, so no
model runs. Needs DAIMON_TEST_ANTHROPIC_API_KEY.
Run: uv run python probes/manual/anthropic_private_tools.py

`gate_session_snapshot` sends the update, with the arguments the `gate()` of
`daimon.core.turn.unattended.dm_session_authority` gives it for a private run; only the
database and the tenant are left out, so there are no agent rules to read. As in a run, the
session is created with its agent's wider set and narrowed by an update: first right after it
was created, then again after it was given the wider set back.

The facts are what the API reports for the session. Whether a model can still call a tool that
is off is not asked: that needs a model turn, and a model that makes no call proves nothing.

The expected facts are documented or follow from the update that is sent. None has been seen
in a live call yet: this file has been checked against a stand-in only.
"""

import sys
import uuid
from pathlib import Path
from typing import NoReturn

import httpx
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsSession
from daimon.core.private_job import PRIVATE_DAIMON_TOOLS, private_tools
from daimon.core.session_ports_compat import retrieve_session_record, session_scope
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolSafetyPolicy
from daimon.core.turn.unattended import gate_session_snapshot
from daimon.core.turn.unattended_capabilities import (
    SessionToolConfig,
    constrain_capabilities,
    restore_capabilities,
)
from daimon.testing.anthropic_ledger import recording_client

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import compare, key
from ask_anthropic import asked

# Placeholders: no turn runs, so no tool on either is ever called.
DAIMON_URL = "https://example.com/mcp"
ATTACHED = "attached"
SERVERS: list[dict[str, str]] = [
    {"type": "url", "name": DAIMON_SERVER_NAME, "url": DAIMON_URL},
    {"type": "url", "name": ATTACHED, "url": "https://example.org/mcp"},
]
CUSTOM: dict[str, object] = {
    "type": "custom",
    "name": "a_custom_tool",
    "description": "Never called.",
    "input_schema": {"type": "object", "properties": {}},
}
TOOLS: list[dict[str, object]] = [
    {"type": "agent_toolset_20260401"},
    *({"type": "mcp_toolset", "mcp_server_name": server["name"]} for server in SERVERS),
    CUSTOM,
]
POLICY = ToolSafetyPolicy(enabled=True)
SCOPE = session_scope(tenant_id=None, account_id=None, call_site="private-tools-probe")


def _shown(session: BetaManagedAgentsSession) -> dict[str, object]:
    """What the API reports the session may use: per toolset, its default, the names on beside
    it, and whether every call to it asks first."""
    tools: dict[str, object] = {}
    for tool in SessionToolConfig.of(session).tools:
        name = tool.get("mcp_server_name") or tool.get("name") or "built-ins"
        if tool["type"] == "custom":
            tools[name] = "custom"
            continue
        default = tool["default_config"]
        configs = [config for config in tool["configs"] if config["enabled"]]
        on = {config["name"] for config in configs}
        tools[name] = {
            "others on": default["enabled"],
            "asks": all(
                each["permission_policy"]["type"] == "always_ask" for each in [default, *configs]
            ),
            "on by name": sorted(on)
            if name != DAIMON_SERVER_NAME or default["enabled"]
            # Compared with the code's list, which may grow without changing this answer.
            else {
                "missing": sorted(PRIVATE_DAIMON_TOOLS - on),
                "unlisted": sorted(on - PRIVATE_DAIMON_TOOLS),
            },
        }
    return {"tools": tools, "servers": sorted(server.name for server in session.agent.mcp_servers)}


async def _narrow(
    client: AsyncAnthropic, session_id: str, *, builtins: bool
) -> tuple[dict[str, object], bool]:
    """Narrow the session as a private run's gate does. What it shows then, and whether the
    gate before the next send would have to update it again."""
    wide = await retrieve_session_record(client, session_id, scope=SCOPE)
    limits = private_tools(builtins=builtins)
    await gate_session_snapshot(
        client,
        wide,
        POLICY,
        scope=SCOPE,
        public_url=DAIMON_URL,
        session_factory=None,
        tenant_id=None,
        entry_point="routine",
        routine_sandbox_tools=builtins,
        step_tools=limits,
        reads_windows=True,
    )
    narrowed = await retrieve_session_record(client, session_id, scope=SCOPE)
    again = await constrain_capabilities(
        narrowed,
        POLICY,
        public_url=DAIMON_URL,
        session_factory=None,
        tenant_id=None,
        allow_skills=True,
        step_tools=limits,
        reads_windows=True,
    )
    return _shown(narrowed), again.changed


async def look(
    api_key: str, transport: httpx.AsyncBaseTransport | None = None
) -> dict[str, object]:
    async with recording_client(api_key, transport=transport) as client:
        name = f"contract-test-{uuid.uuid4().hex[:8]}"
        agent = await client.beta.agents.create(
            name=name,
            model={"id": "claude-haiku-4-5"},
            tools=TOOLS,  # pyright: ignore[reportArgumentType]
            mcp_servers=SERVERS,  # pyright: ignore[reportArgumentType]
        )
        place = await client.beta.environments.create(name=name, config={"type": "cloud"})
        seen: dict[str, object] = {}
        for builtins, kind in ((False, "without built-ins"), (True, "with read-only built-ins")):
            made = await client.beta.sessions.create(agent=agent.id, environment_id=place.id)
            wide = await retrieve_session_record(client, made.id, scope=SCOPE)
            first, first_again = await _narrow(client, made.id, builtins=builtins)
            await restore_capabilities(client, wide, SessionToolConfig.of(wide), scope=SCOPE)
            restored = await retrieve_session_record(client, made.id, scope=SCOPE)
            later, later_again = await _narrow(client, made.id, builtins=builtins)
            seen |= {
                f"{kind}: before": _shown(wide),
                f"{kind}: narrowed when new": first,
                f"{kind}: given the wider set back": _shown(restored) == _shown(wide),
                f"{kind}: narrowed after it had the wider set": later,
                f"{kind}: the next send updates it again": [first_again, later_again],
            }
        kept = await client.beta.agents.retrieve(agent.id)
        seen["the agent keeps its own servers"] = sorted(s.name for s in kept.mcp_servers)
        return seen


def run(api_key: str, transport: httpx.AsyncBaseTransport | None = None) -> NoReturn:
    compare(__file__, asked(look(api_key, transport)))


if __name__ == "__main__":
    run(key("DAIMON_TEST_ANTHROPIC_API_KEY"))
