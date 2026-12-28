"""Does a session narrowed for a private routine run really keep only that run's tools?

Creates two agents, an environment and three sessions, and removes them. Sends no message, so
no model runs. Needs DAIMON_TEST_ANTHROPIC_API_KEY.
Run: uv run python probes/manual/anthropic_private_tools.py

`gate_session_snapshot` sends the update, with the arguments the `gate()` of
`daimon.core.turn.unattended.dm_session_authority` gives it for a private run; only the
database and the tenant are left out, so there are no agent rules to read. As in a run, the
session is created with its agent's wider set and narrowed by an update: first right after it
was created, then again after it was given the wider set back.

The facts are what the API reports for the session. Whether a model can still call a tool that
is off is not asked: that needs a model turn, and a model that makes no call proves nothing.

A second agent also has a custom tool, asked apart so that its answer leaves the others alone.
The gate reviews the custom tool's reported `permission_policy`, then removes the tool from
the unattended session. A refusal by the gate or the API is recorded as the fact.

Every expected fact is observed: seen in a live call on 2026-12-27.
"""

import sys
import uuid
from pathlib import Path
from typing import NoReturn

import httpx
import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsSession
from daimon.core.private_job import PRIVATE_DAIMON_TOOLS, private_tools
from daimon.core.session_ports_compat import retrieve_session_record, session_scope
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolSafetyPolicy
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.unattended import gate_session_snapshot
from daimon.core.turn.unattended_capabilities import (
    SessionToolConfig,
    constrain_capabilities,
    restore_capabilities,
)
from daimon.testing.anthropic_ledger import recording_client

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import compare, key
from ask_anthropic import asked, status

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
) -> tuple[dict[str, object], bool | None]:
    """Narrow the session as a private run's gate does. What it shows then, or who refused, and
    whether the gate before the next send would have to update it again."""
    wide = await retrieve_session_record(client, session_id, scope=SCOPE)
    limits = private_tools(builtins=builtins)
    try:
        answered = await status(
            gate_session_snapshot(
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
        )
        if answered != 200:
            return {"the API answers the update": answered}, None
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
    except AdmissionDenied as refused:
        return {"the gate refuses": str(refused)}, None
    return _shown(narrowed), again.changed


async def _make_agent(client: AsyncAnthropic, name: str, tools: list[dict[str, object]]) -> str:
    made = await client.beta.agents.create(
        name=name,
        model={"id": "claude-haiku-4-5"},
        tools=tools,  # pyright: ignore[reportArgumentType]
        mcp_servers=SERVERS,  # pyright: ignore[reportArgumentType]
    )
    return made.id


async def look(
    api_key: str, transport: httpx.AsyncBaseTransport | None = None
) -> dict[str, object]:
    async with recording_client(api_key, transport=transport) as client:
        name = f"contract-test-{uuid.uuid4().hex[:8]}"
        sessions = client.beta.sessions
        agent = await _make_agent(client, name, TOOLS)
        place = await client.beta.environments.create(name=name, config={"type": "cloud"})
        seen: dict[str, object] = {}
        for builtins, kind in ((False, "without built-ins"), (True, "with read-only built-ins")):
            made = await sessions.create(agent=agent, environment_id=place.id)
            wide = await retrieve_session_record(client, made.id, scope=SCOPE)
            first, first_again = await _narrow(client, made.id, builtins=builtins)
            widened = await status(
                restore_capabilities(client, wide, SessionToolConfig.of(wide), scope=SCOPE)
            )
            restored = await retrieve_session_record(client, made.id, scope=SCOPE)
            later, later_again = await _narrow(client, made.id, builtins=builtins)
            seen |= {
                f"{kind}: before": _shown(wide),
                f"{kind}: narrowed when new": first,
                f"{kind}: given the wider set back": widened == 200
                and _shown(restored) == _shown(wide),
                f"{kind}: narrowed after it had the wider set": later,
                f"{kind}: the next send updates it again": [first_again, later_again],
            }
        kept = await client.beta.agents.retrieve(agent)
        seen["the agent keeps its own servers"] = sorted(s.name for s in kept.mcp_servers)

        with_custom = await _make_agent(client, f"{name}-custom", [*TOOLS, CUSTOM])
        made = await sessions.create(agent=with_custom, environment_id=place.id)
        wide = await retrieve_session_record(client, made.id, scope=SCOPE)
        custom = [tool for tool in SessionToolConfig.of(wide).tools if tool["type"] == "custom"]
        seen["a custom tool is reported with"] = [sorted(tool) for tool in custom]
        seen["with a custom tool: narrowed when new"], _ = await _narrow(
            client, made.id, builtins=False
        )
        widened = await status(
            restore_capabilities(client, wide, SessionToolConfig.of(wide), scope=SCOPE)
        )
        restored = await retrieve_session_record(client, made.id, scope=SCOPE)
        seen["with a custom tool: given the wider set back"] = widened == 200 and (
            SessionToolConfig.of(restored) == SessionToolConfig.of(wide)
        )
        return seen


def run(api_key: str, transport: httpx.AsyncBaseTransport | None = None) -> NoReturn:
    compare(__file__, asked(look(api_key, transport)))


if __name__ == "__main__":
    # Standard output holds the facts alone.
    structlog.configure(logger_factory=structlog.PrintLoggerFactory(sys.stderr))
    run(key("DAIMON_TEST_ANTHROPIC_API_KEY"))
