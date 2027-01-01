"""Does Managed Agents hold a contained workflow step's session to what Daimon sends?

Closed: a session override with only two mail tools. Lookup: a session without its
agent's skill, then the update that leaves it `web_fetch` and `web_search` of the
agent's built-in tools; it prints what the provider returns as one JSON line.

Run with DAIMON_TEST_ANTHROPIC_API_KEY set:
    uv run python probes/manual/anthropic_mail_session_surface.py

The server URL and tool names are synthetic. This probe creates an agent, a
cloud environment and two sessions, checks the returned shapes, and archives or
deletes them all. No message is sent, so no model runs.

It also runs piped to `python -` with lines that set the key put before this text,
so it has no `from __future__` import, which must come first in a file.
"""

import asyncio
import json
import os
import uuid
from typing import Any, Final

from anthropic import AsyncAnthropic

BUILTINS: Final = "agent_toolset_20260401"
ALLOW: Any = {"type": "always_allow"}
ASK: Any = {"type": "always_ask"}
DAIMON: Any = {"type": "url", "name": "daimon-mcp", "url": "https://example.invalid/mcp"}
OTHER: Any = {"type": "url", "name": "other", "url": "https://example.invalid/other"}


async def look_up(
    client: AsyncAnthropic, agent_id: str, environment_id: str, made: list[str]
) -> None:
    """A declared lookup step's session: as `create_session` opens it, then the update
    `constrain_capabilities` sends. Left out: the vaults, which hold credentials, and all but
    one of the many per-tool settings on Daimon's server at creation, which the update
    replaces."""
    session = await client.beta.sessions.create(
        agent={
            "type": "agent_with_overrides",
            "id": agent_id,
            "skills": [],
            "mcp_servers": [DAIMON, OTHER],
            "tools": [
                {
                    "type": BUILTINS,
                    "configs": [],
                    "default_config": {"enabled": True, "permission_policy": ALLOW},
                },
                {
                    "type": "mcp_toolset",
                    "mcp_server_name": "daimon-mcp",
                    "configs": [
                        {"name": "change_connection", "enabled": True, "permission_policy": ASK}
                    ],
                    "default_config": {"enabled": True, "permission_policy": ALLOW},
                },
                {
                    "type": "mcp_toolset",
                    "mcp_server_name": "other",
                    "configs": [],
                    "default_config": {"enabled": True, "permission_policy": ALLOW},
                },
            ],
        },
        environment_id=environment_id,
        metadata={
            "daimon_workflow_run": str(uuid.uuid4()),
            "daimon_workflow_step": str(uuid.uuid4()),
        },
    )
    made.append(session.id)
    await client.beta.sessions.update(
        session.id,
        agent={
            "mcp_servers": [DAIMON],
            "tools": [
                {
                    "type": BUILTINS,
                    "configs": [
                        {"name": name, "enabled": True, "permission_policy": ALLOW}
                        for name in ("web_fetch", "web_search")
                    ],
                    "default_config": {"enabled": False, "permission_policy": ALLOW},
                },
                {
                    "type": "mcp_toolset",
                    "mcp_server_name": "daimon-mcp",
                    "configs": [
                        {"name": name, "enabled": True, "permission_policy": ASK}
                        for name in ("lead_intake_research_subject", "lead_intake_set_research")
                    ],
                    "default_config": {"enabled": False, "permission_policy": ASK},
                },
            ],
        },
    )
    found = (await client.beta.sessions.retrieve(session.id)).agent
    tools = [tool.model_dump(mode="json") for tool in found.tools]
    built_in = [tool for tool in tools if tool["type"] == BUILTINS]
    # Skills by name: a skill an organization uploaded would show an id.
    skills = [s.skill_id if s.type == "anthropic" else "custom" for s in found.skills]
    enabled = sorted(c["name"] for tool in built_in for c in tool["configs"] if c["enabled"])
    rest_on = any(tool["default_config"]["enabled"] for tool in built_in)
    print(
        json.dumps(
            {
                "lookup_skills": skills,
                "lookup_enabled_builtins": enabled,
                "lookup_other_builtins_on": rest_on,
                "lookup_servers": [server.name for server in found.mcp_servers],
            }
        )
    )
    assert skills == []
    assert enabled == ["web_fetch", "web_search"]
    assert not rest_on
    assert [server.name for server in found.mcp_servers] == ["daimon-mcp"]


async def look() -> None:
    name = f"mail-surface-probe-{uuid.uuid4().hex[:8]}"
    async with AsyncAnthropic(api_key=os.environ["DAIMON_TEST_ANTHROPIC_API_KEY"]) as client:
        agent_id = environment_id = None
        session_ids: list[str] = []
        try:
            agent = await client.beta.agents.create(
                name=name,
                model={"id": "claude-haiku-4-5"},
                mcp_servers=[
                    {"type": "url", "name": "daimon-mcp", "url": "https://example.invalid/mcp"},
                    {"type": "url", "name": "other", "url": "https://example.invalid/other"},
                ],
                tools=[
                    {
                        "type": "agent_toolset_20260401",
                        "configs": [],
                        "default_config": {
                            "enabled": True,
                            "permission_policy": {"type": "always_allow"},
                        },
                    },
                    {"type": "mcp_toolset", "mcp_server_name": "daimon-mcp"},
                    {"type": "mcp_toolset", "mcp_server_name": "other"},
                ],
                skills=[{"type": "anthropic", "skill_id": "xlsx", "version": "latest"}],
            )
            agent_id = agent.id
            environment = await client.beta.environments.create(name=name, config={"type": "cloud"})
            environment_id = environment.id
            session = await client.beta.sessions.create(
                agent={
                    "type": "agent_with_overrides",
                    "id": agent_id,
                    "skills": [],
                    "mcp_servers": [
                        {"type": "url", "name": "daimon-mcp", "url": "https://example.invalid/mcp"}
                    ],
                    "tools": [
                        {
                            "type": "mcp_toolset",
                            "mcp_server_name": "daimon-mcp",
                            "default_config": {
                                "enabled": False,
                                "permission_policy": {"type": "always_allow"},
                            },
                            "configs": [
                                {
                                    "name": tool,
                                    "enabled": True,
                                    "permission_policy": {"type": "always_allow"},
                                }
                                for tool in ("lead_intake_decide", "lead_intake_read_source")
                            ],
                        }
                    ],
                },
                environment_id=environment_id,
            )
            session_ids.append(session.id)
            found = await client.beta.sessions.retrieve(session.id)
            assert [server.name for server in found.agent.mcp_servers] == ["daimon-mcp"]
            assert found.agent.skills == []
            offered_tools = [
                tool.model_dump(mode="json").get("mcp_server_name") for tool in found.agent.tools
            ]
            assert offered_tools == ["daimon-mcp"]
            print("Session override accepted; only the mail server was returned.")
            await look_up(client, agent_id, environment_id, session_ids)
        finally:
            for session_id in session_ids:
                await client.beta.sessions.archive(session_id)
                await client.beta.sessions.delete(session_id)
            if environment_id is not None:
                await client.beta.environments.archive(environment_id)
                await client.beta.environments.delete(environment_id)
            if agent_id is not None:
                await client.beta.agents.archive(agent_id)


if __name__ == "__main__":
    asyncio.run(look())
