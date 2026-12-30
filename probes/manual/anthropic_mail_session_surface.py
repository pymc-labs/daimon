"""Does Managed Agents accept a session override with only two mail tools?

Run with DAIMON_TEST_ANTHROPIC_API_KEY set:
    uv run python probes/manual/anthropic_mail_session_surface.py

The server URL and tool names are synthetic. This probe creates an agent,
cloud environment and session, checks the returned shape, and archives or
deletes all three. No mail is sent.
"""

from __future__ import annotations

import asyncio
import os
import uuid

from anthropic import AsyncAnthropic


async def look() -> None:
    name = f"mail-surface-probe-{uuid.uuid4().hex[:8]}"
    async with AsyncAnthropic(api_key=os.environ["DAIMON_TEST_ANTHROPIC_API_KEY"]) as client:
        agent_id = environment_id = session_id = None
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
            session_id = session.id
            found = await client.beta.sessions.retrieve(session_id)
            assert [server.name for server in found.agent.mcp_servers] == ["daimon-mcp"]
            assert found.agent.skills == []
            offered_tools = [
                tool.model_dump(mode="json").get("mcp_server_name") for tool in found.agent.tools
            ]
            assert offered_tools == ["daimon-mcp"]
            print("Session override accepted; only the mail server was returned.")
        finally:
            if session_id is not None:
                await client.beta.sessions.archive(session_id)
                await client.beta.sessions.delete(session_id)
            if environment_id is not None:
                await client.beta.environments.archive(environment_id)
                await client.beta.environments.delete(environment_id)
            if agent_id is not None:
                await client.beta.agents.archive(agent_id)


if __name__ == "__main__":
    asyncio.run(look())
