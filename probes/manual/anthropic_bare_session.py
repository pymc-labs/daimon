"""Does a session take an agent with its prompt, skills, servers and web tools replaced?

Creates an agent, an environment and a session, and removes them. Sends no message, so no
model runs. Needs DAIMON_TEST_ANTHROPIC_API_KEY.
Run: uv run python probes/manual/anthropic_bare_session.py

A temporary helper's session is its asking agent with these overrides: empty lists must take
the agent's skills and servers away, not leave them as they are.

The expected facts are documented (the create call's own reference), not observed yet.
"""

import sys
import uuid
from pathlib import Path
from typing import NoReturn

import httpx
from daimon.core.temporary_helpers import TEMPORARY_PROMPT, WEB_TOOLS
from daimon.testing.anthropic_ledger import recording_client

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import compare, key
from ask_anthropic import asked

# A placeholder: no turn runs, so the server is never called.
SERVER = {"type": "url", "name": "attached", "url": "https://example.org/mcp"}


async def look(
    api_key: str, transport: httpx.AsyncBaseTransport | None = None
) -> dict[str, object]:
    async with recording_client(api_key, transport=transport) as client:
        name = f"contract-test-{uuid.uuid4().hex[:8]}"
        agent = await client.beta.agents.create(
            name=name,
            model={"id": "claude-haiku-4-5"},
            system="contract test",
            skills=[{"type": "anthropic", "skill_id": "pdf"}],
            mcp_servers=[SERVER],  # pyright: ignore[reportArgumentType]
            tools=[
                {"type": "agent_toolset_20260401"},
                {"type": "mcp_toolset", "mcp_server_name": SERVER["name"]},
            ],
        )
        place = await client.beta.environments.create(name=name, config={"type": "cloud"})
        off = [{"name": tool, "enabled": False} for tool in WEB_TOOLS]
        made = await client.beta.sessions.create(
            agent={
                "type": "agent_with_overrides",
                "id": agent.id,
                "system": TEMPORARY_PROMPT,
                "skills": [],
                "mcp_servers": [],
                "tools": [{"type": "agent_toolset_20260401", "configs": off}],  # pyright: ignore[reportArgumentType]
            },
            environment_id=place.id,
        )
        runs = (await client.beta.sessions.retrieve(made.id)).agent
        kept = await client.beta.agents.retrieve(agent.id)
        return {
            "the session runs the replaced prompt": runs.system == TEMPORARY_PROMPT,
            "the session's skills": len(runs.skills),
            "the session's servers": len(runs.mcp_servers),
            "the session's toolsets": [tool.type for tool in runs.tools],
            "the session's tools that are off": sorted(
                config.name
                for tool in runs.tools
                if tool.type == "agent_toolset_20260401"
                for config in tool.configs
                if not config.enabled
            ),
            "the agent keeps its skill and server": [len(kept.skills), len(kept.mcp_servers)],
        }


def run(api_key: str, transport: httpx.AsyncBaseTransport | None = None) -> NoReturn:
    compare(__file__, asked(look(api_key, transport)))


if __name__ == "__main__":
    run(key("DAIMON_TEST_ANTHROPIC_API_KEY"))
