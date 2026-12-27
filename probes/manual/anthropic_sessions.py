"""Is an archived session listed, and can it be deleted?

Creates an agent, an environment and a session, and removes them. Needs
DAIMON_TEST_ANTHROPIC_API_KEY.
Run: uv run python probes/manual/anthropic_sessions.py

The expected facts were seen in live calls made by hand on 2026-12-25. This
file has been checked against a stand-in only.
"""

import sys
import uuid
from pathlib import Path
from typing import NoReturn

import httpx
from daimon.testing.anthropic_ledger import recording_client

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import compare, key
from ask_anthropic import asked, status


async def look(
    api_key: str, transport: httpx.AsyncBaseTransport | None = None
) -> dict[str, object]:
    async with recording_client(api_key, transport=transport) as client:
        name = f"contract-test-{uuid.uuid4().hex[:8]}"
        agents, environments = client.beta.agents, client.beta.environments
        sessions = client.beta.sessions
        agent = await agents.create(name=name, model={"id": "claude-haiku-4-5"})
        place = await environments.create(name=name, config={"type": "cloud"})
        made = await sessions.create(agent=agent.id, environment_id=place.id)
        await sessions.archive(made.id)
        by_default = [each.id async for each in sessions.list(agent_id=agent.id)]
        every = sessions.list(agent_id=agent.id, include_archived=True)
        with_archived = [each.id async for each in every]
        deleted = await sessions.delete(made.id)
        return {
            "an archived session is listed": {
                "by default": made.id in by_default,
                "with include_archived": made.id in with_archived,
            },
            "deleting an archived session answers": deleted.type,
            "reading a deleted session answers": await status(sessions.retrieve(made.id)),
            "a page of 101 answers": await status(sessions.list(limit=101)),
        }


def run(api_key: str, transport: httpx.AsyncBaseTransport | None = None) -> NoReturn:
    compare(__file__, asked(look(api_key, transport)))


if __name__ == "__main__":
    run(key("DAIMON_TEST_ANTHROPIC_API_KEY"))
