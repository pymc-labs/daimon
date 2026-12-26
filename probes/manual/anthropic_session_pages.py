"""Which cursors does each page of the session list carry?

Creates an agent, an environment and three sessions, and removes them. Needs
DAIMON_TEST_ANTHROPIC_API_KEY.
Run: uv run python probes/manual/anthropic_session_pages.py

The expected facts were seen in live reads made by hand on 2026-12-26, of sessions
that already existed. This file has been checked against a stand-in only.
"""

import json
import sys
import uuid
from pathlib import Path
from typing import NoReturn

import httpx
from anthropic import AsyncAnthropic
from daimon.testing.anthropic_ledger import recording_client

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import compare, key
from ask_anthropic import asked


async def _page(client: AsyncAnthropic, agent_id: str, limit: int, page: str | None) -> dict:
    """The body as sent: the SDK's own page type reads an absent cursor and a null one alike."""
    sent = {"agent_id": agent_id, "limit": limit, **({"page": page} if page else {})}
    raw = await client.beta.sessions.with_raw_response.list(**sent)
    return json.loads(raw.content)


async def look(
    api_key: str, transport: httpx.AsyncBaseTransport | None = None
) -> dict[str, object]:
    async with recording_client(api_key, transport=transport) as client:
        name = f"contract-test-{uuid.uuid4().hex[:8]}"
        agent = await client.beta.agents.create(name=name, model={"id": "claude-haiku-4-5"})
        place = await client.beta.environments.create(name=name, config={"type": "cloud"})
        for _ in range(3):
            await client.beta.sessions.create(agent=agent.id, environment_id=place.id)
        first = await _page(client, agent.id, 1, None)
        middle = await _page(client, agent.id, 1, first.get("next_page"))
        last = await _page(client, agent.id, 1, middle.get("next_page"))
        only = await _page(client, agent.id, 3, None)
        return {
            f"keys of {which}": sorted(body)
            for which, body in (
                ("the first page", first),
                ("a middle page", middle),
                ("a full last page", last),
                ("a full only page", only),
            )
        }


def run(api_key: str, transport: httpx.AsyncBaseTransport | None = None) -> NoReturn:
    compare(__file__, asked(look(api_key, transport)))


if __name__ == "__main__":
    run(key("DAIMON_TEST_ANTHROPIC_API_KEY"))
