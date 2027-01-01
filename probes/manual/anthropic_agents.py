"""Does a Managed Agents agent still go through create, read, update, list and archive?

Creates one agent and archives it. Needs DAIMON_TEST_ANTHROPIC_API_KEY.
Run: uv run python probes/manual/anthropic_agents.py

The expected facts come from the former live contract assertions. They have
been checked against a stand-in for this probe. The three metadata facts were
observed live on 31 December 2026: an update patches metadata.
"""

import sys
import uuid
from pathlib import Path
from typing import NoReturn

import httpx
from daimon.testing.anthropic_ledger import recording_client

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import compare, key
from ask_anthropic import asked


async def look(
    api_key: str, transport: httpx.AsyncBaseTransport | None = None
) -> dict[str, object]:
    async with recording_client(api_key, transport=transport) as client:
        agents = client.beta.agents
        name = f"contract-test-agent-{uuid.uuid4().hex[:8]}"
        made = await agents.create(
            name=name,
            model={"id": "claude-haiku-4-5"},
            system="contract test",
            metadata={"probe_a": "1", "probe_b": "2"},
        )
        read = await agents.retrieve(made.id)
        updated = await agents.update(made.id, version=made.version, system="updated")
        one_key = await agents.update(made.id, version=updated.version, metadata={"probe_a": "3"})
        a_null = await agents.update(made.id, version=one_key.version, metadata={"probe_b": None})
        listed = [agent.id async for agent in agents.list()]
        await agents.archive(made.id)
        after = [agent.id async for agent in agents.list()]
        return {
            "id starts with agent_": made.id.startswith("agent_"),
            "retrieved id matches": read.id == made.id,
            "name round-trips": made.name == read.name == name,
            "version is an integer": isinstance(made.version, int),
            "update keeps the new system": updated.system == "updated",
            "update raises the version": updated.version > made.version,
            "update without metadata keeps it": updated.metadata
            == {"probe_a": "1", "probe_b": "2"},
            "update with one metadata key keeps the others": one_key.metadata
            == {"probe_a": "3", "probe_b": "2"},
            "a null metadata value deletes that key": a_null.metadata == {"probe_a": "3"},
            "a new agent is listed": made.id in listed,
            "an archived agent is listed": made.id in after,
        }


def run(api_key: str, transport: httpx.AsyncBaseTransport | None = None) -> NoReturn:
    compare(__file__, asked(look(api_key, transport)))


if __name__ == "__main__":
    run(key("DAIMON_TEST_ANTHROPIC_API_KEY"))
