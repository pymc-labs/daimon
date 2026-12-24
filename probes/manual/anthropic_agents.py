"""Does a Managed Agents agent still go through create, read, update, list and archive?

Creates one agent and archives it. Needs DAIMON_TEST_ANTHROPIC_API_KEY.
Run: uv run python probes/manual/anthropic_agents.py

The expected facts come from the former live contract assertions. They have
been checked against a stand-in for this probe.
"""

import asyncio
import sys
import uuid
from pathlib import Path
from typing import NoReturn

import httpx
from anthropic import APIConnectionError, APIError, APIStatusError
from daimon.testing.anthropic_ledger import recording_client

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import cannot_ask, compare, key


async def look(
    api_key: str, transport: httpx.AsyncBaseTransport | None = None
) -> dict[str, object]:
    async with recording_client(api_key, transport=transport) as client:
        agents = client.beta.agents
        name = f"contract-test-agent-{uuid.uuid4().hex[:8]}"
        made = await agents.create(
            name=name, model={"id": "claude-haiku-4-5"}, system="contract test"
        )
        read = await agents.retrieve(made.id)
        updated = await agents.update(made.id, version=made.version, system="updated")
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
            "a new agent is listed": made.id in listed,
            "an archived agent is listed": made.id in after,
        }


def run(api_key: str, transport: httpx.AsyncBaseTransport | None = None) -> NoReturn:
    try:
        seen = asyncio.run(look(api_key, transport))
    except (APIError, RuntimeError) as error:
        # If cleanup failed, the ledger names the resource and chains its API error.
        failure = error.__cause__ if isinstance(error, RuntimeError) else error
        if isinstance(failure, APIStatusError) and (
            failure.status_code in {407, 408, 429} or 500 <= failure.status_code < 600
        ):
            cannot_ask(str(error) if failure is not error else f"HTTP {failure.status_code}")
        if isinstance(failure, APIConnectionError):
            cannot_ask(str(error) if failure is not error else type(failure).__name__)
        raise
    compare(__file__, seen)


if __name__ == "__main__":
    run(key("DAIMON_TEST_ANTHROPIC_API_KEY"))
