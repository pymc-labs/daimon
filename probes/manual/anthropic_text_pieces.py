"""Does a session's stream carry a message while it is written, and is one cut short saved?

Creates an agent, an environment and a session, stops one reply while it is written, and
removes them. Costs less than a cent. Needs DAIMON_TEST_ANTHROPIC_API_KEY.
Run: uv run python probes/manual/anthropic_text_pieces.py

A helper that is cut short hands over the message it was writing
(`core.turn.provider_events.UnsavedText`): these pieces are the only place that has it.

The expected facts are documented (the SDK's `event_deltas`), not observed yet.
"""

import asyncio
import sys
import uuid
from pathlib import Path
from typing import NoReturn

import httpx
from daimon.testing.anthropic_ledger import recording_client

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import cannot_ask, compare, key
from ask_anthropic import asked

LAST = "1000"
TASK = f"Count from 1 to {LAST}, one number a line. Write nothing else."
PIECES = {"event_start", "event_delta"}


async def look(
    api_key: str, transport: httpx.AsyncBaseTransport | None = None
) -> dict[str, object]:
    async with recording_client(api_key, transport=transport) as client:
        name = f"contract-test-{uuid.uuid4().hex[:8]}"
        agent = await client.beta.agents.create(name=name, model={"id": "claude-haiku-4-5"})
        place = await client.beta.environments.create(name=name, config={"type": "cloud"})
        made = await client.beta.sessions.create(agent=agent.id, environment_id=place.id)
        events = client.beta.sessions.events
        started: set[str] = set()
        pieces: list[bool] = []
        try:
            async with (
                asyncio.timeout(120),
                await events.stream(made.id, event_deltas=["agent.message"]) as stream,
            ):
                content = [{"type": "text", "text": TASK}]
                await events.send(made.id, events=[{"type": "user.message", "content": content}])  # pyright: ignore[reportArgumentType]
                async for event in stream:
                    if event.type == "event_start":
                        started.add(event.event.id)
                    elif event.type == "event_delta":
                        text = event.delta.content.type == "text"
                        pieces.append(text and event.event_id in started)
                        if len(pieces) == 3:
                            await events.send(made.id, events=[{"type": "user.interrupt"}])
                    elif event.type == "session.status_idle":
                        break
        except TimeoutError:
            cannot_ask("the reply did not end")
        saved = [event async for event in events.list(made.id)]
        said = [
            "".join(block.text for block in event.content if block.type == "text")
            for event in saved
            if event.type == "agent.message"
        ]
        if pieces and any(text.rstrip().endswith(LAST) for text in said):
            cannot_ask("the reply ended before the stop")
        return {
            "a message comes in pieces while it is written": len(pieces) >= 3,
            "each piece is text and names its message": all(pieces),
            "a message cut short is saved": bool(said),
            "the saved events hold its pieces": any(event.type in PIECES for event in saved),
        }


def run(api_key: str, transport: httpx.AsyncBaseTransport | None = None) -> NoReturn:
    compare(__file__, asked(look(api_key, transport)))


if __name__ == "__main__":
    run(key("DAIMON_TEST_ANTHROPIC_API_KEY"))
