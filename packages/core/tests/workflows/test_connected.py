"""A run uses a connection given to its agent as it uses a server in the agent's definition, and
only as the connection itself allows: a pause, a review and the call record hold there too."""

from __future__ import annotations

import json
import uuid
from typing import Any

import pytest
from daimon.core.stores import workflow_proposals
from daimon.core.workflows import engine, runs
from daimon.core.workflows.action_step import ActionStepExecutor, send_approved
from daimon.core.workflows.polls import PollFailed
from daimon.core.workflows.tool_client import McpPollClient, McpToolClient
from daimon.testing.given_connections import (
    FakeServer,
    GivenConnection,
    give_connection,
    tool,
)
from daimon.testing.ma_models import ma_agent
from daimon.testing.workflows import NOW, World, make_world
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from sqlalchemy.ext.asyncio import AsyncSession

AGENT = "agent_01Helper"
TOOLS = [tool("search", reads=True, q="string"), tool("post", reads=False, text="string")]


def _action(tool_id: str, args: dict[str, Any]) -> dict[str, Any]:
    return {"a": {"kind": "action", "tool": tool_id, "args": args}}


async def _scene(
    db_session: AsyncSession, nodes: dict[str, Any], **given: Any
) -> tuple[World, GivenConnection, McpToolClient]:
    """A flow whose agent has nothing in its definition and Docs as a given connection."""
    world = await make_world(db_session, nodes, next(iter(nodes)))
    await world.grant_all()
    held = await give_connection(
        world.sm,
        world.settings,
        tenant_id=world.tenant_id,
        agent_id=AGENT,
        server=FakeServer(TOOLS),
        **given,
    )
    state = FakeMAState()
    agent = ma_agent(id=AGENT, name="helper", tenant_id=world.tenant_id)
    state.agents[AGENT] = agent.model_dump(mode="json")

    async def targets(_: runs.StepWork) -> tuple[str, str]:
        return AGENT, "env"

    client = build_fake_anthropic(make_fake_ma_handler(state))
    return world, held, McpToolClient(client, world.sm, world.settings, targets, held.deps)


async def _act(world: World, tools: McpToolClient) -> dict[str, Any]:
    """Run the flow's Action with the real executor; the step as it ended."""
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    action = ActionStepExecutor(world.sm, world.settings, tools, clock=lambda: NOW)
    executors: dict[str, runs.StepExecutor] = {"action": action}
    await runs.execute(world.sm, world.settings, executors, claimed, clock=lambda: NOW)
    return (await world.steps(run.id))["a"].model_dump()


async def test_an_action_calls_a_given_connection_as_the_agent_and_it_is_recorded(
    db_session: AsyncSession,
) -> None:
    world, held, tools = await _scene(
        db_session, _action("docs/post", {"text": "hi"}), changes="allowed"
    )

    step = await _act(world, tools)

    assert step["status"] == "succeeded", step
    assert step["output"]["result"] == "found it", "the answer reads as an attached server's does"
    assert held.server.calls == [("post", {"text": "hi"})]
    assert held.server.keys == {"Bearer shared-key"}, "with the connection's own key"
    assert await held.records() == [("docs/post", "ran")]


@pytest.mark.parametrize(
    ("closed", "reason", "says"),
    [
        ("pause", "paused", "is paused"),
        ("reword", "tool_waiting", "waiting for an admin"),
        ("ask", "nobody_here", "needs a person's approval"),
    ],
)
async def test_an_action_is_refused_as_the_connection_refuses_and_nothing_goes_out(
    db_session: AsyncSession, closed: str, reason: str, says: str
) -> None:
    world, held, tools = await _scene(
        db_session,
        _action("docs/post", {"text": "hi"}),
        changes="ask" if closed == "ask" else "allowed",
    )
    if closed != "ask":
        await getattr(held, closed)()

    step = await _act(world, tools)

    assert step["status"] == "failed" and says in step["error_message"], step
    assert held.server.calls == []
    assert await held.records() == [("docs/post", reason)]


async def test_an_action_whose_change_got_no_answer_is_never_run_again(
    db_session: AsyncSession,
) -> None:
    world, held, tools = await _scene(
        db_session, _action("docs/post", {"text": "hi"}), changes="allowed"
    )
    held.server.drops = True

    step = await _act(world, tools)

    assert step["status"] == "unknown" and "may have happened" in step["error_message"], step


@pytest.mark.parametrize("url", ["address", "definition"])
async def test_an_approved_proposal_goes_to_the_given_connection(
    db_session: AsyncSession, url: str
) -> None:
    """Also one approved while the server was still in the agent's definition."""
    nodes = {"a": {"kind": "agent", "agent": "helper", "instructions": "Go", "writes": "propose"}}
    world, held, tools = await _scene(db_session, nodes)
    run = await world.run()

    async def propose_and_send(work: runs.StepWork) -> engine.Outcome:
        address = held.conn.url if url == "definition" else await tools.server_url(work, "docs")
        assert address is not None, "the agent has it"
        async with world.sm.begin() as session:
            added = await workflow_proposals.add_proposal(
                session, tenant_id=world.tenant_id, step_id=work.step.id, server_url=address,
                tool="docs/post", arguments={"text": "hi"}, reason=None,
            )  # fmt: skip
            assert added is not None
            await workflow_proposals.decide_proposals(
                session, work.step.id, approved=[added[1].id], by=world.owner, now=NOW
            )
        sent = await send_approved(world.sm, world.settings, tools, work, NOW)
        assert sent == (1, 0, 0), "a person's approval is the one the connection asks for"
        return engine.Succeeded()

    executors: dict[str, runs.StepExecutor] = {"agent": propose_and_send}
    claimed = await world.claim(run.id, "a")
    await runs.execute(world.sm, world.settings, executors, claimed, clock=lambda: NOW)

    assert held.server.calls == [("post", {"text": "hi"})]
    assert await held.records() == [("docs/post", "ran")]


async def test_a_poll_reads_through_a_given_connection_until_it_is_paused(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    entry = {"tool": "search", "credential": "agent", "returns_chat": False}
    listed = [entry | {"server": "https://docs.example.com/mcp"}]
    monkeypatch.setenv("DAIMON_WATCHES__POLLABLE_TOOLS", json.dumps(listed))
    world, held, tools = await _scene(db_session, _action("docs/search", {"q": "x"}))

    async def agent_id(_: uuid.UUID, __: str) -> str:
        return AGENT

    polls = McpPollClient(tools.client, world.sm, world.settings, agent_id, held.deps)

    polled = await polls.read(world.tenant_id, "helper", "docs/search", {"q": "x"})

    assert polled.result == "found it" and polled.digest, "with the digest of what it read"
    await held.pause()
    with pytest.raises(PollFailed, match="paused"):
        await polls.read(world.tenant_id, "helper", "docs/search", {"q": "x"})
    assert held.server.calls == [("search", {"q": "x"})]
