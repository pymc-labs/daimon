"""An agent step whose worker went quiet is claimed again, sometimes on the same attempt and
session. The first worker may still be running: what it does then changes nothing."""

from __future__ import annotations

import asyncio
import uuid
from contextlib import nullcontext
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Literal

import pytest
from daimon.core.stores import workflow_proposals, workflow_runs, workflow_waits
from daimon.core.turn.posture import PolicyApproval
from daimon.core.turn.state import ToolUseBlock, TurnState
from daimon.core.workflows import action_step, runs, waits
from daimon.core.workflows.access import Who
from daimon.core.workflows.action_step import ToolFailed
from daimon.core.workflows.agent_step import AgentStepExecutor
from daimon.core.workflows.engine import Failed
from daimon.core.workflows.place import StepPlace
from daimon.core.workflows.runs import StepWork
from daimon.core.workflows.step_errors import Restart
from daimon.testing.workflows import NOW, World, make_world
from pydantic import JsonValue
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from .test_actions import FakeTools, _approved
from .test_agent_step import Agent, Lane, _work, completes, drive, idle
from .test_other_tools import _allowed, _answers, _call, _drive, _parked, _tries

LATER = NOW + timedelta(minutes=10)
_TABLES = (
    "workflow_runs", "workflow_steps", "workflow_attempts", "workflow_lanes", "workflow_waits",
    "workflow_proposals", "workflow_run_events", "workflow_step_activity", "workflow_deliveries",
)  # fmt: skip


async def _rows(world: World) -> dict[str, list[str]]:
    """Every row a run's workers share."""
    async with world.sm() as s:
        return {
            t: sorted(await s.scalars(text(f"SELECT row_to_json(x)::text FROM {t} x")))
            for t in _TABLES
        }


async def _claimed_again(world: World, run_id: uuid.UUID) -> runs.Claimed:
    """The step's lease ran out, and another worker claimed it."""
    step = (await world.steps(run_id))["a"]
    await runs.reclaim(world.sm, world.settings, step_id=step.id, now=LATER)
    return await world.claim(run_id, "a", LATER)


@pytest.mark.parametrize("then", ["files", "nudge", "answer"])
@pytest.mark.parametrize("claim", ["same attempt", "new attempt"])
async def test_a_lost_workers_exit_leaves_the_session_of_the_worker_that_took_its_step(
    db_session: AsyncSession,
    claim: Literal["same attempt", "new attempt"],
    then: Literal["files", "nudge", "answer"],
) -> None:
    a = {"kind": "agent", "instructions": "Go", "can_ask": True, "next": "b"}
    a |= {"output": {"n": {"type": "integer"}}}
    nodes = {"a": a, "b": {"kind": "agent", "instructions": "Go on", "next": "f"}}
    nodes["f"] = {"kind": "finish"}
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    working, go = asyncio.Event(), asyncio.Event()

    async def lost(lane: Lane, work: StepWork, message: str) -> None:
        working.set()
        await go.wait()
        if claim == "new attempt":
            assert lane.step is not None
            await lane.step.on_session("ses_slow")
        raise RuntimeError("its stream broke")

    slow = Lane(world, [lost], script_opens_session=claim == "new attempt")
    first = asyncio.create_task(_drive(world, run.id, slow))
    done = completes({"n": 1})
    #: The lane's session before and after the first worker's exit.
    named: list[str | None] = []

    async def session_of(work: StepWork) -> str | None:
        async with world.sm() as s:
            return await workflow_runs.get_lane(s, run_id=run.id, lane=runs.lane_of(work))

    async def takes_over(lane: Lane, work: StepWork, message: str) -> None:
        named.append(await session_of(work))
        go.set()
        await first
        named.append(await session_of(work))
        if then == "nudge":
            return
        if then == "answer":
            await lane.call(lambda s, g: waits.ask(s, g, question="Which?", options=[], now=NOW))
            async with world.sm() as s:
                wait = (await workflow_waits.waits_of_step(s, work.step.id))[-1]
            who = Who(world.tenant_id, world.owner)
            answer = waits.Answer(route="answer", values={"text": "Blue"})
            await waits.decide_wait(
                world.sm, world.settings, who, wait.id, answer, via="web", now=NOW
            )
            return
        lane.outputs.append("made.txt")
        await done(lane, work, message)

    more = [done] if then in ("nudge", "answer") else []
    lane = Lane(world, [takes_over, *more, completes(None)])
    async with asyncio.timeout(20):
        await working.wait()
        step = (await world.steps(run.id))["a"]
        await runs.reclaim(world.sm, world.settings, step_id=step.id, now=LATER)
        await drive(world, run.id, lane, lane.listed())
    assert named == ["ses_1", "ses_1"], "the lane still names the second worker's session"
    steps = await world.steps(run.id)
    assert (await world.get(run.id)).status == "succeeded", steps
    assert steps["a"].output == {"n": 1}
    files = ["made.txt"] if then == "files" else []
    assert [f["filename"] for f in steps["a"].files] == files
    opened = "ses_1" if claim == "same attempt" else None
    assert lane.sessions == [opened, "ses_1", "ses_1"][: len(lane.sessions)]
    assert len(lane.sessions) == 2 + len(more)


@dataclass
class _Late(Lane):
    """A worker that loses its step just before the turn, or in it (`loses`)."""

    before_turn: bool = False
    rows: dict[str, list[str]] = field(default_factory=dict[str, list[str]])
    run_id: uuid.UUID | None = None

    async def loses(self) -> None:
        assert self.run_id is not None
        await _claimed_again(self.world, self.run_id)
        self.rows = await _rows(self.world)

    async def admit(self, work: StepWork) -> StepPlace | Failed:
        if self.before_turn:
            await self.loses()
        return self.place


def _loses(act: Agent) -> Agent:
    async def agent(lane: Lane, work: StepWork, message: str) -> None:
        assert isinstance(lane, _Late)
        await lane.loses()
        await act(lane, work, message)

    return agent


async def _saves_a_session(lane: Lane, work: StepWork, message: str) -> None:
    assert lane.step is not None
    await lane.step.on_session("ses_slow")


async def _shows_a_call_and_a_plan(lane: Lane, work: StepWork, message: str) -> None:
    assert lane.step is not None and lane.step.on_render is not None
    call = ToolUseBlock(
        "tool_use", "late", "agent.mcp_tool_use", "search", {}, mcp_server_name="crm"
    )
    await lane.step.on_render(TurnState(content=[call]))


async def _is_refused_a_change(lane: Lane, work: StepWork, message: str) -> None:
    assert lane.step is not None
    decide = lane.step.decide(PolicyApproval(decide=_allowed)).decide
    said = await decide(_call(id=1))
    assert not said.allow and "is not running any more" in (said.deny_message or ""), said


async def _is_stopped(lane: Lane, work: StepWork, message: str) -> None:
    assert lane.step is not None
    assert not (await lane.step.decide(PolicyApproval(decide=_allowed)).decide(_call())).allow


async def _fails(lane: Lane, work: StepWork, message: str) -> None:
    raise RuntimeError("its stream broke")


async def _asks_and_hears(lane: Lane, work: StepWork, message: str) -> None:
    assert isinstance(lane, _Late)
    world = lane.world
    await lane.call(lambda s, g: waits.ask(s, g, question="Which?", options=[], now=NOW))
    async with world.sm() as s:
        wait = (await workflow_waits.waits_of_step(s, work.step.id))[-1]
    answer = waits.Answer(route="answer", values={"text": "Blue"})
    who = Who(world.tenant_id, world.owner)
    await waits.decide_wait(world.sm, world.settings, who, wait.id, answer, via="web", now=NOW)
    await lane.loses()


async def _proposes_and_completes(lane: Lane, work: StepWork, message: str) -> None:
    assert isinstance(lane, _Late)
    await _tries(lane, _call(id=1))
    await completes(None)(lane, work, message)
    await lane.loses()


async def _completes(lane: Lane, work: StepWork, message: str) -> None:
    assert isinstance(lane, _Late)
    await completes(None)(lane, work, message)
    await lane.loses()


_LATE: dict[str, tuple[dict[str, Any], Agent | None]] = {
    "saves its snapshot of the lane": ({}, None),
    "saves its session": ({}, _loses(_saves_a_session)),
    "shows a call": ({}, _loses(_shows_a_call_and_a_plan)),
    "proposes a change": ({"writes": "propose", "tools": "inherit"}, _loses(_is_refused_a_change)),
    "asks about a call": ({"other_tools": "ask"}, _loses(_is_refused_a_change)),
    "stops at a call": ({"other_tools": "stop"}, _loses(_is_stopped)),
    "closes the lane when its turn fails": ({}, _loses(_fails)),
    "closes the lane of a fresh step": ({"session": "fresh"}, _completes),
    "nudges": ({"output": {"n": {"type": "integer"}}}, _loses(idle)),
    "sends an answer": ({"can_ask": True}, _asks_and_hears),
    "approves its proposals": (
        {"writes": "propose", "tools": "inherit", "review": "auto"},
        _proposes_and_completes,
    ),
}


@pytest.mark.parametrize("late", _LATE)
async def test_a_worker_whose_step_was_claimed_again_writes_nothing(
    db_session: AsyncSession, late: str
) -> None:
    fields, act = _LATE[late]
    node = {"kind": "agent", "agent": "helper", "instructions": "Go", "tools": ["crm/search"]}
    nodes = {"a": node | {"next": "f"} | fields, "f": {"kind": "finish"}}
    world = await make_world(db_session, nodes, "a")
    await world.grant_all()
    run = await world.run()
    lane = _Late(world, [act] if act else [], before_turn=act is None, run_id=run.id)
    tools = FakeTools()
    await _drive(world, run.id, lane, tools=tools)
    assert lane.rows and await _rows(world) == lane.rows
    assert (tools.calls, len(lane.sessions)) == ([], 1), "it sends nothing and takes no turn"


async def test_a_worker_that_lost_its_step_before_it_began_drops_no_ask(
    db_session: AsyncSession,
) -> None:
    nodes = {"a": {"kind": "agent", "instructions": "File", "writes": "propose"}}
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    lost = await world.claim(run.id, "a")
    async with world.sm.begin() as s:
        attempt = await workflow_runs.running_attempt(s, lost.step.id)
        assert attempt is not None
        await workflow_runs.set_attempt_session(s, attempt_id=attempt.id, session_id="x", now=NOW)
    await _claimed_again(world, run.id)
    async with world.sm.begin() as s:
        added = await workflow_proposals.add_proposal(
            s, tenant_id=world.tenant_id, step_id=lost.step.id, server_url="https://x.example",
            tool="crm/update_deal", arguments={}, reason=None,
        )  # fmt: skip
        assert added is not None
        old = NOW - timedelta(days=1)
        await s.execute(text("UPDATE workflow_proposals SET created_at = :old"), {"old": old})
    before = await _rows(world)
    executor = AgentStepExecutor(world.sm, world.settings, Lane(world, []), clock=lambda: LATER)
    await runs.execute(world.sm, world.settings, {"agent": executor}, lost, clock=lambda: LATER)
    assert await _rows(world) == before


@pytest.mark.parametrize("before", [True, False], ids=["before it publishes", "as it publishes"])
async def test_a_worker_that_lost_its_step_leaves_an_always_allow_to_the_next(
    db_session: AsyncSession, before: bool
) -> None:
    world, run, parked, wait, _ = await _parked(db_session)
    await _answers(world, wait, waits.ALWAYS)
    lane = _Late(world, [], run_id=run.id)
    lane.sessions = parked.sessions
    published: list[object] = []

    async def always(work: StepWork, tools: Any, by: uuid.UUID) -> str:
        published.append(tools)
        await lane.loses()
        return "Allowed"

    if before:
        lane.before_turn = True
    await _drive(world, run.id, lane, always=always)
    assert len(published) == (0 if before else 1)
    assert await _rows(world) == lane.rows


@pytest.mark.parametrize("found", ["unsent", "sending", "refused before it left"])
async def test_a_worker_that_lost_its_step_starts_no_approved_send(
    db_session: AsyncSession, found: str
) -> None:
    nodes = {"a": {"kind": "agent", "instructions": "File", "writes": "propose"}}
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    lost = await world.claim(run.id, "a")
    proposal = await _approved(world, lost, "A", world.owner)
    if found == "sending":
        async with world.sm.begin() as s:
            assert await workflow_proposals.claim_send(s, proposal, now=NOW)
    await _claimed_again(world, run.id)
    before = await _rows(world)

    class Refused(FakeTools):
        async def call(self, *args: Any, **kwargs: Any) -> JsonValue:
            raise ToolFailed("Down.", sent=False)

    tools = Refused() if found == "refused before it left" else FakeTools()
    with nullcontext() if found == "unsent" else pytest.raises(Restart):
        await action_step.send_approved(
            world.sm, world.settings, tools, await _work(world, run, lost), NOW
        )
    assert (tools.calls, await _rows(world)) == ([], before)


async def test_how_a_send_went_is_kept_though_its_worker_lost_the_step(
    db_session: AsyncSession,
) -> None:
    """What went out is a fact, whoever runs the step by the time it is known."""
    nodes = {"a": {"kind": "agent", "instructions": "File", "writes": "propose"}}
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    lost = await world.claim(run.id, "a")
    await _approved(world, lost, "A", world.owner)

    class Slow(FakeTools):
        async def call(self, *args: Any, **kwargs: Any) -> JsonValue:
            sent = await super().call(*args, **kwargs)
            step = await world.steps(run.id)
            await runs.reclaim(world.sm, world.settings, step_id=step["a"].id, now=LATER)
            return sent

    await action_step.send_approved(
        world.sm, world.settings, Slow(), await _work(world, run, lost), NOW
    )
    async with world.sm() as s:
        [kept] = await workflow_proposals.proposals_of(s, lost.step.id)
    assert kept.status == "sent"
