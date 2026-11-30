"""An Action naming a Daimon action runs it in this process, with every Action rule kept:
the write decision, test runs, send intent and retries."""

from __future__ import annotations

from types import MappingProxyType
from typing import Any

import pytest
from daimon.adapters.scheduler.daimon_actions import DaimonActionsClient
from daimon.core import daimon_actions
from daimon.core.daimon_actions import DAIMON_ACTIONS_SERVER, DaimonAction
from daimon.core.stores import workflow_runs
from daimon.core.workflows import engine, runs
from daimon.core.workflows.action_step import ActionStepExecutor, ToolFailed
from daimon.testing.workflows import NOW, World, make_world
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession

PROBE = f"{DAIMON_ACTIONS_SERVER}/probe"


@pytest.fixture(autouse=True)
def _registry(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        daimon_actions,
        "DAIMON_ACTIONS",
        MappingProxyType({"probe": DaimonAction("write", "Probe", repeatable=True)}),
    )


class NoServers:
    """The agent's servers: a Daimon action must never reach them. Its rules allow all."""

    refuse: str = ""

    async def check_agent_rule(self, *args: Any, **kwargs: Any) -> None:
        if self.refuse:
            raise ToolFailed(self.refuse, sent=False)

    async def server_url(self, work: runs.StepWork, server: str, /) -> str | None:
        raise AssertionError("a Daimon action asks no server")

    async def call(self, *args: Any, **kwargs: Any) -> JsonValue:
        raise AssertionError("a Daimon action calls no server")


async def _outcome(
    world: World,
    client: DaimonActionsClient,
    **start: Any,
) -> tuple[engine.Outcome, workflow_runs.AttemptRow]:
    seen: list[engine.Outcome] = []
    real = ActionStepExecutor(world.sm, world.settings, client, clock=lambda: NOW)

    async def spy(work: runs.StepWork) -> engine.Outcome:
        seen.append(await real(work))
        return seen[-1]

    run = await world.run(**start)
    claimed = await world.claim(run.id, "a")
    await runs.execute(world.sm, world.settings, {"action": spy}, claimed, clock=lambda: NOW)
    async with world.sm() as s:
        attempts = await workflow_runs.list_attempts(s, claimed.step.id)
    return seen[0], attempts[-1]


async def _world(db_session: AsyncSession) -> World:
    nodes = {
        "a": {"kind": "action", "tool": PROBE, "args": {}, "next": "f"},
        "f": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "a")
    await world.grant_all()
    return world


async def test_a_daimon_action_runs_in_process_as_a_write(db_session: AsyncSession) -> None:
    world = await _world(db_session)
    ran: list[str] = []

    async def probe(work: runs.StepWork) -> JsonValue:
        ran.append(str(work.run.id))
        return {"done": 1}

    outcome, attempt = await _outcome(
        world, DaimonActionsClient(NoServers(), NoServers(), {"probe": probe})
    )
    assert isinstance(outcome, engine.Succeeded), outcome
    assert outcome.output == {"sent": True, "result": {"done": 1}} and len(ran) == 1
    assert attempt.send_intent_at is None, "a repeatable action needs no send intent"


async def test_a_test_run_never_runs_a_writing_action(db_session: AsyncSession) -> None:
    world = await _world(db_session)

    async def probe(work: runs.StepWork) -> JsonValue:
        raise AssertionError("a test run never writes")

    outcome, _ = await _outcome(
        world, DaimonActionsClient(NoServers(), NoServers(), {"probe": probe}), mode="test"
    )
    assert isinstance(outcome, engine.Succeeded) and outcome.output["sent"] is False  # pyright: ignore[reportIndexIssue,reportOptionalSubscript]


@pytest.mark.parametrize(
    ("handlers", "kind"),
    [
        ({}, "fatal"),  # no handler: refused before anything is sent
        ({"probe": "transient"}, "retryable"),  # repeatable: a retry finishes the work
    ],
)
async def test_a_failing_action_fails_its_step_and_a_repeatable_one_retries(
    db_session: AsyncSession, handlers: dict[str, str], kind: str
) -> None:
    world = await _world(db_session)

    async def probe(work: runs.StepWork) -> JsonValue:
        raise ToolFailed("Dropped.", transient=True)

    client = DaimonActionsClient(NoServers(), NoServers(), {name: probe for name in handlers})
    outcome, _ = await _outcome(world, client)
    assert isinstance(outcome, engine.Failed) and outcome.error_class == kind, outcome


async def test_the_agents_rules_refuse_a_daimon_action_before_it_runs(
    db_session: AsyncSession,
) -> None:
    world = await _world(db_session)
    rules = NoServers()
    rules.refuse = "The agent's tool rules refuse this tool."

    async def probe(work: runs.StepWork) -> JsonValue:
        raise AssertionError("a refused action never runs")

    outcome, attempt = await _outcome(
        world, DaimonActionsClient(NoServers(), rules, {"probe": probe})
    )
    assert isinstance(outcome, engine.Failed) and outcome.error_class == "fatal", outcome
    assert attempt.send_intent_at is None


async def test_a_half_run_write_that_is_not_repeatable_may_have_gone_out(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        daimon_actions,
        "DAIMON_ACTIONS",
        MappingProxyType({"probe": DaimonAction("write", "Probe")}),
    )
    world = await _world(db_session)

    async def probe(work: runs.StepWork) -> JsonValue:
        raise RuntimeError("the database went away mid-write")

    outcome, attempt = await _outcome(
        world, DaimonActionsClient(NoServers(), NoServers(), {"probe": probe})
    )
    assert isinstance(outcome, engine.Unknown), outcome
    assert attempt.send_intent_at is not None, "a write that is not repeatable marks its intent"
