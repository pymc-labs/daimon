"""A step's agent lookup heals only the default agent, named or not, never a renamed-away seeded
one, and an Action step looks up the workflow's default agent."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from types import SimpleNamespace

import pytest
from daimon.adapters.scheduler.workflows import HeadlessLaneTurn, lane_turn
from daimon.core.workflows.spec import parse_spec
from daimon.testing.workflows import make_settings


@pytest.mark.parametrize(("agent", "healed"), [("aria", False), (None, True), ("default", True)])
async def test_agent_id_when_agent_is_missing_then_applies_defaults_only_for_the_default_agent(
    agent: str | None, healed: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    applied: list[str] = []

    async def reconcile(*_a: object, **_kw: object) -> None:
        applied.append("reconcile")

    async def resolve_agent(
        *_a: object, apply_callable: Callable[[], Awaitable[object]], **_kw: object
    ) -> str:
        await apply_callable()  # a total miss in the resolver
        return "agent_1"

    monkeypatch.setattr(lane_turn, "reconcile_tenant_defaults", reconcile)
    monkeypatch.setattr(lane_turn, "resolve_agent", resolve_agent)
    turn = HeadlessLaneTurn(
        SimpleNamespace(),  # type: ignore[arg-type]
        SimpleNamespace(),  # type: ignore[arg-type]
        make_settings(),
        SimpleNamespace(agent_name="Default"),  # type: ignore[arg-type]
        {},  # type: ignore[arg-type]
    )

    await turn.agent_id(uuid.uuid4(), agent)

    assert bool(applied) is healed, f"agent {agent!r}: defaults applied={applied}"


async def test_an_action_step_runs_on_the_workflows_default_agent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec = parse_spec(
        {
            "schema": "daimon.workflow/v1",
            "name": "act",
            "defaults": {"agent": "mailer"},
            "start": "act",
            "nodes": {"act": {"kind": "action", "tool": "mail/list_threads"}},
        }
    )
    looked_up: list[str | None] = []

    async def agent_id(_self: object, _tenant: uuid.UUID, agent: str | None) -> str:
        looked_up.append(agent)
        raise LookupError  # stop before the environment lookup

    monkeypatch.setattr(HeadlessLaneTurn, "agent_id", agent_id)
    turn = HeadlessLaneTurn(
        SimpleNamespace(),  # type: ignore[arg-type]
        SimpleNamespace(),  # type: ignore[arg-type]
        make_settings(),
        SimpleNamespace(agent_name="Default"),  # type: ignore[arg-type]
        {},  # type: ignore[arg-type]
    )
    work = SimpleNamespace(
        node=spec.nodes["act"], run=SimpleNamespace(tenant_id=uuid.uuid4()), spec=spec, place=None
    )

    with pytest.raises(LookupError):
        await turn.targets(work)  # type: ignore[arg-type]

    assert looked_up == ["mailer"], f"the Action's agent: {looked_up}"
