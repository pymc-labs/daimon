"""A lead intake workflow's step is admitted only while it runs, for its own mail."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest
from daimon.core._models import Workflow, WorkflowRun
from daimon.core.lead_intake import IntakeConfig
from daimon.core.lead_intake_execution import DECIDE_TOOL, READ_SOURCE_TOOL, lane_grant
from daimon.core.lead_intake_workflow import WORKFLOW_REFUSED, admit_workflow_step
from daimon.core.stores import workflow_runs
from daimon.core.stores.lead_intake import workflow_execution
from daimon.core.stores.tenants import get_tenant
from daimon.testing.factories import make_account
from daimon.testing.workflows import World, make_world
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

DECIDES: dict[str, Any] = {
    "kind": "agent",
    "agent": "helper",
    "instructions": "Decide this mail.",
    "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
    "session": "fresh",
    "skills": ["lead-intake"],
    "untrusted_waiver": "Each mail is decided alone.",
}


def _flow(do: dict[str, Any]) -> dict[str, Any]:
    return {
        "each": {
            "kind": "for_each",
            "items": "${{ inputs.mails }}",
            "as": "mail",
            "do": do,
            "next": "done",
        },
        "done": {"kind": "finish"},
    }


FLOW = _flow(DECIDES)


def _config(workflow_id: UUID | None) -> IntakeConfig:
    return IntakeConfig(
        agent_id=uuid4(),
        guild_id="1",
        channel_id="2",
        source_connection_id="gmail-1",
        gmail_mailbox="owner@example.test",
        crm_connection_id="hubspot-1",
        portal_id="3",
        recipients=("intake@example.test",),
        workflow_id=workflow_id,
        reconciliation_start=datetime.now(UTC) - timedelta(days=1),
    )


async def _running_item(world: World) -> tuple[UUID, UUID, UUID]:
    """A live run over two mails with its first item claimed: its run, lane grant and
    running attempt."""
    run = await world.run(inputs={"mails": [{"mail": "digest-1"}, {"mail": "digest-2"}]})
    claimed = await world.claim(run.id, "each[0]")
    step = (await world.items(run.id))["each[0]"]
    assert step.lane is not None and claimed.step.id == step.id
    async with world.sm() as s:
        attempt = await workflow_runs.running_attempt(s, step.id)
    assert attempt is not None
    return run.id, lane_grant(run.id, step.lane), attempt.id


async def test_a_running_item_is_admitted_for_its_own_mail_only(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = await make_world(db_session, FLOW, "each", home="555")
    run_id, execution, attempt = await _running_item(world)
    config = _config(world.workflow_id)
    async with world.sm.begin() as s:
        tenant = await get_tenant(s, world.tenant_id)
        stranger = (await make_account(s, tenant=tenant)).id

    async def admit(cfg: IntakeConfig = config, **kw: Any) -> Any:
        args: dict[str, Any] = {
            "tenant_id": world.tenant_id,
            "account_id": world.owner,
            "run_id": run_id,
            "execution_id": execution,
            "attempt_id": attempt,
        } | kw
        return await admit_workflow_step(world.sm, world.settings, cfg, **args)

    with pytest.raises(PermissionError, match=WORKFLOW_REFUSED):
        await admit()  # no live lane grant yet
    async with workflow_execution(
        world.sm, world.tenant_id, run_id, lane=(await world.items(run_id))["each[0]"].lane or "",
        lifetime_s=60,
    ):  # fmt: skip
        step = await admit()
        assert step.mail == "digest-1" and step.run_id == run_id and step.home_channel_id == "555"

        refusals: dict[str, dict[str, Any]] = {
            "another workflow is bound": {"cfg": _config(uuid4())},
            "a routine is bound": {"cfg": _config(None)},
            "another account": {"account_id": uuid4()},
            "another run": {"run_id": uuid4()},
            "another lane's grant": {"execution_id": lane_grant(run_id, "elsewhere")},
            "no step id": {"attempt_id": None},
            "an attempt not running now": {"attempt_id": uuid4()},
        }
        for why, kw in refusals.items():
            with pytest.raises(PermissionError, match=WORKFLOW_REFUSED):
                await admit(**kw)
                pytest.fail(why)

        async with world.sm.begin() as s:
            await s.execute(
                update(Workflow).where(Workflow.id == world.workflow_id).values(status="paused")
            )
        with pytest.raises(PermissionError, match=WORKFLOW_REFUSED):
            await admit()  # a paused workflow
        async with world.sm.begin() as s:
            await s.execute(
                update(Workflow).where(Workflow.id == world.workflow_id).values(status="active")
            )
            await s.execute(update(WorkflowRun).where(WorkflowRun.id == run_id).values(mode="test"))
        with pytest.raises(PermissionError, match=WORKFLOW_REFUSED):
            await admit()  # a test run decides nothing live
        async with world.sm.begin() as s:
            await s.execute(update(WorkflowRun).where(WorkflowRun.id == run_id).values(mode="live"))
        assert (await admit()).mail == "digest-1", "live again"

        restore = {"untrusted_inputs": False, "status": "running", "run_as_account_id": world.owner}
        for why, (column, value) in {
            "inputs from outside": ("untrusted_inputs", True),
            "a run that is not running": ("status", "succeeded"),
            "a run as someone else": ("run_as_account_id", stranger),
        }.items():
            async with world.sm.begin() as s:
                await s.execute(
                    update(WorkflowRun).where(WorkflowRun.id == run_id).values({column: value})
                )
            with pytest.raises(PermissionError, match=WORKFLOW_REFUSED):
                await admit()
                pytest.fail(why)
            async with world.sm.begin() as s:
                await s.execute(
                    update(WorkflowRun)
                    .where(WorkflowRun.id == run_id)
                    .values({column: restore[column]})
                )
        assert (await admit()).mail == "digest-1", "restored"

        async def off(*_a: object, **_kw: object) -> Any:
            return SimpleNamespace(enabled=False)

        monkeypatch.setattr("daimon.core.lead_intake_workflow.home_features", off)
        with pytest.raises(PermissionError, match=WORKFLOW_REFUSED):
            await admit()  # workflows off at the home


@pytest.mark.parametrize(
    "nodes",
    [
        {"a": {**DECIDES, "untrusted_waiver": None, "next": "f"}, "f": {"kind": "finish"}},
        _flow({"kind": "agent", "agent": "helper", "instructions": "x", "tools": "inherit"}),
        _flow({**DECIDES, "untrusted_waiver": None}),
    ],
    ids=["not an item", "inherits its tools", "no waiver"],
)
async def test_only_a_step_held_to_the_decide_profile_names_a_mail(
    db_session: AsyncSession, nodes: dict[str, Any]
) -> None:
    """A step outside a For each, one that inherits its tools (lead tools among them), or
    one an admin never approved may read and decide no mail, whatever its item names."""
    start = next(iter(nodes))
    world = await make_world(db_session, nodes, start)
    run = await world.run(inputs={"mails": [{"mail": "digest-1"}]})
    key = "each[0]" if start == "each" else start
    await world.claim(run.id, key)
    step = (await (world.items if start == "each" else world.steps)(run.id))[key]
    assert step.lane is not None
    async with world.sm() as s:
        attempt = await workflow_runs.running_attempt(s, step.id)
    assert attempt is not None
    async with workflow_execution(world.sm, world.tenant_id, run.id, lane=step.lane, lifetime_s=60):
        admitted = await admit_workflow_step(
            world.sm,
            world.settings,
            _config(world.workflow_id),
            tenant_id=world.tenant_id,
            account_id=world.owner,
            run_id=run.id,
            execution_id=lane_grant(run.id, step.lane),
            attempt_id=attempt.id,
        )
    assert admitted.mail is None


async def test_only_a_failed_decide_item_counts_as_undecided_mail(db_session: AsyncSession) -> None:
    """The apply step fails the run when a mail's step failed, and only then: a failed item
    of any other For each (a research step's, say) leaves the run as it was."""
    from daimon.core._models import WorkflowStep
    from daimon.core.lead_intake_workflow import _undecided  # pyright: ignore[reportPrivateUsage]
    from daimon.core.workflows.spec import parse_spec

    for do, counted in (
        (DECIDES, 1),
        ({"kind": "agent", "agent": "helper", "instructions": "x"}, 0),
    ):
        nodes = _flow(do if counted else {**do, "output": {"x": {"type": "string"}}})
        world = await make_world(db_session, nodes, "each")
        run = await world.run(inputs={"mails": [{"mail": "digest-1"}, {"mail": "digest-2"}]})
        failed = (await world.items(run.id))["each[0]"]
        async with world.sm.begin() as s:
            await s.execute(
                update(WorkflowStep).where(WorkflowStep.id == failed.id).values(status="failed")
            )
        spec = parse_spec(
            {"schema": "daimon.workflow/v1", "name": "t", "start": "each", "nodes": nodes}
        )
        work = SimpleNamespace(run=SimpleNamespace(id=run.id), spec=spec)
        assert await _undecided(world.sm, work) == counted, do  # pyright: ignore[reportArgumentType]
