"""A lead intake workflow's step is admitted only while it runs, for its own mail."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from daimon.core._models import Workflow, WorkflowRun
from daimon.core.lead_intake import IntakeConfig
from daimon.core.lead_intake_execution import lane_grant
from daimon.core.lead_intake_workflow import WORKFLOW_REFUSED, admit_workflow_step
from daimon.core.stores.lead_intake import workflow_execution
from daimon.testing.workflows import World, make_world
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

FLOW: dict[str, Any] = {
    "each": {
        "kind": "for_each",
        "items": "${{ inputs.mails }}",
        "as": "mail",
        "do": {"kind": "agent", "agent": "helper", "instructions": "Decide this mail."},
        "next": "done",
    },
    "done": {"kind": "finish"},
}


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


async def _running_item(world: World) -> tuple[UUID, UUID]:
    """A live run over two mails with its first item claimed; its run and lane grant."""
    run = await world.run(inputs={"mails": [{"mail": "digest-1"}, {"mail": "digest-2"}]})
    claimed = await world.claim(run.id, "each[0]")
    step = (await world.items(run.id))["each[0]"]
    assert step.lane is not None and claimed.step.id == step.id
    return run.id, lane_grant(run.id, step.lane)


async def test_a_running_item_is_admitted_for_its_own_mail_only(db_session: AsyncSession) -> None:
    world = await make_world(db_session, FLOW, "each", home="555")
    run_id, execution = await _running_item(world)
    config = _config(world.workflow_id)

    async def admit(cfg: IntakeConfig = config, **kw: Any) -> Any:
        args: dict[str, Any] = {
            "tenant_id": world.tenant_id,
            "account_id": world.owner,
            "run_id": run_id,
            "execution_id": execution,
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

        refusals = {
            "another workflow is bound": {"cfg": _config(uuid4())},
            "a routine is bound": {"cfg": _config(None)},
            "another account": {"account_id": uuid4()},
            "another run": {"run_id": uuid4()},
            "another lane's grant": {"execution_id": lane_grant(run_id, "elsewhere")},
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
