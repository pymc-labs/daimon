"""A lead intake workflow's failing runs are judged from the runs' own ends."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from cryptography.fernet import Fernet
from daimon.core._models import WorkflowRun
from daimon.core.github_credentials import build_multifernet
from daimon.core.lead_intake import IntakeConfig, IntakePolicy
from daimon.core.lead_intake_notices import due_lead_notices
from daimon.core.stores.lead_intake import IntakeStore
from daimon.core.stores.lead_intake_notices import failing_workflow
from daimon.testing.workflows import World, make_world
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

FLOW: dict[str, Any] = {"a": {"kind": "agent", "agent": "helper", "instructions": "x", "next": "f"},
                        "f": {"kind": "finish"}}  # fmt: skip


async def _ended(world: World, status: str, minutes_ago: int, mode: str = "live") -> None:
    run = await world.run()
    async with world.sm.begin() as s:
        await s.execute(
            update(WorkflowRun)
            .where(WorkflowRun.id == run.id)
            .values(
                status=status,
                mode=mode,
                ended_at=datetime.now(UTC) - timedelta(minutes=minutes_ago),
            )
        )


async def _failing(world: World) -> bool:
    async with world.sm() as s:
        return await failing_workflow(s, world.tenant_id, world.workflow_id, datetime.now(UTC))


async def test_two_failed_finished_live_runs_in_a_row_are_failing(db_session: AsyncSession) -> None:
    world = await make_world(db_session, FLOW, "a")
    await _ended(world, "failed", 120)
    assert not await _failing(world), "one failed run is not two"
    await _ended(world, "timed_out", 60)
    assert await _failing(world), "failed, then timed out"
    await _ended(world, "cancelled", 30)
    await _ended(world, "failed", 20, mode="test")
    await world.run()  # still going
    assert await _failing(world), "a cancelled, a test and an unfinished run are not judged"
    await _ended(world, "succeeded", 10)
    assert not await _failing(world), "the latest run succeeded"


async def test_a_workflow_bound_intake_tells_its_owners_to_check_the_workflows_runs(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, FLOW, "a")
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    store = IntakeStore(world.sm, fernet, world.tenant_id)
    config = IntakeConfig(
        agent_id=world.workflow_id,
        guild_id="1",
        channel_id="2",
        source_connection_id="gmail-1",
        gmail_mailbox="owner@example.test",
        crm_connection_id="hubspot-1",
        portal_id="3",
        recipients=("intake@example.test",),
        workflow_id=world.workflow_id,
        reconciliation_start=datetime.now(UTC) - timedelta(days=1),
    )
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    await store.set_policy(IntakePolicy(owner_user_ids=("400",)))
    await _ended(world, "failed", 60)
    await _ended(world, "failed", 30)
    notices = await due_lead_notices(world.sm, fernet, now=datetime.now(UTC))
    failing = [n for n in notices if n.key == "failing:open"]
    assert failing and failing[0].recipient_ids == ("400",)
    assert failing[0].action.startswith("Check the workflow's runs"), failing[0].action
