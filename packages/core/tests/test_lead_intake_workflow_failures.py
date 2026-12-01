"""Lead intake's notices for the workflow it is bound to: late mail, told once per episode,
and never the workflow's failing runs, which its own failure card tells."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

from cryptography.fernet import Fernet
from daimon.core._models import WorkflowRun
from daimon.core.github_credentials import build_multifernet
from daimon.core.lead_intake import IntakeConfig, IntakePolicy
from daimon.core.lead_intake_notices import LeadNotice, Outcome, poll_lead_notices_once
from daimon.core.stores.lead_intake import IntakeStore, notice_accounts
from daimon.testing.workflows import World, make_world
from sqlalchemy import text, update
from sqlalchemy.ext.asyncio import AsyncSession

FLOW: dict[str, Any] = {"a": {"kind": "agent", "agent": "helper", "instructions": "x", "next": "f"},
                        "f": {"kind": "finish"}}  # fmt: skip


async def _ended(world: World, status: str, minutes_ago: int, mode: str = "live") -> UUID:
    """A new run that ended `minutes_ago` with `status`; its id."""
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
    return run.id


async def test_a_workflow_bound_intake_tells_late_mail_once_and_never_its_failing_runs(
    db_session: AsyncSession,
) -> None:
    """Failed runs in a row are not told here: the workflow's own failure card told the same
    people on the first of them (`test_lead_intake_workflow_actions` runs both together)."""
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
    await store.record_discovered(config, ["m-late"], uuid4())
    async with world.sm.begin() as s:
        await s.execute(
            text(
                "UPDATE lead_mailbox_messages SET discovered_at = now() - interval '4 hours' "
                "WHERE tenant_id = :t"
            ),
            {"t": world.tenant_id},
        )
    told: list[tuple[str, str]] = []

    async def send(notice: LeadNotice, recipient: str) -> Outcome:
        told.append((notice.key, notice.action))
        return "sent"

    async def poll() -> list[str]:
        told.clear()
        await poll_lead_notices_once(world.sm, fernet, send, now=datetime.now(UTC))
        return sorted(key for key, _ in told)

    await _ended(world, "failed", 90)
    await _ended(world, "timed_out", 80)
    assert await poll() == ["undecided:open"], "late mail, and no failing runs"
    assert all("workflow" in action for _, action in told), told
    assert await poll() == [], "an episode is told once"


async def test_only_the_workflow_lead_intake_is_bound_to_sends_its_card_to_intakes_people(
    db_session: AsyncSession,
) -> None:
    """A deliberate difference between the two paths: a workflow's failure card goes to the
    people lead intake tells (`notice_accounts`), while a routine's failure notice stays in
    the routine's own destination channel, where its result would have posted. The routine is
    lead intake's way back from a workflow, so it keeps the behaviour its channel knows."""
    world = await make_world(db_session, FLOW, "a")
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    store = IntakeStore(world.sm, fernet, world.tenant_id)
    routine = uuid4()
    config = IntakeConfig(
        agent_id=world.workflow_id,
        guild_id="1",
        channel_id="2",
        source_connection_id="gmail-1",
        gmail_mailbox="owner@example.test",
        crm_connection_id="hubspot-1",
        portal_id="3",
        recipients=("intake@example.test",),
        routine_id=routine,
        reconciliation_start=datetime.now(UTC) - timedelta(days=1),
    )
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    await store.set_policy(IntakePolicy(owner_user_ids=("400",)))
    async with world.sm() as s:
        for holder in (routine, world.workflow_id):
            assert await notice_accounts(s, world.tenant_id, holder, platform="discord") == []
