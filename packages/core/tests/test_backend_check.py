"""A switch inventory names real work and does not guess future admission."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from daimon.core._models import LongJobRecord, WorkflowRun, WorkflowStep
from daimon.core.backend_check import (
    CheckContext,
    accepted_items,
    check_backend,
    check_blocks,
    signed_pack_facts,
)
from daimon.core.config import DoorServer, Settings
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import agent_backends, mux_state, watches, workflows
from daimon.core.stores.domain import ContinuationReason
from daimon.core.stores.routines import claim_due_fireable
from daimon.core.stores.task_continuations import record_continuation
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_routine,
    make_tenant,
    make_thread_session,
)
from mux.contracts.config import ConfigRevision
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.profiles import PERSISTENT_WORKSPACE, backend_selection
from mux.state.lease import Slot
from sqlalchemy.ext.asyncio import AsyncSession


async def test_saved_routine_is_unknown_with_its_place_and_provider(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    row = await make_routine(db_session, tenant=tenant, agent_id="agent-1", agent_name="Agent One")
    items = await check_backend(
        db_session,
        CheckContext(platform="discord", agent_id="agent-1", shared_mode=False),
        tenant_id=tenant.id,
        agent="Agent One",
        target="gemini",
    )
    routine = next(item for item in items if item.kind == "routine" and item.ref == str(row.id))
    assert routine.verdict == "unknown"
    assert "1 routine in" in routine.reason
    assert "Resolves to gemini" in routine.reason
    assert "rehearse on staging" in routine.reason
    assert check_blocks(items)
    assert any(item.kind == "provider_storage" and item.verdict == "changes" for item in items)


async def test_pending_timer_and_wake_are_unknown_with_due_time_and_place(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    owner = await make_account(db_session, tenant=tenant)
    due = datetime.now(UTC) + timedelta(hours=1)
    wakes: tuple[tuple[ContinuationReason, str], ...] = (
        ("timer", "ch:channel"),
        ("private_input_applied", "room-thread"),
    )
    for reason, thread in wakes:
        await record_continuation(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="room",
            thread_id=thread,
            requester_account_id=owner.id,
            requester_external_user_id="1001",
            target_ma_agent_id="agent-1",
            target_name="Agent One",
            reason=reason,
            available_at=due,
            idempotency_key=uuid.uuid4(),
        )
    items = await check_backend(
        db_session,
        CheckContext(platform="discord", agent_id="agent-1", shared_mode=False),
        tenant_id=tenant.id,
        agent="Agent One",
        target="openai",
    )
    pending = [item for item in items if item.kind in {"timer", "pending_wake"}]
    assert len(pending) == 2
    assert all(item.verdict == "unknown" for item in pending)
    assert all("1 " in item.reason and "due " in item.reason for item in pending)
    assert all("rehearse on staging" in item.reason for item in pending)
    assert check_blocks(pending)


async def test_watch_and_conversation_remain_unknown(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    principal = await make_platform_principal(
        db_session, tenant=tenant, platform="discord", external_id="123"
    )
    thread = await create_thread_session(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="room-thread",
        channel_id="room",
        account_id=principal.account_id,
        ma_session_id="session-bound",
        ma_agent_id="agent-1",
    )
    now = datetime.now(UTC)
    binding = ContinuationRequest(
        tenant_id=tenant.id,
        platform="discord",
        parent_channel_id="room",
        thread_id="room-thread",
        requester_account_id=principal.account_id,
        requester_external_user_id="123",
        target_ma_agent_id="agent-1",
        target_name="Agent One",
        requested_work=None,
        reason="watch_fired",
        idempotency_key=uuid.uuid4(),
    )
    watch, _ = await watches.register_callback_watch(
        db_session,
        binding,
        instructions="Report",
        lifetime=timedelta(days=1),
        now=now,
    )
    items = await check_backend(
        db_session,
        CheckContext(
            platform="discord", agent_id="agent-1", shared_mode=False, now=now + timedelta(days=2)
        ),
        tenant_id=tenant.id,
        agent="Agent One",
        target="selfhosted",
    )
    watched = next(item for item in items if item.kind == "watch" and item.ref == str(watch.id))
    assert watched.verdict == "unknown"
    assert "Fired 0" in watched.reason and "past its end date" in watched.reason
    assert "rehearse on staging" in watched.reason
    conversation = next(
        item for item in items if item.kind == "conversation" and item.ref == str(thread.id)
    )
    assert conversation.verdict == "unknown"
    assert "rehearse on staging" in conversation.reason


async def test_held_lease_and_claimed_routine_block(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    now = datetime.now(UTC)
    routine = await make_routine(
        db_session,
        tenant=tenant,
        agent_id="agent-1",
        agent_name="Agent One",
        next_fire_at=now,
    )
    assert [row.id for row in await claim_due_fireable(db_session, now=now, limit=1)] == [
        routine.id
    ]
    thread = await make_thread_session(db_session, tenant=tenant, ma_agent_id="agent-1")
    await mux_state.acquire_lease(
        db_session,
        Slot(
            thread=ThreadRef(
                channel=ChannelRef(
                    tenant_id=str(tenant.id), platform=thread.platform, channel_id="c1"
                ),
                thread_id=thread.thread_id,
            ),
            account_id=None,
        ),
        holder="worker-1",
        turn_id="turn-1",
        clock=mux_state.database_clock,
        ttl=timedelta(minutes=5),
    )
    await db_session.flush()
    items = await check_backend(
        db_session,
        CheckContext(platform="discord", agent_id="agent-1", shared_mode=False),
        tenant_id=tenant.id,
        agent="Agent One",
        target="gemini",
    )
    claimed = [item for item in items if item.kind == "claimed_work" and item.verdict == "breaks"]
    assert any(item.ref == str(routine.id) for item in claimed)
    assert any("thread_lease" in item.reason for item in claimed)
    assert not check_blocks(accepted_items(claimed, {"claimed_work"}))


async def test_hosted_binding_lease_blocks_while_thread_outcome_is_unknown(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    agent_uuid = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-1")
    revision = await agent_backends.put_revision(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_uuid,
        local=1,
        backend="openai",
        model="gpt-5.5",
        profile=PERSISTENT_WORKSPACE.profile_id,
        digest="source",
        previous_local=None,
        agent_name="Agent One",
        preview_digest="source",
    )
    channel = ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id="room")
    await mux_state.put_config_revision(
        db_session,
        ConfigRevision.create(channel, 1, backend_selection("openai")),
        origin="agent",
        agent_revision=revision,
    )
    await mux_state.put_binding(
        db_session,
        ProviderBinding(
            id=f"binding-{tenant.id}",
            thread=ThreadRef(channel=channel, thread_id="room-thread"),
            provider="openai",
            profile=PERSISTENT_WORKSPACE.profile_id,
            native_refs={"session": "session-1"},
            generation=1,
            config_revision=1,
            legacy_account_id=str(account.id),
        ),
        expected_generation=0,
    )
    await mux_state.acquire_lease(
        db_session,
        Slot(
            thread=ThreadRef(channel=channel, thread_id="room-thread"),
            account_id=str(account.id),
        ),
        holder="worker-1",
        turn_id="turn-1",
        clock=mux_state.database_clock,
        ttl=timedelta(minutes=5),
    )
    await db_session.flush()
    items = await check_backend(
        db_session,
        CheckContext(platform="discord", agent_id="agent-1", shared_mode=False),
        tenant_id=tenant.id,
        agent="Agent One",
        target="gemini",
    )
    assert any(item.kind == "thread_binding" and item.verdict == "unknown" for item in items)
    assert any(
        item.kind == "claimed_work" and item.verdict == "breaks" and "thread_lease" in item.reason
        for item in items
    )


async def test_active_long_job_wake_is_unknown_on_every_provider(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    owner = await make_account(db_session, tenant=tenant)
    now = datetime.now(UTC)
    job = LongJobRecord(
        tenant_id=tenant.id,
        owner_account_id=owner.id,
        owner_external_user_id="1001",
        agent_id=str(derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-1")),
        agent_name="Former name",
        agent_version=1,
        environment_id="env",
        environment_updated_at=now,
        platform="discord",
        parent_channel_id="room",
        thread_id="thread",
        parent_session_id="parent",
        tool_use_id="tool",
        command="true",
        title="job",
        deadline_minutes=5,
        max_usd=Decimal("1"),
        state="running",
    )
    db_session.add(job)
    await db_session.flush()
    for target in ("anthropic", "openai", "gemini", "selfhosted"):
        items = await check_backend(
            db_session,
            CheckContext(platform="discord", agent_id="agent-1", shared_mode=False),
            tenant_id=tenant.id,
            agent="Agent One",
            target=target,
        )
        found = next(
            item for item in items if item.kind == "long-job-wake" and item.ref == str(job.id)
        )
        assert found.verdict == "unknown"
        assert "room/thread" in found.reason and "rehearse on staging" in found.reason


@pytest.mark.parametrize(
    ("agent_choice", "spec_default", "checked_name"),
    [
        ("agent-one", "Agent One", "Agent One"),
        (None, "Agent One", "Agent One"),
        (None, None, "default"),
    ],
)
async def test_running_workflow_step_blocks_by_slug_or_default(
    db_session: AsyncSession,
    agent_choice: str | None,
    spec_default: str | None,
    checked_name: str,
) -> None:
    tenant = await make_tenant(db_session)
    owner = await make_account(db_session, tenant=tenant)
    spec: dict[str, object] = {
        "schema": "daimon.workflow/v1",
        "name": "Hourly",
        "start": "a",
        "nodes": {
            "a": {"kind": "agent", "agent": agent_choice, "instructions": "Read", "next": "f"},
            "f": {"kind": "finish", "output": "done"},
        },
    }
    if spec_default is not None:
        spec["defaults"] = {"agent": spec_default}
    flow = await workflows.create_workflow(
        db_session, tenant_id=tenant.id, owner_account_id=owner.id, name="Hourly", spec=spec
    )
    await workflows.publish_version(
        db_session,
        tenant_id=tenant.id,
        workflow_id=flow.id,
        spec=spec,
        spec_hash="claimed-step",
        source="web",
        published_by=owner.id,
    )
    run = WorkflowRun(
        tenant_id=tenant.id,
        workflow_id=flow.id,
        version=1,
        number=1,
        status="running",
        triggered_by={"kind": "person", "account_id": str(owner.id)},
        trigger_kind="manual",
        trigger_key="manual",
        budget_usd=Decimal(5),
    )
    db_session.add(run)
    await db_session.flush()
    step = WorkflowStep(tenant_id=tenant.id, run_id=run.id, node_id="a", status="running")
    db_session.add(step)
    await db_session.flush()
    settings = Settings.model_validate(
        {"database": {"url": "postgresql+asyncpg://postgres:postgres@localhost/test"}}
    )
    items = await check_backend(
        db_session,
        CheckContext(platform="discord", agent_id="agent-1", shared_mode=False, settings=settings),
        tenant_id=tenant.id,
        agent=checked_name,
        target="gemini",
    )
    assert any(
        item.kind == "claimed_work" and item.ref == str(step.id) and item.verdict == "breaks"
        for item in items
    )
    assert any(item.kind == "workflow_step" and item.verdict == "unknown" for item in items)


async def test_signed_server_workspace_refusal_is_listed_as_unknown(
    db_session: AsyncSession,
) -> None:
    door = DoorServer.model_validate(
        {
            "name": "records",
            "url": "https://records.example/mcp",
            "issuer": "issuer",
            "audience": "records",
            "agents": ["Agent One"],
            "workspaces": ["discord:elsewhere"],
            "channel_scoped": False,
            "door": {"tools": [["read_record", "read"]]},
        }
    )
    facts = await signed_pack_facts(
        (door,),
        workspace="discord:here",
        agent="Agent One",
        agent_id=uuid.uuid4(),
        relay_url="https://example.test/mcp",
    )
    assert facts == (("records", False, "workspace_not_allowed"),)
    tenant = await make_tenant(db_session)
    items = await check_backend(
        db_session,
        CheckContext(platform="discord", agent_id="agent-1", shared_mode=False, packs=facts),
        tenant_id=tenant.id,
        agent="Agent One",
        target="gemini",
    )
    pack = next(item for item in items if item.kind == "pack")
    assert pack.verdict == "unknown"
    assert "workspace_not_allowed" in pack.reason and "rehearse on staging" in pack.reason
