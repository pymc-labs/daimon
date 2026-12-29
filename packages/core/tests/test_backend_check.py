"""A switch inventory names real work and does not guess future admission."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from daimon.core._models import LongJobRecord, TaskContinuation, WorkflowRun, WorkflowStep
from daimon.core.backend_check import (
    CheckContext,
    CheckIdentity,
    accepted_items,
    check_backend,
    check_blocks,
    complete_rows,
    signed_pack_facts,
)
from daimon.core.config import DoorServer, Settings
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import agent_backends, mux_state, watches, workflows
from daimon.core.stores.agent_rekey import open_agent_work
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
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession


def _context(
    tenant_id: uuid.UUID,
    *,
    platform: str,
    agent_id: str,
    agent_name: str = "Agent One",
    shared_mode: bool = False,
    settings: Settings | None = None,
    packs: tuple[tuple[str, bool | None, str | None], ...] = (),
    now: datetime | None = None,
) -> CheckContext:
    del shared_mode
    return CheckContext(
        platform=platform,
        identity=CheckIdentity.of(
            tenant_id, routing_name=agent_name, agent_id=agent_id, names=(agent_name,)
        ),
        settings=settings,
        packs=packs,
        now=now,
    )


async def test_saved_routine_lists_its_place_and_provider(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    row = await make_routine(db_session, tenant=tenant, agent_id="agent-1", agent_name="Agent One")
    items = await check_backend(
        db_session,
        _context(tenant.id, platform="discord", agent_id="agent-1", shared_mode=False),
        tenant_id=tenant.id,
        target="gemini",
    )
    routine = next(item for item in items if item.kind == "routine" and item.ref == str(row.id))
    assert routine.verdict == "listed"
    assert "None:None" in routine.reason
    assert "after gemini" in routine.reason
    assert "provider now" in routine.reason
    assert any(item.kind == "provider_storage" and item.verdict == "changes" for item in items)


def test_incomplete_claimed_read_cannot_say_none_or_be_accepted() -> None:
    rows = complete_rows("claimed_work", [], complete=False)
    assert [(item.verdict, item.reason) for item in rows] == [
        ("unknown", "Read was incomplete; run again.")
    ]
    assert check_blocks(accepted_items(rows, {"claimed_work"}))


async def test_pending_timer_and_wake_list_due_time_and_place(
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
        _context(tenant.id, platform="discord", agent_id="agent-1", shared_mode=False),
        tenant_id=tenant.id,
        target="openai",
    )
    pending = [item for item in items if item.section == "pending_wakes" and item.kind != "read"]
    assert len(pending) == 2
    assert {item.verdict for item in pending} == {"listed", "breaks"}
    assert all("provider at fire" in item.reason for item in pending)
    assert check_blocks(pending)


async def test_watch_and_old_conversation_are_listed(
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
    from daimon.core._models import ThreadSession

    await db_session.execute(
        update(ThreadSession)
        .where(ThreadSession.id == thread.id)
        .values(updated_at=datetime.now(UTC) - timedelta(days=30))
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
        _context(
            tenant.id,
            platform="discord",
            agent_id="agent-1",
            shared_mode=False,
            now=now + timedelta(days=2),
        ),
        tenant_id=tenant.id,
        target="selfhosted",
    )
    watched = next(item for item in items if item.kind == "watch" and item.ref == str(watch.id))
    assert watched.verdict == "listed"
    assert "fired 0" in watched.reason and "past end date True" in watched.reason

    conversation = next(item for item in items if item.kind == "conversation_count")
    assert conversation.verdict == "listed"
    assert "1 live conversations" in conversation.reason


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
        _context(tenant.id, platform="discord", agent_id="agent-1", shared_mode=False),
        tenant_id=tenant.id,
        target="gemini",
    )
    claimed = [item for item in items if item.kind == "claimed_work" and item.verdict == "breaks"]
    assert any(item.ref == str(routine.id) for item in claimed)
    assert any("thread_lease" in item.reason for item in claimed)
    assert check_blocks(accepted_items(claimed, {"claimed_work"}))
    assert await open_agent_work(db_session, tenant_id=tenant.id, agent_id="agent-1") >= 1


async def test_claimed_lister_matches_every_open_work_source_kind(
    db_session: AsyncSession,
) -> None:
    from daimon.core._models import WriteProof
    from daimon.core.stores import helper_asks, host_call_cards, turn_origins
    from daimon.core.stores.agent_rekey import open_agent_work_checks
    from daimon.core.stores.backend_check import list_claimed_agent_work
    from daimon.core.stores.domain import Role
    from daimon.testing.factories import make_task_continuation
    from sqlalchemy import insert

    from .factories.write_proofs import proof_values

    tenant = await make_tenant(db_session)
    owner = await make_account(db_session, tenant=tenant)
    principal = await make_platform_principal(
        db_session, tenant=tenant, account=owner, platform="discord", external_id="member"
    )
    agent_id = "agent-1"
    agent_uuid = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id)
    source_kinds = {kind for kind, _ in open_agent_work_checks(tenant.id, agent_id)}
    now = datetime.now(UTC)
    for kind in source_kinds:
        if kind == "write_proof":
            values = proof_values(tenant.id, owner.id, principal.id)
            values["agent_id"] = agent_uuid
            await db_session.execute(insert(WriteProof).values(**values))
        elif kind == "claimed_wake":
            wake = await make_task_continuation(
                db_session,
                tenant_id=tenant.id,
                platform="discord",
                parent_channel_id="room",
                thread_id="thread",
                requester_account_id=owner.id,
                requester_external_user_id="member",
                target_ma_agent_id=agent_id,
                target_name="Agent One",
                reason="timer",
                idempotency_key=uuid.uuid4(),
            )
            await db_session.execute(
                update(TaskContinuation)
                .where(TaskContinuation.id == wake.id)
                .values(status="claimed")
            )
        elif kind == "host_call":
            await host_call_cards.create_card(
                db_session,
                tenant_id=tenant.id,
                origin_id=uuid.uuid4(),
                requester_account_id=owner.id,
                requester_platform_user_id="member",
                platform="discord",
                channel_id="room",
                thread_id="thread",
                executing_agent_id=agent_uuid,
                executing_ma_agent_id=agent_id,
                agent_name="Agent One",
                tool_name="read",
                args_digest="digest",
                reference={},
                expires_at=now + timedelta(minutes=5),
            )
        elif kind == "helper_ask":
            origin = await turn_origins.create_origin(
                db_session,
                tenant_id=tenant.id,
                account_id=owner.id,
                platform="discord",
                parent_channel_id="room",
                thread_id="thread",
                responder_ma_agent_id=agent_id,
                responder_name="Agent One",
                configuration_target_ma_agent_id=None,
                configuration_target_name=None,
                role=Role.USER,
                sender_foreign=False,
                shared_channel=False,
                expires_at=now + timedelta(minutes=5),
                now=now,
            )
            await helper_asks.create_ask(
                db_session,
                tenant_id=tenant.id,
                origin_id=origin.id,
                helper_agent_id=agent_id,
                helper_name="Agent One",
                message="check",
                now=now,
            )
        elif kind == "long_job":
            db_session.add(
                LongJobRecord(
                    tenant_id=tenant.id,
                    owner_account_id=owner.id,
                    owner_external_user_id="member",
                    agent_id=agent_id,
                    agent_name="Agent One",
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
            )
        elif kind == "thread_lease":
            thread = await make_thread_session(db_session, tenant=tenant, ma_agent_id=agent_id)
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
        else:
            pytest.fail(f"Open-work source kind has no real-row seed: {kind}")
    await db_session.flush()
    listed, incomplete = await list_claimed_agent_work(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        agent_uuid=agent_uuid,
        agent_name="Agent One",
    )
    assert not incomplete
    assert {item.kind for item in listed} == source_kinds
    assert await open_agent_work(db_session, tenant_id=tenant.id, agent_id=agent_id) == len(
        source_kinds
    )


async def test_hosted_binding_lease_blocks_while_thread_is_listed(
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
    await mux_state.put_config_revision(
        db_session,
        ConfigRevision.create(
            ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id="unused"),
            1,
            backend_selection("openai"),
        ),
        origin="channel",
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
        _context(tenant.id, platform="discord", agent_id="agent-1", shared_mode=False),
        tenant_id=tenant.id,
        target="gemini",
    )
    assert any(item.kind == "thread_binding" and item.verdict == "listed" for item in items)
    assert any(item.kind == "room_pin" and item.ref == "unused" for item in items)
    assert any(
        item.kind == "claimed_work" and item.verdict == "breaks" and "thread_lease" in item.reason
        for item in items
    )


async def test_active_long_job_is_listed_on_every_provider(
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
            _context(tenant.id, platform="discord", agent_id="agent-1", shared_mode=False),
            tenant_id=tenant.id,
            target=target,
        )
        found = next(item for item in items if item.kind == "long_job" and item.ref == str(job.id))
        assert found.verdict == "listed"
        assert "room/thread" in found.reason


@pytest.mark.parametrize(
    ("agent_choice", "spec_default", "checked_name", "step_word"),
    [
        ("agent-one", "Agent One", "Agent One", "listed"),
        (None, "Agent One", "Agent One", "breaks"),
        (None, None, "default", "breaks"),
    ],
)
async def test_running_workflow_step_blocks_by_slug_or_default(
    db_session: AsyncSession,
    agent_choice: str | None,
    spec_default: str | None,
    checked_name: str,
    step_word: str,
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
        _context(
            tenant.id,
            platform="discord",
            agent_id="agent-1",
            agent_name=checked_name,
            shared_mode=False,
            settings=settings,
        ),
        tenant_id=tenant.id,
        target="gemini",
    )
    assert any(
        item.kind == "claimed_work" and item.ref == str(step.id) and item.verdict == "breaks"
        for item in items
    )
    steps = [item for item in items if item.kind == "step"]
    assert any(item.verdict == step_word for item in steps), steps


async def test_signed_server_workspace_refusal_breaks(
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
        identity=CheckIdentity.of(
            uuid.uuid4(), routing_name="Agent One", agent_id="agent-1", names=("Agent One",)
        ),
    )
    assert facts == (("records", False, "workspace_not_allowed"),)
    tenant = await make_tenant(db_session)
    items = await check_backend(
        db_session,
        _context(tenant.id, platform="discord", agent_id="agent-1", shared_mode=False, packs=facts),
        tenant_id=tenant.id,
        target="gemini",
    )
    pack = next(item for item in items if item.kind == "signed_server")
    assert pack.verdict == "breaks"
    assert "workspace_not_allowed" in pack.reason
