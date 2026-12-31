"""A switch inventory names real work and does not guess future admission."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from daimon.core._models import LongJobRecord, Routine, ThreadLease, WorkflowRun, WorkflowStep
from daimon.core.backend_check import (
    CHECK_KIND_LABELS,
    CHECK_REASON_LABELS,
    CheckContext,
    CheckIdentity,
    CheckItem,
    accepted_items,
    check_backend,
    check_blocks,
    complete_rows,
    plain_check_item,
    unreadable_rows,
)
from daimon.core.config import Settings
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.db import read_only_snapshot
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import (
    agent_backends,
    agent_chat_conversations,
    mux_state,
    watches,
    workflows,
)
from daimon.core.stores.agent_rekey import open_agent_work
from daimon.core.stores.domain import (
    AgentBackendRevision,
    AgentSandboxPin,
    ContinuationReason,
    FeatureTarget,
    pin_json,
)
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.routines import claim_due_fireable, release_unstarted_slot
from daimon.core.stores.task_continuations import record_continuation
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_routine,
    make_tenant,
    make_thread_session,
)
from daimon.testing.settings_mock import bare_settings
from mux.contracts.config import ConfigRevision
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.profiles import PERSISTENT_WORKSPACE, backend_selection
from mux.state.lease import Slot
from sqlalchemy import event, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


def test_plain_check_rows_hide_internal_values() -> None:
    import ast
    import re
    from pathlib import Path

    source = Path(__file__).parents[1] / "daimon/core/backend_check.py"
    literal_kinds = {
        call.args[1].value
        for call in ast.walk(ast.parse(source.read_text()))
        if isinstance(call, ast.Call)
        and isinstance(call.func, ast.Name)
        and call.func.id == "row"
        and len(call.args) > 1
        and isinstance(call.args[1], ast.Constant)
        and isinstance(call.args[1].value, str)
    }
    assert literal_kinds <= CHECK_KIND_LABELS.keys()
    writer = Path(__file__).parents[1] / "daimon/core/channel_backend.py"
    refusal_codes = {
        call.args[0].value
        for call in ast.walk(ast.parse(writer.read_text()))
        if isinstance(call, ast.Call)
        and isinstance(call.func, ast.Name)
        and call.func.id == "AgentBackendRefused"
        and call.args
        and isinstance(call.args[0], ast.Constant)
        and isinstance(call.args[0].value, str)
    }
    assert refusal_codes <= CHECK_REASON_LABELS.keys()

    for kind in CHECK_KIND_LABELS:
        for code in CHECK_REASON_LABELS:
            shown = plain_check_item(
                CheckItem(
                    "jobs",
                    kind,
                    "private_job_creation",
                    "breaks",
                    f"model None; settings {{'source': None}}; "
                    f"profile openai.persistent_workspace; refused ({code}) [{code}].",
                )
            )
            assert not re.search(r"None|[{}'_]|[\[(][a-z]+_[a-z_]+[\])]", shown), (
                kind,
                code,
                shown,
            )


def _context(
    tenant_id: uuid.UUID,
    *,
    platform: str,
    agent_id: str,
    agent_name: str = "Agent One",
    planned_backend: str | None = None,
    settings: Settings | None = None,
    now: datetime | None = None,
) -> CheckContext:
    planned = (
        AgentBackendRevision(
            tenant_id=tenant_id,
            agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id),
            local=1,
            backend=planned_backend,
            agent_name=agent_name,
            preview_digest="preview",
            digest="digest",
            previous_local=None,
            created_at=datetime.now(UTC),
        )
        if planned_backend is not None
        else None
    )
    return CheckContext(
        platform=platform,
        identity=CheckIdentity.of(
            tenant_id, routing_name=agent_name, agent_id=agent_id, names=(agent_name,)
        ),
        settings=settings,
        planned=planned,
        now=now,
    )


async def test_saved_routine_lists_its_place_and_unknown_admission(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    row = await make_routine(db_session, tenant=tenant, agent_id="agent-1", agent_name="Agent One")
    items = await check_backend(
        db_session,
        _context(tenant.id, platform="discord", agent_id="agent-1", planned_backend="gemini"),
        tenant_id=tenant.id,
        target="gemini",
    )
    routine = next(item for item in items if item.kind == "routine" and item.ref == str(row.id))
    assert routine.verdict == "unknown"
    assert "place not set:place not set" in routine.reason
    assert "How this job will start could not be read" in routine.reason
    assert "provider now" in routine.reason
    assert any(item.kind == "provider_storage" and item.verdict == "changes" for item in items)


@pytest.mark.parametrize(("backend", "refused"), [("gemini", True), ("openai", False)])
async def test_saved_shared_mode_asks_the_live_shared_thread_rule(
    db_session: AsyncSession, backend: str, refused: bool
) -> None:
    tenant = await make_tenant(db_session)
    context = _context(tenant.id, platform="discord", agent_id="agent-1", planned_backend=backend)
    assert context.planned is not None
    context = replace(context, planned=context.planned.model_copy(update={"thread_mode": "shared"}))
    items = await check_backend(db_session, context, tenant_id=tenant.id, target=backend)
    mode = next(item for item in items if item.kind == "thread_mode")
    assert (mode.verdict == "breaks") is refused
    if refused:
        assert check_blocks(accepted_items([mode], {"thread_mode"}))


@pytest.mark.parametrize(
    ("backend", "with_opt_in"),
    [("openai", False), ("openai", True), ("gemini", False)],
)
async def test_saved_job_without_admission_inputs_stays_unknown(
    db_session: AsyncSession, backend: str, with_opt_in: bool
) -> None:
    tenant = await make_tenant(db_session)
    routine = await make_routine(
        db_session, tenant=tenant, agent_id="agent-1", agent_name="Agent One"
    )
    if with_opt_in:
        await set_feature_value(
            db_session,
            tenant_id=tenant.id,
            target=FeatureTarget("agent", agent_id="agent-1"),
            key="routine_sandbox_tools",
            value="on",
            set_by=None,
            surface="cli",
            pin=pin_json(AgentSandboxPin("agent-1", "anthropic")),
        )
    items = await check_backend(
        db_session,
        _context(tenant.id, platform="discord", agent_id="agent-1", planned_backend=backend),
        tenant_id=tenant.id,
        target=backend,
    )
    job = next(item for item in items if item.section == "jobs" and item.ref == str(routine.id))
    assert job.verdict == "unknown"
    assert "How this job will start could not be read" in job.reason
    assert check_blocks(accepted_items([job], {"routine"}))


@pytest.mark.parametrize(
    ("guardrail_off", "settings_present"),
    [
        (True, True),
        (False, True),
        (True, False),
    ],
)
async def test_job_pin_without_admission_inputs_stays_unknown(
    db_session: AsyncSession,
    guardrail_off: bool,
    settings_present: bool,
) -> None:
    tenant = await make_tenant(db_session)
    routine = await make_routine(
        db_session, tenant=tenant, agent_id="agent-1", agent_name="Agent One"
    )
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("agent", agent_id="agent-1"),
        key="routine_sandbox_tools",
        value="on",
        set_by=None,
        surface="cli",
        pin=pin_json(AgentSandboxPin("agent-1", "Workspace", provider="openai")),
    )
    if guardrail_off:
        await set_feature_value(
            db_session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="unattended_capabilities",
            value="off",
            set_by=None,
            surface="cli",
        )
    items = await check_backend(
        db_session,
        _context(
            tenant.id,
            platform="discord",
            agent_id="agent-1",
            planned_backend="openai",
            settings=Settings.model_validate(
                {"database": {"url": "postgresql+asyncpg://postgres:postgres@localhost/test"}}
            )
            if settings_present
            else None,
        ),
        tenant_id=tenant.id,
        target="openai",
    )
    job = next(item for item in items if item.section == "jobs" and item.ref == str(routine.id))
    assert job.verdict == "unknown"
    assert "How this job will start could not be read" in job.reason
    assert check_blocks([job])


async def test_claimed_job_keeps_its_agent_name_after_the_agent_is_recreated(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    now = datetime.now(UTC)
    routine = await make_routine(
        db_session,
        tenant=tenant,
        agent_id="retired-agent",
        agent_name="Agent One",
        next_fire_at=now,
    )
    assert [row.id for row in await claim_due_fireable(db_session, now=now, limit=1)] == [
        routine.id
    ]
    items = await check_backend(
        db_session,
        _context(tenant.id, platform="discord", agent_id="new-agent"),
        tenant_id=tenant.id,
        target="gemini",
    )
    assert any(
        item.kind == "claimed_work" and item.ref == str(routine.id) and item.verdict == "breaks"
        for item in items
    )


@pytest.mark.parametrize(
    ("backend", "channel_choices", "enabled", "expected_job", "expected_creation"),
    [
        ("openai", True, True, "unknown", "breaks"),
        ("openai", False, True, "unknown", "breaks"),
        ("anthropic", True, True, "unknown", "listed"),
        ("anthropic", False, True, "unknown", "listed"),
        ("openai", True, False, "listed", "breaks"),
        ("openai", False, False, "listed", "breaks"),
        ("anthropic", True, False, "listed", "listed"),
        ("anthropic", False, False, "listed", "listed"),
    ],
)
async def test_private_job_without_owner_account_is_unknown_and_cannot_be_accepted(
    db_session: AsyncSession,
    backend: str,
    channel_choices: bool,
    enabled: bool,
    expected_job: str,
    expected_creation: str,
) -> None:
    tenant = await make_tenant(db_session)
    agent_uuid = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-1")
    routine = await make_routine(db_session, tenant=tenant, agent_id="agent-1")
    await db_session.execute(
        update(Routine)
        .where(Routine.id == routine.id)
        .values(
            private=True,
            destination_kind="dm",
            destination_id="owner-1",
            created_by_user_id="owner-1",
            source_provenance_known=True,
            source_channel_id="room",
            enabled=enabled,
        )
    )
    proposed = AgentBackendRevision(
        tenant_id=tenant.id,
        agent_id=agent_uuid,
        local=1,
        backend=backend,
        agent_name="Agent One",
        preview_digest="after",
        digest="after",
        previous_local=None,
        created_at=datetime.now(UTC),
    )
    settings = bare_settings()
    settings = settings.model_copy(
        update={"turn": settings.turn.model_copy(update={"channel_backends": channel_choices})}
    )
    items = await check_backend(
        db_session,
        CheckContext(
            platform=tenant.platform,
            identity=CheckIdentity.of(
                tenant.id, routing_name="Agent One", agent_id="agent-1", names=("Agent One",)
            ),
            planned=proposed,
            settings=settings,
        ),
        tenant_id=tenant.id,
        target=backend,
    )
    saved_rows = [item for item in items if item.ref == str(routine.id) and item.section == "jobs"]
    assert saved_rows, [item for item in items if item.section == "jobs"]
    saved = saved_rows[0]
    creation = next(item for item in items if item.section == "private_job_creation")
    assert creation.verdict == expected_creation
    assert saved.verdict == expected_job
    assert "can save a private job" in creation.reason
    if not enabled:
        assert "this private job is switched off." in saved.reason
    if expected_job == "unknown":
        assert "The owner has no saved account here." in saved.reason
        assert not accepted_items([saved], {"private-job-create", "private_job"})[0].accepted
        assert check_blocks([saved])
        assert (
            await find_platform_principal(
                db_session, tenant_id=tenant.id, platform=tenant.platform, external_id="owner-1"
            )
            is None
        )


@pytest.mark.parametrize(("backend", "allowed"), [("openai", False), ("anthropic", True)])
async def test_private_job_creation_checks_agent_without_saved_job(
    db_session: AsyncSession, backend: str, allowed: bool
) -> None:
    tenant = await make_tenant(db_session)
    items = await check_backend(
        db_session,
        _context(tenant.id, platform=tenant.platform, agent_id="agent-1", planned_backend=backend),
        tenant_id=tenant.id,
        target=backend,
    )
    creation = next(item for item in items if item.section == "private_job_creation")
    assert creation.verdict == ("listed" if allowed else "breaks")
    assert "can save a private job" in creation.reason
    assert accepted_items([creation], {"private-job-create"})[0].accepted is not allowed


async def test_private_job_creation_is_listed_when_target_is_refused(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    context = _context(tenant.id, platform=tenant.platform, agent_id="agent-1")
    items = await check_backend(
        db_session,
        CheckContext(
            platform=context.platform,
            identity=context.identity,
            target_refusal="model_not_offered",
        ),
        tenant_id=tenant.id,
        target="openai",
    )
    assert [(item.kind, item.verdict) for item in items if item.section == "target"] == [
        ("target", "breaks")
    ]
    creation = next(item for item in items if item.section == "private_job_creation")
    assert creation.verdict == "listed"
    assert creation.reason == "Not checked because the target was refused."
    storage = next(item for item in items if item.section == "storage")
    assert storage.verdict == "listed"
    assert storage.reason == "Not checked because the target was refused."
    interrupted = unreadable_rows(
        RuntimeError("later reader failed"), completed=frozenset(item.section for item in items)
    )
    assert not any(item.section == "storage" for item in interrupted)


async def test_job_with_unknown_thread_parent_lists_current_refusal_without_provider(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    routine = await make_routine(db_session, tenant=tenant)
    await db_session.execute(
        update(Routine)
        .where(Routine.id == routine.id)
        .values(destination_kind="thread", destination_id="thread-1", channel_id=None)
    )
    items = await check_backend(
        db_session,
        _context(tenant.id, platform="slack", agent_id="agent-1", planned_backend="openai"),
        tenant_id=tenant.id,
        target="openai",
    )
    job = next(item for item in items if item.kind == "routine" and item.ref == str(routine.id))
    assert job.verdict == "listed"
    assert "destination room could not be found" in job.reason
    assert "provider now" not in job.reason


async def test_job_provider_uses_workspace_platform_and_saved_channel(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    routine = await make_routine(db_session, tenant=tenant, channel_id="room")
    channel = ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id="room")
    await mux_state.put_config_revision(
        db_session,
        ConfigRevision.create(channel, 1, backend_selection("openai")),
        origin="channel",
    )
    items = await check_backend(
        db_session,
        _context(tenant.id, platform="slack", agent_id="agent-1", planned_backend="gemini"),
        tenant_id=tenant.id,
        target="gemini",
    )
    job = next(item for item in items if item.kind == "routine" and item.ref == str(routine.id))
    assert job.verdict == "unknown"
    assert "provider now openai" in job.reason


def test_incomplete_claimed_read_cannot_say_none_or_be_accepted() -> None:
    rows = complete_rows("claimed_work", [], complete=False)
    assert [(item.verdict, item.reason) for item in rows] == [
        ("unknown", "Some saved information could not be read; run again.")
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
        _context(tenant.id, platform="discord", agent_id="agent-1", planned_backend="openai"),
        tenant_id=tenant.id,
        target="openai",
    )
    pending = [item for item in items if item.section == "pending_wakes" and item.kind != "read"]
    assert len(pending) == 4
    assert {item.verdict for item in pending} == {"listed", "breaks"}
    assert all("provider at fire" not in item.reason for item in pending)
    assert {item.kind for item in pending} == {"wake", "timer-wake"}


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
            planned_backend="openai",
            now=now + timedelta(days=2),
        ),
        tenant_id=tenant.id,
        target="openai",
    )
    watched = next(
        item for item in items if item.kind == "watch_item" and item.ref == str(watch.id)
    )
    assert watched.verdict == "listed"
    assert "fired 0 times" in watched.reason and "past end date yes" in watched.reason

    conversation = next(item for item in items if item.kind == "conversation_count")
    assert conversation.verdict == "listed"
    assert "1 conversation still in use" in conversation.reason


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
    thread = await make_thread_session(
        db_session, tenant=tenant, ma_agent_id="agent-1", channel_id="c1"
    )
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
        _context(tenant.id, platform="discord", agent_id="agent-1"),
        tenant_id=tenant.id,
        target="gemini",
    )
    claimed = [item for item in items if item.kind == "claimed_work" and item.verdict == "breaks"]
    assert any(item.ref == str(routine.id) for item in claimed)
    replies = [item for item in items if item.kind == "running-reply"]
    assert len(replies) == 1 and replies[0].verdict == "breaks"
    assert "discord thread" in replies[0].reason
    assert not check_blocks(accepted_items(replies, {"running-reply"}))
    assert check_blocks(accepted_items(claimed, {"claimed_work"}))
    assert await open_agent_work(db_session, tenant_id=tenant.id, agent_id="agent-1") >= 1


async def test_returned_routine_slot_does_not_block(
    db_session: AsyncSession,
) -> None:
    from daimon.core.stores.backend_check import list_claimed_agent_work

    tenant = await make_tenant(db_session)
    now = datetime.now(UTC)
    routine = await make_routine(
        db_session,
        tenant=tenant,
        agent_id="agent-1",
        agent_name="Agent One",
        next_fire_at=now,
    )
    claimed = await claim_due_fireable(db_session, now=now, limit=1)
    assert [row.id for row in claimed] == [routine.id]
    assert await release_unstarted_slot(db_session, claimed[0])
    work, incomplete = await list_claimed_agent_work(
        db_session, tenant_id=tenant.id, agent_id="agent-1", agent_name="Agent One"
    )
    assert not incomplete
    assert not any(item.kind == "routine_fire" and item.ref == str(routine.id) for item in work)
    assert await open_agent_work(db_session, tenant_id=tenant.id, agent_id="agent-1") == 0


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
        _context(tenant.id, platform="discord", agent_id="agent-1"),
        tenant_id=tenant.id,
        target="gemini",
    )
    assert any(item.kind == "thread_binding" and item.verdict == "listed" for item in items)
    assert any(item.kind == "room_pin" and item.ref == "unused" for item in items)
    assert any(item.kind == "running-reply" and item.verdict == "breaks" for item in items)
    await create_thread_session(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        channel_id="room",
        thread_id="room-thread",
        account_id=account.id,
        ma_session_id="session-for-lease",
        ma_agent_id="agent-1",
    )
    await db_session.execute(
        update(ThreadLease)
        .where(ThreadLease.tenant_id == tenant.id)
        .values(active={"invalid": "lease"})
    )
    from daimon.core.stores.backend_check import list_running_replies

    claims, incomplete = await list_running_replies(db_session, tenant_id=tenant.id)
    assert not incomplete
    assert len(claims) == 1 and claims[0].unreadable


async def test_running_agent_chat_blocks_and_other_chats_change(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    now = datetime.now(UTC)
    running_id, idle_id = uuid.uuid4(), uuid.uuid4()
    for conversation_id in (running_id, idle_id):
        await agent_chat_conversations.create(
            db_session,
            conversation_id=conversation_id,
            tenant_id=tenant.id,
            account_id=account.id,
            external_user_id="owner",
            agent_id="agent-1",
            agent_name="Agent One",
            platform="cli",
            channel_id="agent-chat",
            surface="cli",
            personal_memory=False,
            billing_exempt=None,
            agent_revision="old",
            title=None,
            now=now,
        )
    assert await agent_chat_conversations.begin_turn(
        db_session,
        tenant_id=tenant.id,
        conversation_id=running_id,
        turn_id="turn-1",
        message="hello",
        now=now,
    )
    items = await check_backend(
        db_session,
        _context(tenant.id, platform="discord", agent_id="agent-1", planned_backend="openai"),
        tenant_id=tenant.id,
        target="openai",
    )
    assert any(
        item.kind == "claimed_work" and item.ref == str(running_id) and item.verdict == "breaks"
        for item in items
    )
    assert not any(item.kind == "claimed_work" and item.ref == str(idle_id) for item in items)
    assert any(
        item.kind == "agent_chat_changes" and item.verdict == "changes" and "1 other" in item.reason
        for item in items
    )
    context = _context(tenant.id, platform="discord", agent_id="agent-1", planned_backend="openai")
    unchanged = await check_backend(
        db_session,
        replace(context, current=context.planned),
        tenant_id=tenant.id,
        target="openai",
    )
    assert not any(item.kind == "agent_chat_changes" for item in unchanged)


async def test_running_replies_skip_expired_pages_and_cover_other_platforms(
    db_session: AsyncSession,
) -> None:
    from daimon.core.stores.backend_check import list_running_replies

    tenant = await make_tenant(db_session)
    now = datetime.now(UTC)
    for index in range(505):
        old = await mux_state.acquire_lease(
            db_session,
            Slot(
                thread=ThreadRef(
                    channel=ChannelRef(
                        tenant_id=str(tenant.id), platform="discord", channel_id="room"
                    ),
                    thread_id=f"old-{index}",
                ),
                account_id=None,
            ),
            holder="worker",
            turn_id=f"old-{index}",
            clock=mux_state.fixed_clock(now - timedelta(days=1)),
            ttl=timedelta(seconds=1),
        )
        if index % 2 == 0:
            await mux_state.release_lease(db_session, old)
    held = await mux_state.acquire_lease(
        db_session,
        Slot(
            thread=ThreadRef(
                channel=ChannelRef(tenant_id=str(tenant.id), platform="web", channel_id="chat"),
                thread_id="current",
            ),
            account_id=None,
        ),
        holder="worker",
        turn_id="current",
        clock=mux_state.database_clock,
        ttl=timedelta(minutes=5),
    )
    await db_session.execute(
        update(ThreadLease)
        .where(ThreadLease.tenant_id == tenant.id, ThreadLease.thread_id == "current")
        .values(id=uuid.UUID(int=(1 << 128) - 1))
    )
    await db_session.flush()
    rows, incomplete = await list_running_replies(db_session, tenant_id=tenant.id)
    assert not incomplete
    assert [(row.platform, row.thread_id, row.unreadable) for row in rows] == [
        ("web", "current", False)
    ]
    await mux_state.release_lease(db_session, held)
    rows, incomplete = await list_running_replies(db_session, tenant_id=tenant.id)
    assert rows == [] and not incomplete


async def test_running_reply_uses_the_snapshot_when_lease_is_renewed(
    db_session: AsyncSession, db_nullpool_engine: AsyncEngine
) -> None:
    from daimon.core.stores.backend_check import list_running_replies

    tenant = await make_tenant(db_session)
    slot = Slot(
        thread=ThreadRef(
            channel=ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id="room"),
            thread_id="snapshot-thread",
        ),
        account_id=None,
    )
    lease = await mux_state.acquire_lease(
        db_session,
        slot,
        holder="worker",
        turn_id="reply",
        clock=mux_state.database_clock,
        ttl=timedelta(minutes=5),
    )
    await db_session.commit()
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with read_only_snapshot(sessions) as reader:
        await reader.scalar(text("SELECT count(*) FROM thread_lease"))
        async with sessions() as writer:
            await mux_state.renew_lease(
                writer, lease, clock=mux_state.database_clock, ttl=timedelta(minutes=10)
            )
            await writer.commit()
        future = lease.expires_at + timedelta(seconds=1)

        def move_wall_clock(conn, cursor, statement, parameters, context, executemany):
            if "clock_timestamp()" in statement:
                return (
                    statement.replace(
                        "clock_timestamp()", f"CAST('{future.isoformat()}' AS timestamptz)"
                    ),
                    parameters,
                )
            return statement, parameters

        event.listen(
            db_nullpool_engine.sync_engine, "before_cursor_execute", move_wall_clock, retval=True
        )
        try:
            assert (
                await mux_state.current_lease(
                    reader, slot, lock=False, clock=mux_state.database_clock
                )
                == "expired"
            )
            rows, incomplete = await list_running_replies(reader, tenant_id=tenant.id)
        finally:
            event.remove(db_nullpool_engine.sync_engine, "before_cursor_execute", move_wall_clock)
        assert not incomplete
        assert [(row.platform, row.thread_id, row.unreadable) for row in rows] == [
            ("discord", "snapshot-thread", False)
        ]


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
            _context(tenant.id, platform="discord", agent_id="agent-1"),
            tenant_id=tenant.id,
            target=target,
        )
        found = next(
            item for item in items if item.kind == "claimed_work" and item.ref == str(job.id)
        )
        assert found.verdict == "breaks"
        assert "long job is running" in found.reason


@pytest.mark.parametrize(
    ("agent_choice", "spec_default", "checked_name", "step_word"),
    [
        ("agent-one", "Agent One", "Agent One", "listed"),
        (None, "Agent One", "Agent One", "listed"),
        (None, None, "default", "listed"),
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
