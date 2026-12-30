"""Compare switch inventory claims with the real switch and fire readers."""

from __future__ import annotations

import ast
import uuid
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from typing import Literal, cast

import httpx
import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaEnvironment, BetaManagedAgentsAgent
from daimon.adapters.cli.commands.agents import _backend_check_identity, agents_backend_change
from daimon.adapters.cli.commands.mcp_signed_pairs import signed_pairs_for_agent
from daimon.adapters.cli.tenant import TenantSelector
from daimon.core.authz import Subject
from daimon.core.backend_check import (
    ACCEPTABLE_KINDS,
    CheckContext,
    CheckIdentity,
    CheckItem,
    check_backend,
    read_backend_inventory,
)
from daimon.core.channel_backend import (
    NO_CAPTURE,
    AgentBackendRefused,
    AgentBackendService,
    AgentSettings,
    BackendActor,
    BackendAgent,
    load_backend_agent,
    make_backend_service,
    revision_selection,
)
from daimon.core.config import Settings
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.db import read_only_session_factory
from daimon.core.errors import StoreError
from daimon.core.fire.subject import routine_subject
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.provider_routine import with_routine_sandbox
from daimon.core.provider_switch_rules import (
    provider_dm_binding_enabled,
    wake_profile_supported,
    watch_report_supported,
)
from daimon.core.routine_provider import routine_fire_provider, routine_fire_resolution
from daimon.core.routine_sandbox import (
    RoutineSandbox,
    pinned_opt_in,
    provider_pin_matches_run_agent,
)
from daimon.core.rule_views import is_routine_parent_unknown
from daimon.core.scope import DeploymentDefault, ResolvedConfig
from daimon.core.signed_server_access import list_refusal
from daimon.core.stores import (
    agent_backends,
    agent_chat_conversations,
    mux_state,
    thread_models,
    watches,
    workflows,
)
from daimon.core.stores.agent_backends import revision_view
from daimon.core.stores.agent_rekey import open_agent_work
from daimon.core.stores.domain import (
    AgentBackendRevision,
    AgentSandboxPin,
    FeatureTarget,
    HostRule,
    SandboxPin,
    TenantRow,
    pin_json,
    stored_pin,
)
from daimon.core.stores.feature_values import get_feature_value, set_feature_value
from daimon.core.stores.routines import (
    agent_may_hold_private_job,
    claim_due_fireable,
    complete_claim,
    create_routine,
    lock_unfinished_claim,
    private_job_save_allowed,
)
from daimon.core.stores.task_continuations import record_continuation
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.turn.admission import Admission
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.runtimes import require_shared_agent_thread
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_routine,
    make_tenant,
)
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.selfhosted_offer import offer_hosted_models
from daimon.testing.workflows import (
    _publish as publish_test_workflow,  # pyright: ignore[reportPrivateUsage]
)
from mux.contracts.config import DEFAULT_BACKEND, ConfigRevision
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.profiles import MANAGED_AGENTS, backend_selection
from mux.state.lease import Slot
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from rich.console import Console
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from ..harness import build_cli_runtime


@dataclass(frozen=True)
class SavedState:
    label: str
    saved_backend: str | None
    target: str
    pin_tier: Literal["agent", "routine"] | None = None
    job_route: Literal["follow", "kept", "refused", "dm", "private", "pinned"] | None = None
    wake_reason: Literal["timer", "job_finished"] | None = None
    watch: bool = False
    shared_mode: bool = False
    inventory: bool = False
    pin_provider: str | None = None
    guardrail_off: bool = False
    recreated: bool = False
    agent_profile: str | None = None


def emitted_row_kinds(source: str) -> set[str]:
    """Find literal row kinds, including the wake kind selected by a branch."""
    tree = ast.parse(source)

    def branch_values(value: ast.expr) -> set[str]:
        if isinstance(value, ast.IfExp):
            return branch_values(value.body) | branch_values(value.orelse)
        if isinstance(value, ast.Constant) and isinstance(value.value, str):
            return {value.value}
        return set()

    kinds = {
        call.args[1].value
        for call in ast.walk(tree)
        if isinstance(call, ast.Call)
        and isinstance(call.func, ast.Name)
        and call.func.id == "row"
        and len(call.args) > 1
        and isinstance(call.args[1], ast.Constant)
        and isinstance(call.args[1].value, str)
    }
    dynamic_names = {
        call.args[1].id
        for call in ast.walk(tree)
        if isinstance(call, ast.Call)
        and isinstance(call.func, ast.Name)
        and call.func.id == "row"
        and len(call.args) > 1
        and isinstance(call.args[1], ast.Name)
    }
    for assignment in ast.walk(tree):
        if not isinstance(assignment, ast.Assign):
            continue
        if any(
            isinstance(target, ast.Name) and target.id in dynamic_names
            for target in assignment.targets
        ):
            kinds.update(branch_values(assignment.value))
    return kinds


def test_row_kind_guard_sees_all_branches() -> None:
    source = (
        'kind = "first" if allowed else "second"\nrow("wakes", kind, "ref", "listed", "reason")'
    )
    assert emitted_row_kinds(source) == {"first", "second"}


def _agent_router(actual: BetaManagedAgentsAgent, environment: BetaEnvironment) -> MARouter:
    router = MARouter()
    router.add(
        "GET",
        rf"/v1/agents/{actual.id}",
        lambda *_: httpx.Response(200, json=actual.model_dump(mode="json")),
    )
    router.add(
        "GET",
        rf"/v1/environments/{environment.id}",
        lambda *_: httpx.Response(200, json=environment.model_dump(mode="json")),
    )
    router.add("GET", r"/v1/agents", lambda *_: list_response([actual.model_dump(mode="json")]))
    router.add(
        "GET", r"/v1/environments", lambda *_: list_response([environment.model_dump(mode="json")])
    )
    return router


async def _check_then_write(
    sessions: async_sessionmaker[AsyncSession],
    tenant: TenantRow,
    agent: BackendAgent,
    service: AgentBackendService,
    *,
    source_id: str,
    name: str,
    target: str,
    current: AgentBackendRevision | None,
    settings: Settings,
) -> tuple[list[CheckItem], AgentBackendRevision, AgentBackendRevision]:
    expected = current.local if current else 0
    async with sessions() as session:
        proposed = await service.plan_revision(session, agent, target, expected, "set")
        items = await check_backend(
            session,
            CheckContext(
                platform=tenant.platform,
                identity=CheckIdentity.of(
                    tenant.id, routing_name=name, agent_id=source_id, names=(name,)
                ),
                current=current,
                planned=proposed,
                settings=settings,
            ),
            tenant_id=tenant.id,
            target=target,
        )
    actual = ma_agent(tenant_id=tenant.id, name=name, id=source_id)
    environment = ma_environment(tenant_id=tenant.id, name="Workspace")
    router = _agent_router(actual, environment)
    async with build_fake_anthropic(router.dispatch) as client:
        runtime = replace(
            build_cli_runtime(sessions, anthropic=client, settings=settings),
            deployment_default=DeploymentDefault(agent_name=name, environment_name="Workspace"),
        )
        await agents_backend_change(
            rt=runtime,
            console=Console(file=StringIO()),
            name=name,
            backend=target,
            yes=True,
            as_json=False,
            selector=TenantSelector(tenant_id=str(tenant.id)),
        )
    saved = await service.current(agent)
    assert saved is not None
    async with sessions() as session:
        persisted = await service.current(agent)
        repeated = await service.plan_revision(session, agent, target, saved.local, "set")
    assert persisted == saved
    assert repeated == saved, "a re-run of the same target must leave its revision unchanged"
    return items, proposed, saved


async def test_switch_check_agrees_with_product_on_generated_saved_states(
    db_session: AsyncSession,
    db_nullpool_engine: AsyncEngine,
    provider_keys: None,
) -> None:
    """The writer, fire resolver and sandbox pin decide what the check may claim."""
    states = (
        SavedState("unsaved same provider", None, "anthropic"),
        SavedState("unsaved different provider", None, "openai"),
        SavedState("saved same provider", "openai", "openai"),
        SavedState("saved different provider", "openai", "gemini"),
        SavedState("agent pin follows", None, "openai", "agent", "follow"),
        SavedState(
            "target pin with tools off",
            None,
            "openai",
            "agent",
            "follow",
            pin_provider="openai",
            guardrail_off=True,
        ),
        SavedState(
            "recreated agent with old pin",
            None,
            "openai",
            "routine",
            "follow",
            pin_provider="openai",
            recreated=True,
        ),
        SavedState("job needs a sandbox", None, "openai", None, "follow"),
        SavedState("job uses provider tools", None, "gemini", None, "follow"),
        SavedState("pinned channel job", None, "gemini", None, "pinned"),
        SavedState(
            "channel profile governs job",
            "openai",
            "gemini",
            None,
            "pinned",
            agent_profile="openai.conversation_only",
        ),
        SavedState("agent pin kept", None, "openai", "agent", "kept"),
        SavedState("routine pin follows", None, "openai", "routine", "follow"),
        SavedState("routine pin kept", None, "openai", "routine", "kept"),
        SavedState("refused destination with pin", None, "openai", "routine", "refused"),
        SavedState("refused destination without pin", None, "openai", None, "refused"),
        SavedState("DM binding allowed", None, "anthropic", None, "dm"),
        SavedState("DM binding", None, "openai", None, "dm"),
        SavedState("saved private job", None, "openai", None, "private"),
        SavedState("saved private job allowed", None, "anthropic", None, "private"),
        SavedState("timer wake allowed", None, "anthropic", None, "follow", "timer"),
        SavedState("timer wake in kept thread", None, "openai", None, "kept", "timer"),
        SavedState("long job wake allowed", None, "anthropic", None, None, "job_finished"),
        SavedState("long job wake refused", None, "openai", None, None, "job_finished"),
        SavedState("watch allowed", None, "anthropic", None, None, None, True),
        SavedState("watch at target", None, "openai", None, None, None, True),
        SavedState("shared mode refused", "anthropic", "gemini", shared_mode=True),
        SavedState("shared mode allowed", "anthropic", "openai", shared_mode=True),
        SavedState("other saved work", "anthropic", "openai", inventory=True),
    )
    mismatches: list[str] = []
    seen_kinds: set[str] = set()
    seen_words: dict[str, set[str]] = {}

    def record(rows: list[CheckItem]) -> None:
        for item in rows:
            seen_kinds.add(item.kind)
            seen_words.setdefault(item.kind, set()).add(item.verdict)

    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://postgres:postgres@localhost/test"},
            "anthropic": {"api_key": "offline-owned"},
            "cli": {"local_user": "operator"},
            "turn": {"path": "mux", "channel_backends": True, "agent_backends": True},
        }
    )
    for state in states:
        tenant = await make_tenant(db_session)
        account = await make_account(db_session, tenant=tenant)
        source_id = "agent-one"
        routine_agent_id = "retired-agent" if state.recreated else source_id
        name = "Agent One"
        agent = BackendAgent(
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=source_id),
            name=name,
            configuration_digest="saved-state",
        )
        actor = BackendActor(tenant.id, account.id, Subject(is_admin=True))
        await db_session.commit()
        service = AgentBackendService(sessions, enabled=True)
        current = (
            await service.set_backend(
                agent,
                state.saved_backend,
                0,
                actor,
                settings=AgentSettings(thread_mode="shared") if state.shared_mode else None,
            )
            if state.saved_backend is not None
            else None
        )
        if state.agent_profile is not None:
            assert current is not None
            async with sessions.begin() as session:
                current = await agent_backends.put_revision(
                    session,
                    tenant_id=tenant.id,
                    agent_id=agent.agent_id,
                    local=current.local + 1,
                    backend=current.backend,
                    model=current.model,
                    profile=state.agent_profile,
                    digest="saved-profile",
                    previous_local=current.local,
                    agent_name=name,
                    preview_digest="saved-profile",
                )
        routine = None
        running_chat_id: uuid.UUID | None = None
        idle_chat_id: uuid.UUID | None = None
        if state.job_route is not None:
            if state.job_route in ("kept", "dm", "private"):
                principal = await make_platform_principal(
                    db_session, tenant=tenant, platform=tenant.platform, external_id="1001"
                )
            routine = await create_routine(
                db_session,
                tenant_id=tenant.id,
                created_by_user_id="1001",
                agent_id=routine_agent_id,
                agent_name=name,
                cron_expr="0 9 * * *",
                timezone_="UTC",
                trigger_message="report",
                destination_kind=(
                    "thread"
                    if state.job_route in ("kept", "refused")
                    else "dm"
                    if state.job_route in ("dm", "private")
                    else None
                ),
                destination_id=(
                    "thread"
                    if state.job_route in ("kept", "refused")
                    else "1001"
                    if state.job_route in ("dm", "private")
                    else None
                ),
                channel_id=None if state.job_route == "refused" else "room",
                private=state.job_route == "private",
                source_channel_id="room" if state.job_route == "private" else None,
                source_provenance_known=True if state.job_route == "private" else None,
            )
            if state.job_route == "kept":
                await mux_state.put_binding(
                    db_session,
                    ProviderBinding(
                        id=f"binding-{tenant.id}",
                        thread=ThreadRef(
                            channel=ChannelRef(
                                tenant_id=str(tenant.id),
                                platform=tenant.platform,
                                channel_id="room",
                            ),
                            thread_id="thread",
                        ),
                        provider=DEFAULT_BACKEND,
                        profile=MANAGED_AGENTS.profile_id,
                        native_refs={"session": f"session-{tenant.id}"},
                        generation=1,
                        config_revision=0,
                        legacy_account_id=str(principal.account_id),
                    ),
                    expected_generation=0,
                )
            if state.job_route == "pinned":
                await mux_state.put_config_revision(
                    db_session,
                    ConfigRevision.create(
                        ChannelRef(
                            tenant_id=str(tenant.id),
                            platform=tenant.platform,
                            channel_id="room",
                        ),
                        1,
                        backend_selection("openai"),
                    ),
                    origin="channel",
                )
            if state.pin_tier is not None:
                pin = (
                    AgentSandboxPin(
                        routine_agent_id,
                        "Workspace",
                        provider=state.pin_provider or DEFAULT_BACKEND,
                    )
                    if state.pin_tier == "agent"
                    else SandboxPin(
                        routine_agent_id,
                        1,
                        "environment",
                        datetime(2026, 1, 1, tzinfo=UTC),
                        provider=state.pin_provider or DEFAULT_BACKEND,
                    )
                )
                await set_feature_value(
                    db_session,
                    tenant_id=tenant.id,
                    target=FeatureTarget(
                        state.pin_tier,
                        agent_id=routine_agent_id if state.pin_tier == "agent" else None,
                        routine_id=routine.id if state.pin_tier == "routine" else None,
                    ),
                    key="routine_sandbox_tools",
                    value="on",
                    set_by=None,
                    surface="cli",
                    pin=pin_json(pin),
                )
            if state.guardrail_off:
                await set_feature_value(
                    db_session,
                    tenant_id=tenant.id,
                    target=FeatureTarget("workspace"),
                    key="unattended_capabilities",
                    value="off",
                    set_by=None,
                    surface="cli",
                )
        if state.wake_reason is not None:
            await record_continuation(
                db_session,
                tenant_id=tenant.id,
                platform=tenant.platform,
                parent_channel_id="room",
                thread_id="thread" if state.job_route == "kept" else "ch:room",
                requester_account_id=account.id,
                requester_external_user_id="owner",
                target_ma_agent_id=source_id,
                target_name=name,
                reason=state.wake_reason,
                available_at=datetime.now(UTC) + timedelta(hours=1),
                idempotency_key=uuid.uuid4(),
            )
        if state.watch:
            watch_owner = await make_platform_principal(
                db_session, tenant=tenant, platform=tenant.platform, external_id="1001"
            )
            await create_thread_session(
                db_session,
                tenant_id=tenant.id,
                platform=tenant.platform,
                channel_id="room",
                thread_id="thread",
                account_id=watch_owner.account_id,
                ma_session_id=f"watch-session-{tenant.id}",
                ma_agent_id=source_id,
            )
            binding = ContinuationRequest(
                tenant_id=tenant.id,
                platform=tenant.platform,
                parent_channel_id="room",
                thread_id="thread",
                requester_account_id=watch_owner.account_id,
                requester_external_user_id="1001",
                target_ma_agent_id=source_id,
                target_name=name,
                requested_work=None,
                reason="watch_fired",
                idempotency_key=uuid.uuid4(),
            )
            await watches.register_callback_watch(
                db_session,
                binding,
                instructions="Report",
                lifetime=timedelta(days=1),
                now=datetime.now(UTC),
            )
        if state.inventory:
            assert current is not None
            channel = ChannelRef(
                tenant_id=str(tenant.id), platform=tenant.platform, channel_id="pinned-room"
            )
            await mux_state.put_config_revision(
                db_session,
                ConfigRevision.create(channel, 1, backend_selection("openai")),
                origin="channel",
            )
            agent_channel = ChannelRef(
                tenant_id=str(tenant.id), platform=tenant.platform, channel_id="agent-room"
            )
            await mux_state.put_config_revision(
                db_session,
                ConfigRevision.create(agent_channel, 1, backend_selection("anthropic")),
                origin="agent",
                agent_revision=current,
            )
            principal = await make_platform_principal(
                db_session, tenant=tenant, platform=tenant.platform, external_id="reader"
            )
            await mux_state.put_binding(
                db_session,
                ProviderBinding(
                    id=f"saved-binding-{tenant.id}",
                    thread=ThreadRef(channel=agent_channel, thread_id="shared-room"),
                    provider=DEFAULT_BACKEND,
                    profile=MANAGED_AGENTS.profile_id,
                    native_refs={"session": f"session-{tenant.id}"},
                    generation=1,
                    config_revision=1,
                ),
                expected_generation=0,
            )
            await create_thread_session(
                db_session,
                tenant_id=tenant.id,
                platform=tenant.platform,
                channel_id=agent_channel.channel_id,
                thread_id="shared-room",
                account_id=principal.account_id,
                ma_session_id=f"model-session-{tenant.id}",
                ma_agent_id=source_id,
            )
            await thread_models.set_thread_model(
                db_session,
                tenant_id=tenant.id,
                platform=tenant.platform,
                thread_id="shared-room",
                model="claude-sonnet-4-5",
            )
            now = datetime.now(UTC)
            for suffix in ("running", "idle"):
                conversation_id = uuid.uuid4()
                if suffix == "running":
                    running_chat_id = conversation_id
                else:
                    idle_chat_id = conversation_id
                await agent_chat_conversations.create(
                    db_session,
                    conversation_id=conversation_id,
                    tenant_id=tenant.id,
                    account_id=account.id,
                    external_user_id="owner",
                    agent_id=source_id,
                    agent_name=name,
                    platform="cli",
                    channel_id="agent-chat",
                    surface="cli",
                    personal_memory=False,
                    billing_exempt=None,
                    agent_revision="old",
                    title=None,
                    now=now,
                )
                if suffix == "running":
                    assert await agent_chat_conversations.begin_turn(
                        db_session,
                        tenant_id=tenant.id,
                        conversation_id=conversation_id,
                        turn_id="held-turn",
                        message="hello",
                        now=now,
                    )
            valid_spec = {
                "schema": "daimon.workflow/v1",
                "name": "Hourly",
                "start": "a",
                "nodes": {
                    "a": {"kind": "agent", "agent": name, "instructions": "Read", "next": "f"},
                    "f": {"kind": "finish", "output": "done"},
                },
            }
            for spec in (valid_spec, {"invalid": True}):
                workflow_id = await publish_test_workflow(
                    db_session, tenant.id, account.id, {**spec, "name": f"Hourly {len(spec)}"}, None
                )
                await workflows.set_status(
                    db_session, tenant_id=tenant.id, workflow_id=workflow_id, status="active"
                )
        await db_session.commit()
        items, _proposed, saved = await _check_then_write(
            sessions,
            tenant,
            agent,
            service,
            source_id=source_id,
            name=name,
            target=state.target,
            current=current,
            settings=settings,
        )
        record(items)
        target = next(item for item in items if item.section == "target")
        if target.verdict != "listed":
            mismatches.append(f"{state.label}: target {target.verdict}, writer saved {saved.local}")
        before_backend = current.backend if current is not None else DEFAULT_BACKEND
        storage = [item for item in items if item.section == "storage"]
        storage_changed = saved.backend != before_backend
        expected_storage = ["changes"] if storage_changed else []
        if [item.verdict for item in storage] != expected_storage:
            mismatches.append(
                f"{state.label}: storage {[(item.verdict, item.reason) for item in storage]}, "
                f"committed {before_backend} -> {saved.backend}"
            )
        async with sessions() as session:
            creation_allowed = await agent_may_hold_private_job(
                session, tenant_id=tenant.id, agent_id=source_id, agent_name=name
            )
        creation = next(item for item in items if item.section == "private_job_creation")
        if (creation.verdict == "breaks") != (not creation_allowed):
            mismatches.append(
                f"{state.label}: private-job kind {creation.verdict}, live {creation_allowed}"
            )
        selection = revision_selection(saved)
        assert selection is not None
        if state.shared_mode:
            mode = next(item for item in items if item.kind == "thread_mode")
            try:
                require_shared_agent_thread(selection.profile, shared=True, agent_choice=True)
            except AdmissionDenied:
                expected_mode = "breaks"
            else:
                expected_mode = "listed"
            if mode.verdict != expected_mode:
                mismatches.append(
                    f"{state.label}: shared mode {mode.verdict}, live {expected_mode}"
                )
        if state.inventory:
            assert running_chat_id is not None and idle_chat_id is not None
            async with sessions() as session:
                running_chat = await agent_chat_conversations.get(
                    session, tenant_id=tenant.id, conversation_id=running_chat_id
                )
                idle_chat = await agent_chat_conversations.get(
                    session, tenant_id=tenant.id, conversation_id=idle_chat_id
                )
            assert running_chat is not None and idle_chat is not None
            claimed_rows = [item for item in items if item.kind == "claimed_work"]
            if (running_chat.status == "running") != any(
                item.ref == str(running_chat_id) and item.verdict == "breaks"
                for item in claimed_rows
            ):
                mismatches.append(f"{state.label}: running chat claim {claimed_rows}")
            changes = [item for item in items if item.kind == "agent_chat_changes"]
            if (idle_chat.agent_revision != saved.digest and idle_chat.status != "running") != bool(
                changes
            ):
                mismatches.append(f"{state.label}: other chat changes {changes}")
            for kind in (
                "room_pin",
                "thread_binding",
                "thread_model",
                "shared_thread",
                "step",
                "workflow",
            ):
                if not any(item.kind == kind for item in items):
                    mismatches.append(f"{state.label}: missing {kind} inventory")
        if state.wake_reason is not None:
            live_supported = wake_profile_supported(selection.profile, state.wake_reason)
            kind = "timer-wake" if state.wake_reason == "timer" else "long-job-wake"
            shown = next(
                item for item in items if item.section == "pending_wakes" and item.kind == kind
            )
            if (shown.verdict == "breaks") != (not live_supported):
                mismatches.append(f"{state.label}: {kind} {shown.verdict}, live {live_supported}")
        if state.watch:
            live_supported = watch_report_supported(selection.profile)
            shown = next(
                item for item in items if item.section == "watches" and item.kind == "watch"
            )
            if (shown.verdict == "breaks") != (not live_supported):
                mismatches.append(f"{state.label}: watch {shown.verdict}, live {live_supported}")
        if state.job_route in ("dm", "private"):
            live_supported = provider_dm_binding_enabled(
                saved.backend, settings, profile=selection.profile
            )
            shown = next(
                item for item in items if item.section == "jobs" and item.kind == "dm-signing"
            )
            if (shown.verdict == "breaks") != (not live_supported):
                mismatches.append(
                    f"{state.label}: DM binding {shown.verdict}, live {live_supported}"
                )
        if routine is not None:
            job = next(
                item for item in items if item.section == "jobs" and item.ref == str(routine.id)
            )
            refused = is_routine_parent_unknown(routine_subject(routine))
            if refused and (job.verdict != "listed" or "parent_unknown" not in job.reason):
                mismatches.append(f"{state.label}: refused job {job}")
            elif not refused:
                async with sessions() as session:
                    subject = routine_subject(routine)
                    after_provider = await routine_fire_provider(
                        session, subject, platform=tenant.platform, home=subject.home_channel_id
                    )
                    private_allowed = (
                        await private_job_save_allowed(session, routine)
                        if routine.private
                        else True
                    )
                if job.verdict != "unknown" and f"after {after_provider}" not in job.reason:
                    mismatches.append(
                        f"{state.label}: job provider row {job.reason}, live {after_provider}"
                    )
                if (job.verdict == "breaks") != (not private_allowed) and routine.private:
                    mismatches.append(
                        f"{state.label}: saved private job {job.verdict}, live {private_allowed}"
                    )
                if routine.enabled and not routine.private:
                    async with sessions() as session:
                        chosen = await pinned_opt_in(session, routine, tenant.platform)
                    actual = ma_agent(tenant_id=tenant.id, name=name, id=source_id)
                    environment = ma_environment(tenant_id=tenant.id, name="Workspace")
                    router = _agent_router(actual, environment)
                    async with sessions() as session:
                        fire_choice = await routine_fire_resolution(
                            session, routine_subject(routine), platform=tenant.platform
                        )
                    live_revision = (
                        fire_choice.revision
                        if isinstance(fire_choice.revision, ConfigRevision)
                        else ConfigRevision.create(
                            ChannelRef(
                                tenant_id=str(tenant.id),
                                platform=tenant.platform,
                                channel_id="room",
                            ),
                            1,
                            backend_selection(after_provider),
                        )
                    )
                    admission = Admission(
                        account_id=account.id,
                        agent=actual,
                        environment=environment,
                        config=ResolvedConfig(),
                        backend_revision=live_revision,
                        backend_revision_origin="agent",
                    )

                    async def on_drift() -> None:
                        return None

                    sandbox = (
                        RoutineSandbox(stored_pin(chosen), on_drift=on_drift)
                        if chosen is not None and stored_pin(chosen) is not None
                        else None
                    )
                    async with build_fake_anthropic(router.dispatch) as client:
                        deps = cast(
                            TurnDeps,
                            SimpleNamespace(
                                anthropic=client, sessionmaker=sessions, settings=settings
                            ),
                        )
                        try:
                            await with_routine_sandbox(
                                deps,
                                admission,
                                sandbox,
                                tenant_id=tenant.id,
                                platform=tenant.platform,
                            )
                        except AdmissionDenied:
                            expected_job = "breaks"
                        else:
                            expected_job = "listed"
                    if fire_choice.revision is None:
                        expected_job = "unknown"
                    if job.verdict != expected_job:
                        mismatches.append(
                            f"{state.label}: job tools {job.verdict}, live {expected_job}"
                        )
            if state.pin_tier is not None:
                async with sessions() as session:
                    stored = await get_feature_value(
                        session,
                        tenant_id=tenant.id,
                        target=FeatureTarget(
                            state.pin_tier,
                            agent_id=routine_agent_id if state.pin_tier == "agent" else None,
                            routine_id=routine.id if state.pin_tier == "routine" else None,
                        ),
                        key="routine_sandbox_tools",
                    )
                assert stored is not None
                stored_provider = stored_pin(stored)
                assert stored_provider is not None
                shown = next(
                    item
                    for item in items
                    if item.section == "opt_ins"
                    and item.kind == "job_opt_in"
                    and item.ref == str(routine.id)
                )
                if refused:
                    expected_word = "listed"
                else:
                    async with sessions() as session:
                        subject = routine_subject(routine)
                        after_provider = await routine_fire_provider(
                            session, subject, platform=tenant.platform, home=subject.home_channel_id
                        )
                        chosen = await pinned_opt_in(session, routine, tenant.platform)
                    assert chosen is not None
                    chosen_pin = stored_pin(chosen)
                    assert chosen_pin is not None
                    after_matches = provider_pin_matches_run_agent(
                        chosen_pin, after_provider, source_id
                    )
                    expected_word = "listed" if after_matches else "changes"
                if shown.verdict != expected_word:
                    mismatches.append(
                        f"{state.label}: opt-in {shown.verdict}, live {expected_word}"
                    )
                value_row = next(
                    item
                    for item in items
                    if item.section == "opt_ins"
                    and item.kind == "sandbox_opt_in"
                    and item.ref == str(routine.id if state.pin_tier == "routine" else source_id)
                )
                if refused and state.pin_tier == "routine":
                    value_expected = "listed"
                else:
                    provider = saved.backend if state.pin_tier == "agent" else after_provider
                    value_expected = (
                        "listed"
                        if provider_pin_matches_run_agent(stored_provider, provider, source_id)
                        else "changes"
                    )
                if value_row.verdict != value_expected:
                    mismatches.append(
                        f"{state.label}: stored opt-in {value_row.verdict}, live {value_expected}"
                    )

    # A refused target still has an inventory, and the real writer refuses it.
    tenant = await make_tenant(db_session)
    await db_session.commit()
    disabled = settings.model_copy(
        update={"turn": settings.turn.model_copy(update={"channel_backends": False})}
    )
    actual = ma_agent(tenant_id=tenant.id, name="Refused Agent", id="agent-refused")
    environment = ma_environment(tenant_id=tenant.id, name="Workspace")
    disabled_agent = BackendAgent(
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=actual.id),
        name=actual.name,
        configuration_digest="disabled-target",
    )
    read_service = make_backend_service(
        read_only_session_factory(sessions),
        disabled.turn,
        capture_source=NO_CAPTURE,
        deployment=disabled,
    )
    with pytest.raises(AgentBackendRefused) as preview_refusal:
        await read_service.preview(disabled_agent, "openai")
    async with sessions() as session:
        refused_rows = await check_backend(
            session,
            CheckContext(
                platform=tenant.platform,
                identity=CheckIdentity.of(
                    tenant.id,
                    routing_name=actual.name,
                    agent_id=actual.id,
                    names=(actual.name,),
                ),
                target_refusal=preview_refusal.value.reason,
                settings=disabled,
            ),
            tenant_id=tenant.id,
            target="openai",
        )
    record(refused_rows)
    async with build_fake_anthropic(_agent_router(actual, environment).dispatch) as client:
        runtime = replace(
            build_cli_runtime(sessions, anthropic=client, settings=disabled),
            deployment_default=DeploymentDefault(
                agent_name=actual.name, environment_name="Workspace"
            ),
        )
        with pytest.raises(StoreError, match="Model backend selection is disabled"):
            await agents_backend_change(
                rt=runtime,
                console=Console(file=StringIO()),
                name=actual.name,
                backend="openai",
                yes=True,
                as_json=False,
                selector=TenantSelector(tenant_id=str(tenant.id)),
            )
    if [
        (item.kind, item.verdict, item.reason) for item in refused_rows if item.section == "target"
    ] != [("target", "breaks", preview_refusal.value.reason)]:
        mismatches.append("refused target: writer refused but check did not")

    # A host rule saved with the agent survives the proposed change. Both the
    # check's preview and the real writer must refuse the proposed provider.
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    source_id = "host-held-agent"
    name = "Host Held Agent"
    await offer_hosted_models(
        db_session,
        tenant.id,
        {"gateway/a": [{"slug": "acme-ai", "name": "Acme", "no_retention": True}]},
    )
    await db_session.commit()
    agent = BackendAgent(
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=source_id),
        name=name,
        configuration_digest="host-held",
    )
    actor = BackendActor(tenant.id, account.id, Subject(is_admin=True))
    service = AgentBackendService(sessions, enabled=True, deployment=settings)
    current = await service.set_backend(
        agent,
        "selfhosted",
        0,
        actor,
        model="gateway/a",
        settings=AgentSettings(hosts=HostRule(no_retention=True)),
    )
    async with sessions() as session:
        with pytest.raises(AgentBackendRefused) as refused:
            await service.preview(agent, "openai")
        assert refused.value.reason == "hosts_other_provider"
        host_rows = await check_backend(
            session,
            CheckContext(
                platform=tenant.platform,
                identity=CheckIdentity.of(
                    tenant.id, routing_name=name, agent_id=source_id, names=(name,)
                ),
                current=current,
                target_refusal=refused.value.reason,
                settings=settings,
            ),
            tenant_id=tenant.id,
            target="openai",
        )
    record(host_rows)
    actual = ma_agent(tenant_id=tenant.id, name=name, id=source_id)
    environment = ma_environment(tenant_id=tenant.id, name="Workspace")
    async with build_fake_anthropic(_agent_router(actual, environment).dispatch) as client:
        runtime = replace(
            build_cli_runtime(sessions, anthropic=client, settings=settings),
            deployment_default=DeploymentDefault(agent_name=name, environment_name="Workspace"),
        )
        with pytest.raises(AgentBackendRefused) as writer_refused:
            await agents_backend_change(
                rt=runtime,
                console=Console(file=StringIO()),
                name=name,
                backend="openai",
                yes=True,
                as_json=False,
                selector=TenantSelector(tenant_id=str(tenant.id)),
            )
    shown_target = [item for item in host_rows if item.section == "target"]
    if [(item.verdict, item.reason) for item in shown_target] != [
        ("breaks", writer_refused.value.reason)
    ]:
        mismatches.append(f"host rule: check {shown_target}, writer {writer_refused.value.reason}")

    # A claim is work still held by the scheduler. Finished executions are not claims.
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    source_id = "agent-one"
    name = "Agent One"
    agent = BackendAgent(
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=source_id),
        name=name,
        configuration_digest="claim-states",
    )
    await db_session.commit()
    service = AgentBackendService(sessions, enabled=True)
    current: AgentBackendRevision | None = None
    finished_so_far = 0
    now = datetime.now(UTC)
    for finished_count in (0, 1, 501):
        new_count = finished_count - finished_so_far
        for _ in range(new_count):
            await make_routine(
                db_session,
                tenant=tenant,
                agent_id=source_id,
                agent_name=name,
                next_fire_at=now,
            )
        if new_count:
            finished = await claim_due_fireable(db_session, now=now, limit=new_count)
            assert len(finished) == new_count
            for claimed in finished:
                await complete_claim(db_session, claimed)
        finished_so_far = finished_count
        for has_open_claim in (False, True):
            open_row = None
            if has_open_claim:
                open_row = await make_routine(
                    db_session,
                    tenant=tenant,
                    agent_id=source_id,
                    agent_name=name,
                    next_fire_at=now,
                )
                opened = await claim_due_fireable(db_session, now=now, limit=1)
                assert [claim.id for claim in opened] == [open_row.id]
                open_row = opened[0]
            await db_session.commit()
            items, _proposed, current = await _check_then_write(
                sessions,
                tenant,
                agent,
                service,
                source_id=source_id,
                name=name,
                target="openai",
                current=current,
                settings=settings,
            )
            record(items)
            async with sessions() as session:
                shared_work = await open_agent_work(
                    session, tenant_id=tenant.id, agent_id=source_id
                )
                live_open = (
                    await lock_unfinished_claim(session, open_row) is not None
                    if open_row is not None
                    else False
                )
            assert shared_work == 0, "routine claims are checked by the routine store"
            claim_rows = [item for item in items if item.section == "claimed_work"]
            shown_open = (
                any(
                    item.verdict == "breaks" and item.ref == str(open_row.id) for item in claim_rows
                )
                if open_row is not None
                else any(item.verdict == "breaks" for item in claim_rows)
            )
            if shown_open != live_open or any(item.verdict == "unknown" for item in claim_rows):
                mismatches.append(
                    f"{finished_count} finished, open {has_open_claim}: "
                    f"claimed rows {[(item.verdict, item.ref) for item in claim_rows]}"
                )
            if open_row is not None:
                await complete_claim(db_session, open_row)
                await db_session.commit()

    # A running reply blocks by workspace, even when another caller or agent owns it.
    for shared_slot, lease_channel in ((False, "room"), (True, "room"), (True, "elsewhere")):
        tenant = await make_tenant(db_session)
        alice = await make_account(db_session, tenant=tenant)
        bob = await make_account(db_session, tenant=tenant)
        source_id = "agent-alice"
        agent = BackendAgent(
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=source_id),
            name="Alice Agent",
            configuration_digest="lease-states",
        )
        service = AgentBackendService(sessions, enabled=True)
        thread = ThreadRef(
            channel=ChannelRef(
                tenant_id=str(tenant.id), platform=tenant.platform, channel_id="room"
            ),
            thread_id="shared-thread",
        )
        for caller, caller_agent in ((alice, source_id), (bob, "agent-bob")):
            await create_thread_session(
                db_session,
                tenant_id=tenant.id,
                platform=tenant.platform,
                channel_id="room",
                thread_id=thread.thread_id,
                account_id=caller.id,
                ma_session_id=f"session-{caller.id}",
                ma_agent_id=caller_agent,
            )
        leased_thread = (
            thread
            if lease_channel == "room"
            else ThreadRef(
                channel=ChannelRef(
                    tenant_id=str(tenant.id),
                    platform=tenant.platform,
                    channel_id=lease_channel,
                ),
                thread_id=thread.thread_id,
            )
        )
        slot = Slot(thread=leased_thread, account_id=None if shared_slot else str(bob.id))
        await mux_state.acquire_lease(
            db_session,
            slot,
            holder="worker",
            turn_id=f"turn-{uuid.uuid4()}",
            clock=mux_state.database_clock,
            ttl=timedelta(minutes=5),
        )
        await db_session.commit()
        items, _proposed, _saved = await _check_then_write(
            sessions,
            tenant,
            agent,
            service,
            source_id=source_id,
            name=agent.name,
            target="openai",
            current=None,
            settings=settings,
        )
        record(items)
        async with sessions() as session:
            product_lease = await mux_state.current_lease(session, slot, lock=False)
            product_open = await open_agent_work(session, tenant_id=tenant.id, agent_id=source_id)
            lease_id = await session.scalar(
                text(
                    "SELECT id FROM thread_lease WHERE tenant_id = :tenant "
                    "AND platform = :platform AND channel_id = :channel "
                    "AND thread_id = :thread AND account_id IS NOT DISTINCT FROM :account"
                ),
                {
                    "tenant": tenant.id,
                    "platform": slot.thread.channel.platform,
                    "channel": slot.thread.channel.channel_id,
                    "thread": slot.thread.thread_id,
                    "account": slot.account_id,
                },
            )
        assert isinstance(product_lease, tuple)
        running = [item for item in items if item.section == "running_replies"]
        shown = [item for item in running if item.verdict == "breaks"]
        if len(shown) != 1 or shown[0].kind != "running-reply":
            mismatches.append(
                f"lease shared={shared_slot}, channel={lease_channel}: "
                f"running replies {[(item.verdict, item.kind) for item in running]}"
            )
        if product_open and str(lease_id) not in {item.ref for item in shown}:
            mismatches.append(
                f"lease shared={shared_slot}: product counted lease {lease_id} absent from check"
            )
        async with sessions() as session:
            await mux_state.release_lease(session, product_lease[0])
            await session.commit()
        async with sessions() as session:
            after = await check_backend(
                session,
                CheckContext(
                    platform=tenant.platform,
                    identity=CheckIdentity.of(
                        tenant.id, routing_name=agent.name, agent_id=source_id, names=(agent.name,)
                    ),
                    current=_saved,
                    planned=_saved,
                    settings=settings,
                ),
                tenant_id=tenant.id,
                target="openai",
            )
        if any(item.kind == "running-reply" for item in after):
            mismatches.append(f"lease shared={shared_slot}: released reply still listed")

    # A closed signed address is an exact refusal. An open inventory row says
    # nothing about whether a particular turn can use the address.
    tenant = await make_tenant(db_session, platform="discord")
    await db_session.commit()
    actual = ma_agent(
        tenant_id=tenant.id,
        name="Research",
        id="agent-signed",
        mcp_servers=[
            {
                "type": "url",
                "name": f"my-{server}",
                "url": f"https://daimon.example.com/mcp-identity/{server}",
            }
            for server in ("closed", "open")
        ],
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": f"my-{server}",
                "configs": [],
                "default_config": {
                    "enabled": True,
                    "permission_policy": {"type": "always_allow"},
                },
            }
            for server in ("closed", "open")
        ],
    )
    environment = ma_environment(tenant_id=tenant.id, name="Workspace")
    signed_settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://postgres:postgres@localhost/test"},
            "anthropic": {"api_key": "offline-owned"},
            "cli": {"local_user": "operator"},
            "turn": {"path": "mux", "channel_backends": True, "agent_backends": True},
            "mcp": {"public_url": "https://daimon.example.com/mcp"},
            "features": {"mcp_connector_relay": "on"},
            "mcp_identity": {
                "servers": [
                    {
                        "name": server,
                        "url": f"https://{server}.example.com/mcp",
                        "auth": "signed",
                        "issuer": "daimon",
                        "audience": server,
                        "workspaces": [f"{tenant.platform}:{tenant.external_id}"],
                        "agents": ["Someone Else"] if server == "closed" else ["Research"],
                    }
                    for server in ("closed", "open")
                ]
            },
        }
    )
    async with build_fake_anthropic(_agent_router(actual, environment).dispatch) as client:
        runtime = replace(
            build_cli_runtime(sessions, anthropic=client, settings=signed_settings),
            deployment_default=DeploymentDefault(
                agent_name="Research", environment_name="Workspace"
            ),
        )
        agent = await load_backend_agent(
            client,
            sessions,
            tenant_id=tenant.id,
            agent_name="Research",
            actual_agent=actual,
        )
        service = AgentBackendService(sessions, enabled=True)
        async with sessions() as session:
            proposed = await service.plan_revision(session, agent, "openai", 0, "set")
            async with revision_view(session, proposed):
                pairs = await signed_pairs_for_agent(runtime, tenant, actual, session=session)
            assert any(pair.closed is not None for pair in pairs)
            shown = await check_backend(
                session,
                CheckContext(
                    platform=tenant.platform,
                    identity=CheckIdentity.of(
                        tenant.id,
                        routing_name="Research",
                        agent_id=actual.id,
                        names=("Research",),
                    ),
                    planned=proposed,
                    settings=signed_settings,
                    signed_pairs=tuple(pairs),
                ),
                tenant_id=tenant.id,
                target="openai",
            )
            record(shown)
        assert any(item.section == "signed_servers" and item.verdict == "breaks" for item in shown)
        await agents_backend_change(
            rt=runtime,
            console=Console(file=StringIO()),
            name="Research",
            backend="openai",
            yes=True,
            as_json=False,
            selector=TenantSelector(tenant_id=str(tenant.id)),
        )
        for item in (item for item in shown if item.section == "signed_servers"):
            if item.verdict != "breaks":
                continue
            server = next(
                server
                for server in signed_settings.mcp_identity.ordinary_servers
                if server.name == item.ref
            )

            async def is_seeded() -> bool:
                return False

            live_refusal = await list_refusal(
                server,
                workspace=f"{tenant.platform}:{tenant.external_id}",
                agent_name=actual.name,
                agent_id=agent.agent_id,
                is_seeded=is_seeded,
                must_be_named=True,
            )
            if live_refusal is None:
                mismatches.append(f"signed server {item.ref}: check closed, relay allowed")
    signed_saved = await service.current(agent)
    assert signed_saved is not None
    async with sessions() as session:
        await session.execute(text("SET LOCAL search_path TO pg_catalog"))
        unread = await read_backend_inventory(
            session,
            CheckContext(
                platform=tenant.platform,
                identity=CheckIdentity.of(
                    tenant.id, routing_name="Research", agent_id=actual.id, names=("Research",)
                ),
                current=signed_saved,
                planned=signed_saved,
            ),
            tenant_id=tenant.id,
            target="openai",
        )
    assert not unread.complete
    record(unread.rows)
    assert any(
        item.verdict == "unknown" and "Could not read" in item.reason for item in unread.rows
    )
    assert not mismatches, "\n".join(mismatches)
    # Every emitted row kind needs a saved product state in this oracle.
    found_kinds = emitted_row_kinds(Path(check_backend.__code__.co_filename).read_text())
    assert found_kinds | ACCEPTABLE_KINDS <= seen_kinds
    for kind in ("thread_mode", "routine"):
        assert {"listed", "breaks"} <= seen_words[kind], (kind, seen_words[kind])
    for kind in ACCEPTABLE_KINDS - {"running-reply"}:
        assert {"listed", "breaks"} <= seen_words[kind], (kind, seen_words[kind])
    assert "breaks" in seen_words["running-reply"]


async def test_partial_agent_record_keeps_live_identity(
    db_session: AsyncSession, db_nullpool_engine: AsyncEngine, provider_keys: None
) -> None:
    # A partial SDK record can still identify the real agent even when it cannot
    # supply a complete source specification for a preview.
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    actual = ma_agent(tenant_id=tenant.id, name="Research", id="agent-source-less")
    actual.metadata["daimon_name"] = "Research"
    actual = actual.model_copy(update={"created_at": None})
    await db_session.commit()
    async with AsyncAnthropic(api_key="offline") as client:
        loaded = await load_backend_agent(
            client,
            sessions,
            tenant_id=tenant.id,
            agent_name="Research",
            actual_agent=actual,
        )
    assert loaded.source is None
    identity = _backend_check_identity(tenant.id, "Research", actual, loaded)
    await create_thread_session(
        db_session,
        tenant_id=tenant.id,
        platform=tenant.platform,
        channel_id="room",
        thread_id="source-less-thread",
        account_id=account.id,
        ma_session_id=f"session-{tenant.id}",
        ma_agent_id=actual.id,
    )
    await db_session.commit()
    service = AgentBackendService(sessions, enabled=True)
    actor = BackendActor(tenant.id, account.id, Subject(is_admin=True))
    async with sessions() as session:
        proposed = await service.plan_revision(session, loaded, "openai", 0, "set")
        items = await check_backend(
            session,
            CheckContext(platform=tenant.platform, identity=identity, planned=proposed),
            tenant_id=tenant.id,
            target="openai",
        )
    await service.set_backend(loaded, "openai", 0, actor)
    from daimon.core.stores.thread_sessions import get_thread_session_at

    async with sessions() as session:
        product_session = await get_thread_session_at(
            session,
            tenant_id=tenant.id,
            platform=tenant.platform,
            thread_id="source-less-thread",
            account_id=account.id,
            at=datetime.now(UTC),
        )
    assert product_session is not None and product_session.ma_agent_id == actual.id
    shown_count = next(item for item in items if item.kind == "conversation_count")
    assert "1 live conversations" in shown_count.reason
