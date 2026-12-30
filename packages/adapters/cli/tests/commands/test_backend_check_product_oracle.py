"""Compare switch inventory claims with the real switch and fire readers."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal

from anthropic import AsyncAnthropic
from daimon.adapters.cli.commands.agents import _backend_check_identity
from daimon.core.authz import Subject
from daimon.core.backend_check import CheckContext, CheckIdentity, CheckItem, check_backend
from daimon.core.channel_backend import (
    AgentBackendService,
    BackendActor,
    BackendAgent,
    load_backend_agent,
)
from daimon.core.fire.subject import routine_subject
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.routine_provider import routine_fire_provider
from daimon.core.routine_sandbox import pinned_opt_in, provider_pin_matches_provider
from daimon.core.rule_views import is_routine_parent_unknown
from daimon.core.stores import mux_state
from daimon.core.stores.domain import (
    AgentBackendRevision,
    AgentSandboxPin,
    FeatureTarget,
    SandboxPin,
    TenantRow,
    pin_json,
    stored_pin,
)
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.routines import (
    claim_due_fireable,
    complete_claim,
    create_routine,
    lock_unfinished_claim,
)
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_routine,
    make_tenant,
)
from daimon.testing.ma_models import ma_agent
from mux.contracts.config import DEFAULT_BACKEND
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.profiles import MANAGED_AGENTS
from mux.state.lease import Slot
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@dataclass(frozen=True)
class SavedState:
    label: str
    saved_backend: str | None
    target: str
    pin_tier: Literal["agent", "routine"] | None = None
    job_route: Literal["follow", "kept", "refused"] | None = None


async def _check_then_write(
    sessions: async_sessionmaker[AsyncSession],
    tenant: TenantRow,
    agent: BackendAgent,
    actor: BackendActor,
    service: AgentBackendService,
    *,
    source_id: str,
    name: str,
    target: str,
    current: AgentBackendRevision | None,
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
            ),
            tenant_id=tenant.id,
            target=target,
        )
    saved = await service.set_backend(agent, target, expected, actor)
    assert saved.model_dump(exclude={"created_at"}) == proposed.model_dump(exclude={"created_at"})
    return items, proposed, saved


async def test_switch_check_agrees_with_product_on_generated_saved_states(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    provider_keys: None,
) -> None:
    """The writer, fire resolver and sandbox pin decide what the check may claim."""
    states = (
        SavedState("unsaved same provider", None, "anthropic"),
        SavedState("unsaved different provider", None, "openai"),
        SavedState("saved same provider", "openai", "openai"),
        SavedState("saved different provider", "openai", "gemini"),
        SavedState("agent pin follows", None, "openai", "agent", "follow"),
        SavedState("agent pin kept", None, "openai", "agent", "kept"),
        SavedState("routine pin follows", None, "openai", "routine", "follow"),
        SavedState("routine pin kept", None, "openai", "routine", "kept"),
        SavedState("refused destination with pin", None, "openai", "routine", "refused"),
        SavedState("refused destination without pin", None, "openai", None, "refused"),
    )
    mismatches: list[str] = []
    for state in states:
        tenant = await make_tenant(db_session)
        account = await make_account(db_session, tenant=tenant)
        source_id = "agent-one"
        name = "Agent One"
        agent = BackendAgent(
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=source_id),
            name=name,
            configuration_digest="saved-state",
        )
        actor = BackendActor(tenant.id, account.id, Subject(is_admin=True))
        service = AgentBackendService(db_session_factory, enabled=True)
        current = (
            await service.set_backend(agent, state.saved_backend, 0, actor)
            if state.saved_backend is not None
            else None
        )
        routine = None
        before_matches = None
        if state.job_route is not None:
            if state.job_route == "kept":
                principal = await make_platform_principal(
                    db_session, tenant=tenant, platform=tenant.platform, external_id="owner"
                )
            routine = await create_routine(
                db_session,
                tenant_id=tenant.id,
                created_by_user_id="owner",
                agent_id=source_id,
                agent_name=name,
                cron_expr="0 9 * * *",
                timezone_="UTC",
                trigger_message="report",
                destination_kind="thread" if state.job_route != "follow" else None,
                destination_id="thread" if state.job_route != "follow" else None,
                channel_id=None if state.job_route == "refused" else "room",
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
            if state.pin_tier is not None:
                pin = (
                    AgentSandboxPin(source_id, "default")
                    if state.pin_tier == "agent"
                    else SandboxPin(source_id, 1, "environment", datetime(2026, 1, 1, tzinfo=UTC))
                )
                await set_feature_value(
                    db_session,
                    tenant_id=tenant.id,
                    target=FeatureTarget(
                        state.pin_tier,
                        agent_id=source_id if state.pin_tier == "agent" else None,
                        routine_id=routine.id if state.pin_tier == "routine" else None,
                    ),
                    key="routine_sandbox_tools",
                    value="on",
                    set_by=None,
                    surface="cli",
                    pin=pin_json(pin),
                )
                if state.job_route != "refused":
                    subject = routine_subject(routine)
                    before_provider = await routine_fire_provider(
                        db_session, subject, platform=tenant.platform, home=subject.home_channel_id
                    )
                    chosen = await pinned_opt_in(db_session, routine, tenant.platform)
                    assert chosen is not None
                    chosen_pin = stored_pin(chosen)
                    assert chosen_pin is not None
                    before_matches = provider_pin_matches_provider(chosen_pin, before_provider)
        items, _proposed, saved = await _check_then_write(
            db_session_factory,
            tenant,
            agent,
            actor,
            service,
            source_id=source_id,
            name=name,
            target=state.target,
            current=current,
        )
        target = next(item for item in items if item.section == "target")
        if target.verdict != "listed":
            mismatches.append(f"{state.label}: target {target.verdict}, writer saved {saved.local}")
        if routine is not None:
            job = next(
                item for item in items if item.section == "jobs" and item.ref == str(routine.id)
            )
            refused = is_routine_parent_unknown(routine_subject(routine))
            if refused and (job.verdict != "listed" or "parent_unknown" not in job.reason):
                mismatches.append(f"{state.label}: refused job {job}")
            if state.pin_tier is not None:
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
                    async with db_session_factory() as session:
                        subject = routine_subject(routine)
                        after_provider = await routine_fire_provider(
                            session, subject, platform=tenant.platform, home=subject.home_channel_id
                        )
                        chosen = await pinned_opt_in(session, routine, tenant.platform)
                    assert chosen is not None
                    chosen_pin = stored_pin(chosen)
                    assert chosen_pin is not None
                    after_matches = provider_pin_matches_provider(chosen_pin, after_provider)
                    expected_word = "changes" if before_matches != after_matches else "listed"
                if shown.verdict != expected_word:
                    mismatches.append(
                        f"{state.label}: opt-in {shown.verdict}, live {expected_word}"
                    )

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
    actor = BackendActor(tenant.id, account.id, Subject(is_admin=True))
    service = AgentBackendService(db_session_factory, enabled=True)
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
                assert await lock_unfinished_claim(db_session, open_row) is not None
            items, _proposed, current = await _check_then_write(
                db_session_factory,
                tenant,
                agent,
                actor,
                service,
                source_id=source_id,
                name=name,
                target="openai",
                current=current,
            )
            claim_rows = [item for item in items if item.section == "claimed_work"]
            shown_open = (
                any(
                    item.verdict == "breaks" and item.ref == str(open_row.id) for item in claim_rows
                )
                if open_row is not None
                else any(item.verdict == "breaks" for item in claim_rows)
            )
            if shown_open != has_open_claim or any(
                item.verdict == "unknown" for item in claim_rows
            ):
                mismatches.append(
                    f"{finished_count} finished, open {has_open_claim}: "
                    f"claimed rows {[(item.verdict, item.ref) for item in claim_rows]}"
                )
            if open_row is not None:
                await complete_claim(db_session, open_row)

    # Two callers can share a thread but hold different per-caller slots.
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
        actor = BackendActor(tenant.id, alice.id, Subject(is_admin=True))
        service = AgentBackendService(db_session_factory, enabled=True)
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
        items, _proposed, _saved = await _check_then_write(
            db_session_factory,
            tenant,
            agent,
            actor,
            service,
            source_id=source_id,
            name=agent.name,
            target="openai",
            current=None,
        )
        product_lease = await mux_state.current_lease(db_session, slot, lock=False)
        assert isinstance(product_lease, tuple)
        alice_slot = Slot(thread=thread, account_id=None if shared_slot else str(alice.id))
        alice_lease = await mux_state.current_lease(db_session, alice_slot, lock=False)
        live_blocked = isinstance(alice_lease, tuple)
        shown_blocked = any(
            item.verdict == "breaks" and item.kind == "claimed_work"
            for item in items
            if item.section == "claimed_work"
        )
        if shown_blocked != live_blocked:
            mismatches.append(
                f"lease shared={shared_slot}, channel={lease_channel}: "
                f"check blocks {shown_blocked}, "
                f"caller's slot blocks {live_blocked}"
            )

    # A partial SDK record can still identify the real agent even when it cannot
    # supply a complete source specification for a preview.
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    actual = ma_agent(tenant_id=tenant.id, name="Research", id="agent-source-less")
    actual.metadata["daimon_name"] = "Research"
    actual = actual.model_copy(update={"created_at": None})
    async with AsyncAnthropic(api_key="offline") as client:
        loaded = await load_backend_agent(
            client,
            db_session_factory,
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
    service = AgentBackendService(db_session_factory, enabled=True)
    actor = BackendActor(tenant.id, account.id, Subject(is_admin=True))
    async with db_session_factory() as session:
        proposed = await service.plan_revision(session, loaded, "openai", 0, "set")
        items = await check_backend(
            session,
            CheckContext(platform=tenant.platform, identity=identity, planned=proposed),
            tenant_id=tenant.id,
            target="openai",
        )
    await service.set_backend(loaded, "openai", 0, actor)
    from daimon.core.stores.thread_sessions import list_recent_live_sessions_for_agent

    product_sessions, incomplete = await list_recent_live_sessions_for_agent(
        db_session, tenant_id=tenant.id, agent_ids={actual.id}
    )
    assert not incomplete and len(product_sessions) == 1
    shown_count = next(item for item in items if item.kind == "conversation_count")
    if "1 live conversations" not in shown_count.reason:
        mismatches.append(f"source-less agent: check {shown_count.reason}, live count 1")
    assert not mismatches, "\n".join(mismatches)
