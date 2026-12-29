"""Read-only inventory for an operator considering an agent backend change.

A listed row asserts existence, not future success. Only a live refusal rule can
produce a break; an incomplete or unreadable read produces unknown.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Literal

from daimon.core.config import Settings, SignedIdentityServer
from daimon.core.continuity.timers import provider_at_fire, timer_dispatch_scope
from daimon.core.continuity.watch_turn import watch_delivery_scope
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.provider_switch_rules import (
    private_job_provider_allowed,
    provider_dm_binding_enabled,
    wake_profile_supported,
    watch_report_supported,
)
from daimon.core.routine_provider import routine_fire_provider
from daimon.core.routine_sandbox import opted_in_by_many, provider_pin_matches_provider
from daimon.core.signed_server_access import list_refusal
from daimon.core.stores.agent_backends import revision_view
from daimon.core.stores.backend_check import list_claimed_agent_work
from daimon.core.stores.domain import (
    SANDBOX_KEY,
    AgentBackendRevision,
    CompatibilityPreview,
    stored_pin,
)
from daimon.core.stores.feature_values import list_feature_values
from daimon.core.stores.long_jobs import list_agent_switch_jobs
from daimon.core.stores.mux_state import list_agent_binding_facts, list_channel_pin_facts
from daimon.core.stores.routines import list_routines_for_tenant
from daimon.core.stores.task_continuations import list_agent_switch_wakes
from daimon.core.stores.thread_models import list_agent_thread_model_choices
from daimon.core.stores.thread_sessions import list_recent_live_sessions_for_agent
from daimon.core.stores.watches import list_tenant_watches
from daimon.core.stores.workflows import get_version, list_workflows
from daimon.core.turn.runtimes import shared_agent_thread_supported
from daimon.core.workflows.lanes import agent_of
from daimon.core.workflows.preflight import (
    Place,
    default_agent_name,
    provider_refusals,
    step_provider,
)
from daimon.core.workflows.spec import AgentNode, ForEachNode, parse_spec, slug
from mux.contracts.config import DEFAULT_BACKEND
from mux.contracts.ids import Provider
from mux.profiles import backend_profile
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

Word = Literal["listed", "changes", "breaks", "unknown"]


@dataclass(frozen=True)
class Section:
    name: str
    source: str
    rule: str | None


# The closed inventory. The JSON names every section, including empty ones.
SECTIONS: tuple[Section, ...] = (
    Section("target", "service.preview without capture", "preview.allowed"),
    Section("backend", "stored agent revision", None),
    Section("storage", "operator target id", None),
    Section(
        "jobs",
        "routines and routine_fire_provider",
        "private_job_provider_allowed / provider_dm_binding_enabled",
    ),
    Section("private_job_creation", "stored agent provider", "private_job_provider_allowed"),
    Section("opt_ins", "feature values and opted_in_by_many", "provider_pin_matches_provider"),
    Section("pins_and_picks", "channel pins, bindings, explicit models", None),
    Section("pending_wakes", "continuations and provider_at_fire", "wake_profile_supported"),
    Section("watches", "watch activity", "watch_report_supported"),
    Section("workflow_steps", "live workflow versions", "provider_refusals"),
    Section("signed_servers", "mounted signed servers", "list_refusal(must_be_named=True)"),
    Section("shared_conversations", "agent bindings", "shared_agent_thread_supported"),
    Section("conversations", "live thread sessions", None),
    Section("claimed_work", "claimed-work lister", None),
)


@dataclass(frozen=True)
class CheckItem:
    section: str
    kind: str
    ref: str
    verdict: Word
    reason: str
    accepted: bool = False


@dataclass(frozen=True)
class InventoryRead:
    rows: list[CheckItem]
    complete: bool


@dataclass(frozen=True)
class CheckIdentity:
    routing_name: str
    names: tuple[str, ...]
    agent_id: str
    ids: frozenset[str]
    uuid: uuid.UUID

    @classmethod
    def of(
        cls,
        tenant_id: uuid.UUID,
        *,
        routing_name: str,
        agent_id: str,
        names: Sequence[str],
        agent_uuid: uuid.UUID | None = None,
    ) -> CheckIdentity:
        derived = agent_uuid or derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
        return cls(
            routing_name,
            tuple(dict.fromkeys((routing_name, *names))),
            agent_id,
            frozenset((agent_id, str(derived))),
            derived,
        )


@dataclass(frozen=True)
class CheckContext:
    platform: str
    identity: CheckIdentity
    current: AgentBackendRevision | None = None
    preview: CompatibilityPreview | None = None
    now: datetime | None = None
    packs: tuple[tuple[str, bool | None, str | None], ...] = ()
    settings: Settings | None = None


def row(section: str, kind: str, ref: str, word: Word, reason: str) -> CheckItem:
    return CheckItem(section, kind, ref, word, reason)


def complete_rows(section: str, rows: list[CheckItem], *, complete: bool) -> list[CheckItem]:
    """One rule for every reader: absence is printed only after a complete read."""
    if not complete:
        rows.append(row(section, "read", section, "unknown", "Read was incomplete; run again."))
    elif not rows:
        rows.append(row(section, "read", section, "listed", "None."))
    return rows


def unreadable_rows(
    error: Exception, *, completed: frozenset[str] = frozenset()
) -> list[CheckItem]:
    """An interrupted read cannot certify sections it has not completed."""
    source = "a reader"
    if isinstance(error, DBAPIError):
        source = "a database query"
        match = re.search(r'\b(?:FROM|JOIN)\s+"?([a-z_][a-z_0-9]*)', error.statement or "", re.I)
        if match is not None:
            source = match.group(1)
    return [
        row(
            section.name,
            "read",
            section.name,
            "unknown",
            f"Could not read {source} ({type(error).__name__}); "
            f"{section.name} is unconfirmed. Run again.",
        )
        for section in SECTIONS
        if section.name not in completed
    ]


async def read_backend_inventory(
    session: AsyncSession,
    context: CheckContext,
    *,
    tenant_id: uuid.UUID,
    target: Provider,
) -> InventoryRead:
    rows: list[CheckItem] = []
    try:
        await check_backend(session, context, tenant_id=tenant_id, target=target, rows=rows)
    except Exception as error:
        completed = {item.section for item in rows}
        if target == (context.current.backend if context.current else DEFAULT_BACKEND):
            completed.add("storage")
        rows.extend(unreadable_rows(error, completed=frozenset(completed)))
        return InventoryRead(rows, complete=False)
    return InventoryRead(rows, complete=not any(item.verdict == "unknown" for item in rows))


def target_rows(
    preview: CompatibilityPreview | None, current: AgentBackendRevision | None, target: Provider
) -> list[CheckItem]:
    if preview is None:
        return [
            row(
                "target",
                "target",
                target,
                "unknown",
                "Target preview could not be read; run again.",
            )
        ]
    if preview.setting_revision != (current.local if current else 0):
        return [
            row("target", "target", target, "unknown", "Backend changed while reading; run again.")
        ]
    if not preview.allowed:
        return [
            row(
                "target",
                "target",
                target,
                "breaks",
                "provider_policy: target is not allowed or configured.",
            )
        ]
    return [
        row(
            "target",
            "target",
            target,
            "listed",
            "Allowed by the workspace policy; rehearse on staging.",
        )
    ]


def proposed_revision(
    context: CheckContext, tenant_id: uuid.UUID, target: Provider, now: datetime
) -> AgentBackendRevision:
    """The unsaved row seen by the exact live readers inside revision_view."""
    selected = context.preview.target_settings if context.preview is not None else None
    profile = selected.get("profile") if selected is not None else None
    return AgentBackendRevision(
        tenant_id=tenant_id,
        agent_id=context.identity.uuid,
        local=context.current.local + 1 if context.current is not None else 1,
        backend=target,
        model=context.preview.target_model if context.preview is not None else None,
        profile=profile if isinstance(profile, str) else None,
        digest="read-only-switch-check",
        previous_local=context.current.local if context.current is not None else None,
        agent_name=context.identity.routing_name,
        preview_digest="read-only-switch-check",
        created_at=now,
    )


def accepted_items(items: list[CheckItem], accepted: set[str]) -> list[CheckItem]:
    allowed = {"watch", "private-job-create", "long-job-wake"}
    return [
        replace(item, accepted=True)
        if item.kind in accepted & allowed and item.verdict == "breaks"
        else item
        for item in items
    ]


def check_blocks(items: list[CheckItem]) -> bool:
    return any(
        item.verdict == "unknown" or (item.verdict == "breaks" and not item.accepted)
        for item in items
    )


async def signed_pack_facts(
    doors: Sequence[SignedIdentityServer],
    *,
    workspace: str,
    identity: CheckIdentity,
    seeded: bool = False,
) -> tuple[tuple[str, bool | None, str | None], ...]:
    """Use the relay's exact access-list rule for mounted servers."""

    async def is_seeded() -> bool:
        return seeded

    facts: list[tuple[str, bool | None, str | None]] = []
    for door in doors:
        refusal = await list_refusal(
            door,
            workspace=workspace,
            agent_name=identity.routing_name,
            agent_id=identity.uuid,
            is_seeded=is_seeded,
            must_be_named=True,
        )
        facts.append((door.name, refusal is None, refusal))
    return tuple(facts)


async def check_backend(
    session: AsyncSession,
    context: CheckContext,
    *,
    tenant_id: uuid.UUID,
    target: Provider,
    rows: list[CheckItem] | None = None,
) -> list[CheckItem]:
    """Read one snapshot of the closed section list without predicting a live run."""
    identity = context.identity
    now = context.now or datetime.now(UTC)
    proposed = proposed_revision(context, tenant_id, target, now)
    items = rows if rows is not None else []
    items.extend(target_rows(context.preview, context.current, target))
    current_provider = context.current.backend if context.current else DEFAULT_BACKEND
    items.append(
        row(
            "backend",
            "revision",
            identity.routing_name,
            "listed",
            f"Revision {context.current.local if context.current else 0}; "
            f"provider {current_provider}; settings "
            f"{context.current.model_dump(mode='json') if context.current else {}}.",
        )
    )
    if target != current_provider:
        items.append(
            row(
                "storage",
                "provider_storage",
                identity.routing_name,
                "changes",
                f"{target} keeps each conversation at that provider; "
                f"current provider {current_provider}.",
            )
        )

    routines = [
        routine
        for routine in await list_routines_for_tenant(session, tenant_id=tenant_id)
        if routine.agent_id in identity.ids or routine.agent_name in identity.names
    ]
    jobs: list[CheckItem] = []
    provider_after: dict[uuid.UUID, Provider] = {}
    for routine in routines:
        place = f"{routine.destination_kind}:{routine.destination_id}"
        try:
            before = await routine_fire_provider(session, routine, platform=context.platform)
            async with revision_view(session, proposed):
                after = await routine_fire_provider(session, routine, platform=context.platform)
        except (ValueError, KeyError) as error:
            jobs.append(
                row(
                    "jobs",
                    "routine",
                    str(routine.id),
                    "unknown",
                    f"{place}: provider unreadable ({type(error).__name__}).",
                )
            )
            continue
        provider_after[routine.id] = after
        facts = (
            f"{routine.name}; {place}; enabled {routine.enabled}; "
            f"private {routine.private}; provider now {before}, after {after}."
        )
        if routine.private and not private_job_provider_allowed(native=after != DEFAULT_BACKEND):
            jobs.append(
                row(
                    "jobs",
                    "private_job",
                    str(routine.id),
                    "breaks",
                    f"private_job_provider_allowed: {facts}",
                )
            )
        elif (
            routine.destination_kind == "dm"
            and context.packs
            and not provider_dm_binding_enabled(after, context.settings)
        ):
            jobs.append(
                row(
                    "jobs",
                    "dm-signing",
                    str(routine.id),
                    "breaks",
                    "provider_dm_binding_enabled: signed servers cannot bind to the owner's "
                    f"DM; {facts}",
                )
            )
        else:
            jobs.append(row("jobs", "routine", str(routine.id), "listed", facts))
    items.extend(complete_rows("jobs", jobs, complete=True))

    private_word: Word = (
        "listed" if private_job_provider_allowed(native=target != DEFAULT_BACKEND) else "breaks"
    )
    items.append(
        row(
            "private_job_creation",
            "private-job-create",
            identity.routing_name,
            private_word,
            "private_job_provider_allowed: saving a private job on this provider.",
        )
    )

    values = await list_feature_values(session, tenant_id=tenant_id, keys=[SANDBOX_KEY])
    tiers = await opted_in_by_many(session, routines, context.platform)
    opt_ins: list[CheckItem] = []
    for value in values:
        if value.value != "on" or not (
            value.tier == "agent"
            and value.agent_id in identity.ids
            or value.tier == "routine"
            and value.routine_id in {routine.id for routine in routines}
        ):
            continue
        pin = stored_pin(value)
        if pin is None:
            opt_ins.append(
                row(
                    "opt_ins",
                    "sandbox_opt_in",
                    str(value.routine_id or value.agent_id),
                    "unknown",
                    "Stored provider is unreadable.",
                )
            )
            continue
        after = provider_after.get(value.routine_id, target) if value.routine_id else target
        word: Word = "listed" if provider_pin_matches_provider(pin, after) else "changes"
        opt_ins.append(
            row(
                "opt_ins",
                "sandbox_opt_in",
                str(value.routine_id or value.agent_id),
                word,
                f"Tier {value.tier}; stored provider {pin.provider}; job provider after {after}.",
            )
        )
    for routine in routines:
        tier = tiers.get(routine.id)
        if tier is None:
            continue
        after = provider_after.get(routine.id)
        if after is None:
            opt_ins.append(
                row(
                    "opt_ins",
                    "job_opt_in",
                    str(routine.id),
                    "unknown",
                    "Job provider is unreadable.",
                )
            )
            continue
        word = (
            "changes"
            if tier == "agent" and after == current_provider and target != current_provider
            else "listed"
        )
        opt_ins.append(
            row(
                "opt_ins",
                "job_opt_in",
                str(routine.id),
                word,
                f"Job uses {tier} opt-in; job provider after {after}.",
            )
        )
    items.extend(complete_rows("opt_ins", opt_ins, complete=True))

    pins: list[CheckItem] = []
    for pin in await list_channel_pin_facts(session, tenant_id=tenant_id):
        if pin.platform == context.platform:
            pins.append(
                row(
                    "pins_and_picks",
                    "room_pin",
                    pin.channel_id,
                    "listed",
                    f"Provider {pin.provider}; room {pin.channel_id}.",
                )
            )
    bindings = await list_agent_binding_facts(session, tenant_id=tenant_id, agent_id=identity.uuid)
    for binding in bindings:
        pins.append(
            row(
                "pins_and_picks",
                "thread_binding",
                f"{binding.channel_id}/{binding.thread_id}",
                "listed",
                f"Provider {binding.provider}; origin {binding.origin}; model {binding.model}.",
            )
        )
    choices, choices_truncated = await list_agent_thread_model_choices(
        session, tenant_id=tenant_id, agent_id=identity.uuid, ma_agent_id=identity.agent_id
    )
    for choice in choices:
        pins.append(
            row(
                "pins_and_picks",
                "thread_model",
                choice.thread_id,
                "listed",
                f"Explicit model {choice.model.id} on {choice.model.provider}.",
            )
        )
    items.extend(complete_rows("pins_and_picks", pins, complete=not choices_truncated))

    wakes = await list_agent_switch_wakes(session, tenant_id=tenant_id, agent_ids=set(identity.ids))
    wake_rows: list[CheckItem] = []
    for wake in wakes[:500]:
        scope = timer_dispatch_scope(wake.platform, wake.thread_id)
        place = f"{scope} {wake.parent_channel_id}/{wake.thread_id}"
        async with revision_view(session, proposed):
            provider = await provider_at_fire(
                session,
                tenant_id=tenant_id,
                platform=wake.platform,
                channel_id=wake.parent_channel_id,
                thread_id=wake.thread_id,
                caller_id=wake.requester_external_user_id,
                target_ma_agent_id=identity.agent_id,
            )
        due = wake.available_at.isoformat() if wake.available_at else "due now"
        if provider is None:
            wake_rows.append(
                row(
                    "pending_wakes",
                    "wake",
                    str(wake.id),
                    "unknown",
                    f"{wake.reason}; {place}; {due}; provider unreadable.",
                )
            )
            continue
        facts = f"{wake.reason}; {place}; {due}; provider at fire {provider}."
        if not wake_profile_supported(backend_profile(provider), wake.reason):
            kind = "long-job-wake" if wake.reason == "job_finished" else "wake-profile"
            wake_rows.append(
                row(
                    "pending_wakes",
                    kind,
                    str(wake.id),
                    "breaks",
                    f"wake_profile_supported: {facts}",
                )
            )
        else:
            wake_rows.append(row("pending_wakes", "wake", str(wake.id), "listed", facts))
    active_jobs = await list_agent_switch_jobs(
        session, tenant_id=tenant_id, agent_ids=set(identity.ids), agent_names=set(identity.names)
    )
    for job in active_jobs[:500]:
        wake_rows.append(
            row(
                "pending_wakes",
                "long_job",
                str(job.id),
                "listed",
                f"Active in {job.platform}:{job.parent_channel_id}/{job.thread_id}; "
                "completion needs rehearsal.",
            )
        )
    items.extend(
        complete_rows(
            "pending_wakes", wake_rows, complete=len(wakes) <= 500 and len(active_jobs) <= 500
        )
    )

    watches = await list_tenant_watches(session, tenant_id=tenant_id, now=now, limit=501)
    watched: list[CheckItem] = []
    for activity in watches[:500]:
        watch = activity.watch
        if watch.agent_id not in identity.ids and watch.agent_name not in identity.names:
            continue
        ended = watch.expires_at is not None and watch.expires_at <= now
        delivery = watch_delivery_scope(watch)
        thread_id = (
            f"dm:{watch.id}"
            if delivery == "dm"
            else f"report:{watch.id}"
            if delivery == "new_thread"
            else watch.thread_id
        )
        async with revision_view(session, proposed):
            provider = await provider_at_fire(
                session,
                tenant_id=tenant_id,
                platform=watch.platform,
                channel_id=watch.parent_channel_id,
                thread_id=thread_id,
                caller_id=watch.owner_external_id,
                target_ma_agent_id=identity.agent_id,
            )
        word: Word = (
            "unknown"
            if provider is None
            else "listed"
            if watch_report_supported(backend_profile(provider))
            else "breaks"
        )
        watched.append(
            row(
                "watches",
                "watch",
                str(watch.id),
                word,
                f"Delivery {watch.delivery}; {watch.parent_channel_id}/{watch.thread_id}; "
                f"fired {watch.fire_count}; past end date {ended}; provider at fire {provider}; "
                "watch_report_supported.",
            )
        )
    items.extend(complete_rows("watches", watched, complete=len(watches) <= 500))

    steps: list[CheckItem] = []
    default = default_agent_name(context.settings) if context.settings is not None else None
    aliases = {slug(name) for name in identity.names}
    for workflow in await list_workflows(session, tenant_id=tenant_id):
        if workflow.status != "active" or workflow.live_version is None:
            continue
        version = await get_version(
            session, tenant_id=tenant_id, workflow_id=workflow.id, number=workflow.live_version
        )
        if version is None:
            steps.append(
                row(
                    "workflow_steps",
                    "workflow",
                    str(workflow.id),
                    "unknown",
                    "Live version is missing.",
                )
            )
            continue
        try:
            spec = parse_spec(version.spec)
        except ValueError:
            steps.append(
                row(
                    "workflow_steps",
                    "workflow",
                    str(workflow.id),
                    "unknown",
                    "Workflow spec is unreadable.",
                )
            )
            continue
        place = Place(
            tenant_id=tenant_id,
            workflow=workflow,
            spec=spec,
            version=workflow.live_version,
            mode="live",
            run_as_account_id=None,
        )
        if context.settings is not None:
            async with revision_view(session, proposed):
                refusals = await provider_refusals(
                    session, context.settings, place, context.platform
                )
        else:
            refusals = []
        for node_id, node in spec.nodes.items():
            active = node.do if isinstance(node, ForEachNode) else node
            if not isinstance(active, AgentNode):
                continue
            chosen = agent_of(spec, active) or default
            if chosen is None:
                steps.append(
                    row(
                        "workflow_steps",
                        "step",
                        f"{workflow.name}/{node_id}",
                        "unknown",
                        "Step agent is unreadable.",
                    )
                )
            elif slug(chosen) in aliases:
                if context.settings is not None:
                    async with revision_view(session, proposed):
                        provider = await step_provider(
                            session, context.settings, place, active, context.platform
                        )
                else:
                    provider = None
                refusal = next((value for value in refusals if value.node == node_id), None)
                steps.append(
                    row(
                        "workflow_steps",
                        "step",
                        f"{workflow.name}/{node_id}",
                        "breaks" if refusal is not None else "listed" if provider else "unknown",
                        f"Agent {chosen}; provider after {provider}; "
                        + (
                            f"{refusal.reason}: {refusal.message}"
                            if refusal is not None
                            else "provider_refusals did not refuse this step."
                        ),
                    )
                )
    items.extend(complete_rows("workflow_steps", steps, complete=True))

    signed: list[CheckItem] = []
    for name, allowed, refusal in context.packs:
        word: Word = "unknown" if allowed is None else "listed" if allowed else "breaks"
        signed.append(
            row(
                "signed_servers",
                "signed_server",
                name,
                word,
                f"list_refusal(must_be_named=True): {refusal or 'access list admits this agent'}.",
            )
        )
    items.extend(complete_rows("signed_servers", signed, complete=True))

    shared: list[CheckItem] = []
    for binding in bindings:
        if not binding.shared:
            continue
        if shared_agent_thread_supported(backend_profile(target), shared=True, agent_choice=True):
            word = "listed"
        else:
            word = "breaks"
        shared.append(
            row(
                "shared_conversations",
                "shared_thread",
                binding.thread_id,
                word,
                f"shared_agent_thread_supported: current provider {binding.provider}; "
                f"target {target}; agent choice.",
            )
        )
    items.extend(complete_rows("shared_conversations", shared, complete=True))

    conversations, conversation_truncated = await list_recent_live_sessions_for_agent(
        session, tenant_id=tenant_id, agent_ids=set(identity.ids)
    )
    count = len(conversations)
    items.append(
        row(
            "conversations",
            "conversation_count",
            identity.routing_name,
            "listed" if not conversation_truncated else "unknown",
            f"{'More than ' if conversation_truncated else ''}{count} live conversations; "
            "pins and picks may keep their provider.",
        )
    )

    claimed, claimed_truncated = await list_claimed_agent_work(
        session,
        tenant_id=tenant_id,
        agent_id=identity.agent_id,
        agent_uuid=identity.uuid,
        agent_name=identity.routing_name,
        agent_names=identity.names,
        default_agent=default,
    )
    claims: list[CheckItem] = []
    for fact in claimed:
        word = "unknown" if fact.kind.endswith("_unknown") else "breaks"
        claims.append(
            row(
                "claimed_work",
                "claimed_work",
                fact.ref,
                word,
                f"{fact.kind} is active; wait, then rerun.",
            )
        )
    items.extend(complete_rows("claimed_work", claims, complete=not claimed_truncated))
    return items
