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
from functools import partial
from typing import Literal, Protocol

from anthropic import AsyncAnthropic
from daimon.core.channel_backend import (
    AgentBackendRefused,
    BackendUnsupported,
    channel_ref,
    decide_turn_backend,
    load_backend_agent,
    revision_selection,
    stored_revision_selection,
)
from daimon.core.config import Settings
from daimon.core.continuity.timers import timer_dispatch_scope
from daimon.core.fire.subject import routine_subject
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.provider_routine import (
    require_routine_sandbox,
    routine_sandbox_profile,
    routine_scope_channel,
)
from daimon.core.provider_switch_rules import (
    provider_dm_binding_enabled,
    wake_profile_supported,
    watch_report_supported,
)
from daimon.core.routine_provider import (
    routine_fire_provider,
    routine_fire_resolution,
    routine_thread_id,
    routine_uses_dm_fire,
)
from daimon.core.routine_sandbox import (
    builtins_allowed,
    opted_in_by_many,
    pinned_opt_in,
    provider_pin_allows_tools,
    provider_pin_matches_run_agent,
)
from daimon.core.rule_views import is_routine_parent_unknown
from daimon.core.stores.agent_backends import revision_view
from daimon.core.stores.backend_check import (
    count_other_agent_chats,
    has_thread_kept_state,
    list_claimed_agent_work,
    list_running_replies,
)
from daimon.core.stores.domain import (
    SANDBOX_KEY,
    AgentBackendRevision,
    BackendAgent,
    RoutineRow,
    stored_pin,
)
from daimon.core.stores.feature_values import list_feature_values
from daimon.core.stores.mux_state import list_agent_binding_facts, list_channel_pin_facts
from daimon.core.stores.routines import (
    agent_may_hold_private_job,
    list_routines_for_tenant,
    private_job_save_allowed,
)
from daimon.core.stores.task_continuations import list_agent_switch_wakes
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.thread_models import list_agent_thread_model_choices
from daimon.core.stores.thread_sessions import list_recent_live_sessions_for_agent
from daimon.core.stores.watches import count_tenant_watches_for_check, list_tenant_watches
from daimon.core.stores.workflows import get_version, list_workflows
from daimon.core.turn.admission import (
    _require_backend_origin,  # pyright: ignore[reportPrivateUsage]
    admission_channel_pin,
)
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.runtimes import require_agent_shared_thread
from daimon.core.turn.unattended import is_provider_profile, shell_always_on
from daimon.core.workflows.lanes import agent_of
from daimon.core.workflows.preflight import default_agent_name
from daimon.core.workflows.spec import AgentNode, ForEachNode, parse_spec, slug
from mux.contracts.config import (
    DEFAULT_BACKEND,
    ResolvedBackend,
    resolve_default,
)
from mux.contracts.ids import Provider
from mux.errors import InvalidConfig, UnsupportedCapability
from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Word = Literal["listed", "changes", "breaks", "unknown"]
ACCEPTABLE_KINDS = frozenset(
    {"watch", "private-job-create", "long-job-wake", "dm-signing", "timer-wake", "running-reply"}
)


@dataclass(frozen=True)
class Section:
    name: str
    source: str
    rule: str | None


# The closed inventory. The JSON names every section, including empty ones.
SECTIONS: tuple[Section, ...] = (
    Section("target", "service.plan_revision without capture", "target refusal"),
    Section("backend", "stored agent revision", None),
    Section("storage", "operator target id", None),
    Section(
        "jobs",
        "routines, routine_fire_resolution, admission_channel_pin, decide_turn_backend",
        "private_job_save_allowed / provider_dm_binding_enabled / require_routine_sandbox",
    ),
    Section("private_job_creation", "stored agent identity", "agent_may_hold_private_job"),
    Section("opt_ins", "feature values and opted_in_by_many", "provider_pin_matches_run_agent"),
    Section("pins_and_picks", "channel pins, bindings, explicit models", None),
    Section("pending_wakes", "stored continuations", "wake_profile_supported"),
    Section("watches", "watch activity", "watch_report_supported"),
    Section("workflow_steps", "live workflow versions", None),
    Section("signed_servers", "signed_pairs_for_agent", "closed server"),
    Section(
        "shared_conversations", "stored thread mode and bindings", "require_shared_agent_thread"
    ),
    Section("conversations", "live conversations", None),
    Section("claimed_work", "claimed-work lister", None),
    Section("running_replies", "replies still running", "current_lease"),
)
CHECK_SECTION_TITLES = {
    "target": "Target",
    "backend": "Current model provider",
    "storage": "Where conversations are kept",
    "jobs": "Jobs",
    "private_job_creation": "New private jobs",
    "opt_ins": "Sandbox settings",
    "pins_and_picks": "Saved room and conversation choices",
    "pending_wakes": "Work waiting to resume",
    "watches": "Watches",
    "workflow_steps": "Workflow steps",
    "signed_servers": "Signed connections",
    "shared_conversations": "Shared conversations",
    "conversations": "Conversations",
    "claimed_work": "Work already running",
    "running_replies": "Replies still running",
}
CHECK_KIND_LABELS = {
    "agent_chat_changes": "other agent chats",
    "claimed_work": "work in progress",
    "conversation_count": "conversations",
    "dm-signing": "private message connection",
    "job_opt_in": "job sandbox setting",
    "kept_state_count": "jobs in saved conversations",
    "private-job-create": "new private jobs",
    "private_job": "private job",
    "provider_storage": "conversation storage",
    "read": "saved information",
    "revision": "saved settings",
    "room_pin": "room model choice",
    "routine": "job",
    "running-reply": "running reply",
    "sandbox_opt_in": "sandbox setting",
    "shared_thread": "shared conversation",
    "signed_server": "signed connection",
    "step": "workflow step",
    "target": "proposed model provider",
    "thread_binding": "conversation model choice",
    "thread_mode": "conversation sharing",
    "thread_model": "chosen conversation model",
    "wake": "work waiting to resume",
    "watch": "watch",
    "watch_item": "watch",
    "workflow": "workflow",
    "long-job-wake": "long job waiting to resume",
    "timer-wake": "timer waiting to resume",
}
CHECK_REASON_LABELS = {
    "actor_not_found": "the person making this change was not found",
    "admin_required": "an admin must make this change",
    "admin_required_for_hosts": "an admin must change the allowed hosts",
    "admin_required_for_shared_threads": "an admin must change conversation sharing",
    "agent_identity_required": "the agent identity is missing",
    "agent_not_found": "the agent was not found",
    "backend_unsupported": "this model provider cannot run it",
    "channel_pin_lacks_capability": "the room choice lacks a required ability",
    "effort_not_offered": "the requested effort is unavailable",
    "feature_disabled": "choosing a model provider is switched off",
    "hosts_not_offered": "the allowed hosts are not available",
    "hosts_other_provider": "the allowed hosts belong to another model provider",
    "hosts_unknown": "the allowed hosts could not be read",
    "model_not_offered": "this model is not offered",
    "model_not_selectable": "this model cannot be chosen",
    "no_previous_revision": "there is no earlier saved setting",
    "owner_or_admin_required": "the owner or an admin must make this change",
    "profile_not_selectable": "this model choice cannot be chosen",
    "provider_not_configured": "this model provider is not configured",
    "retained_binding_mismatch": "saved conversation choices disagree",
    "retained_default_mismatch": "the saved conversation and default choice disagree",
    "revision_busy": "the saved settings are being changed",
    "sealed_channel": "this room is closed to changes",
    "source_unavailable": "the saved agent source could not be read",
    "source_unsupported": "the saved agent source cannot use this model provider",
    "stale_revision": "the saved settings changed",
    "tenant_mismatch": "the agent belongs to another team",
}


def plain_check_item(item: CheckItem) -> str:
    """Show one inventory row without exposing stored identifiers as prose."""
    label = CHECK_KIND_LABELS.get(item.kind, "saved item")
    reference = item.ref if item.ref != item.section else ""
    reference = reference.replace("_", " ").replace("None", "not set")
    reason = item.reason
    reason = re.sub(
        r"[\[(]([a-z]+(?:_[a-z]+)+)[\])]",
        lambda match: CHECK_REASON_LABELS.get(match.group(1), "a saved rule refused it"),
        reason,
    )
    reason = re.sub(r"\{[^}]*\}", "the saved choices", reason)
    reason = re.sub(
        r"\b(?:anthropic|openai|gemini|selfhosted)\.[\w.]+", "the saved model choice", reason
    )
    reason = reason.replace("None", "not set").replace("_", " ").replace("'", "")
    name = f" {reference}" if reference else ""
    accepted = " Accepted for this check." if item.accepted else ""
    return f"{item.verdict}: {label}{name}: {reason}{accepted}"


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


class SignedPairFact(Protocol):
    @property
    def server(self) -> str: ...

    @property
    def answers_on(self) -> str: ...

    @property
    def closed(self) -> str | None: ...

    @property
    def private_only(self) -> bool: ...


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
    planned: AgentBackendRevision | None = None
    target_refusal: str | None = None
    now: datetime | None = None
    signed_pairs: tuple[SignedPairFact, ...] = ()
    signed_error: str | None = None
    settings: Settings | None = None
    anthropic: AsyncAnthropic | None = None
    sessionmaker: async_sessionmaker[AsyncSession] | None = None
    loaded_agent: BackendAgent | None = None


@dataclass(frozen=True)
class JobAdmissionFacts:
    provider: Provider | None
    agent_id: str | None
    selection: ResolvedBackend | None
    unreadable: str | None = None
    routed_provider: Provider | None = None


def read_cached_job_facts(
    facts: dict[uuid.UUID, JobAdmissionFacts | None], routine_id: uuid.UUID
) -> JobAdmissionFacts | None:
    """Reuse a job read for its sandbox rows without another admission read."""
    return facts.get(routine_id)


async def read_job_admitted_agent(
    context: CheckContext,
    *,
    tenant_id: uuid.UUID,
    name: str,
    admitted_by_name: dict[str, BackendAgent],
) -> BackendAgent:
    """Use admission's loader once for each routing name in this inventory."""
    if name not in admitted_by_name:
        if name == context.identity.routing_name and context.loaded_agent is not None:
            admitted_by_name[name] = context.loaded_agent
        else:
            assert context.anthropic is not None and context.sessionmaker is not None
            admitted_by_name[name] = await load_backend_agent(
                context.anthropic, context.sessionmaker, tenant_id=tenant_id, agent_name=name
            )
    return admitted_by_name[name]


async def job_admission_facts(
    session: AsyncSession,
    context: CheckContext,
    routine: RoutineRow,
    admitted_by_name: dict[str, BackendAgent],
    *,
    tenant_id: uuid.UUID,
    platform: str,
) -> JobAdmissionFacts:
    """Compose the scheduler route and the same stored reads used by admission.

    A DM has a fresh scope, and a retained thread needs admission's caller slot.
    Neither can be reconstructed from a saved routine row.
    """
    subject = routine_subject(routine)
    if routine_uses_dm_fire(subject):
        return JobAdmissionFacts(
            None,
            None,
            None,
            "This job starts a new private conversation; its choice cannot be read here.",
        )
    thread_id = routine_thread_id(subject, platform=platform)
    if thread_id is not None and await has_thread_kept_state(
        session, tenant_id=tenant_id, platform=platform, thread_id=thread_id
    ):
        return JobAdmissionFacts(
            None, None, None, "This thread has saved conversation information; rehearse on staging."
        )
    route = await routine_fire_resolution(
        session, subject, platform=platform, home=subject.home_channel_id
    )
    # The scheduler makes this choice before provider admission. A default-route
    # job never enters the provider routine sandbox gate.
    if route.provider == DEFAULT_BACKEND:
        return JobAdmissionFacts(DEFAULT_BACKEND, None, None, routed_provider=route.provider)
    if context.settings is None or context.anthropic is None or context.sessionmaker is None:
        return JobAdmissionFacts(None, None, None, "How this job will start could not be read.")
    admitted = await read_job_admitted_agent(
        context,
        tenant_id=tenant_id,
        name=subject.agent_name,
        admitted_by_name=admitted_by_name,
    )
    if admitted.source is None:
        return JobAdmissionFacts(None, None, None, "The agent this job will use could not be read.")
    own_id = admitted.source.ref.id
    if not context.settings.turn.channel_backends:
        return JobAdmissionFacts(
            DEFAULT_BACKEND, own_id, resolve_default(None), routed_provider=route.provider
        )
    place = channel_ref(tenant_id, platform, routine_scope_channel(subject))
    pin, _ = await admission_channel_pin(
        session,
        place,
        selection_enabled=context.settings.turn.channel_backends,
    )
    if pin is not None:
        return JobAdmissionFacts(pin.backend, own_id, pin, routed_provider=route.provider)
    decided = await decide_turn_backend(
        session,
        place,
        admitted,
        validate_origin=partial(
            _require_backend_origin, agent_backends=context.settings.turn.agent_backends
        ),
    )
    if decided.revision is not None:
        selection = decided.revision
    elif decided.selection is not None:
        selection = decided.selection
    else:
        selection = resolve_default(None)
    return JobAdmissionFacts(selection.backend, own_id, selection, routed_provider=route.provider)


def row(section: str, kind: str, ref: str, word: Word, reason: str) -> CheckItem:
    return CheckItem(section, kind, ref, word, reason)


def complete_rows(section: str, rows: list[CheckItem], *, complete: bool) -> list[CheckItem]:
    """One rule for every reader: absence is printed only after a complete read."""
    if not complete:
        return [
            row(
                section,
                "read",
                section,
                "unknown",
                "Some saved information could not be read; run again.",
            )
        ]
    elif not rows:
        rows.append(row(section, "read", section, "listed", "None."))
    return rows


def unreadable_rows(
    error: Exception, *, completed: frozenset[str] = frozenset()
) -> list[CheckItem]:
    """An interrupted read cannot certify sections it has not completed."""
    return [
        row(
            section.name,
            "read",
            section.name,
            "unknown",
            f"Could not read saved information for {CHECK_SECTION_TITLES[section.name].lower()}; "
            "this part of the check is unconfirmed. Run again.",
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
    except (
        SQLAlchemyError,
        ValidationError,
        AgentBackendRefused,
        BackendUnsupported,
        InvalidConfig,
        UnsupportedCapability,
        AdmissionDenied,
    ) as error:
        completed = {item.section for item in rows}
        if target == ((context.current.backend if context.current else None) or DEFAULT_BACKEND):
            completed.add("storage")
        rows.extend(unreadable_rows(error, completed=frozenset(completed)))
        return InventoryRead(rows, complete=False)
    return InventoryRead(rows, complete=not any(item.verdict == "unknown" for item in rows))


def target_rows(context: CheckContext, target: Provider) -> list[CheckItem]:
    if context.target_refusal is not None:
        return [
            row(
                "target",
                "target",
                target,
                "breaks",
                f"The proposed model provider change was refused ({context.target_refusal}).",
            )
        ]
    if context.planned is None:
        return [
            row("target", "target", target, "unknown", "The proposed settings could not be read.")
        ]
    if context.current is not None and context.planned == context.current:
        return [
            row(
                "target", "target", target, "listed", "Proposed settings read; rehearse on staging."
            )
        ]
    if context.planned.previous_local != (context.current.local if context.current else None):
        return [
            row(
                "target",
                "target",
                target,
                "unknown",
                "Settings for this agent changed while reading.",
            )
        ]
    return [
        row("target", "target", target, "listed", "Proposed settings read; rehearse on staging.")
    ]


def accepted_items(items: list[CheckItem], accepted: set[str]) -> list[CheckItem]:
    return [
        replace(item, accepted=True)
        if item.kind in accepted & ACCEPTABLE_KINDS and item.verdict == "breaks"
        else item
        for item in items
    ]


def check_blocks(items: list[CheckItem]) -> bool:
    return any(
        item.verdict == "unknown" or (item.verdict == "breaks" and not item.accepted)
        for item in items
    )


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
    admitted_by_name: dict[str, BackendAgent] = {}
    now = context.now or datetime.now(UTC)
    proposed = context.planned
    selection = revision_selection(proposed)
    current_selection = stored_revision_selection(context.current)
    items = rows if rows is not None else []
    items.extend(target_rows(context, target))
    current_provider = current_selection.backend if current_selection else DEFAULT_BACKEND
    current_model = (
        current_selection.model if current_selection and current_selection.model else "not set"
    )
    sharing = context.current.thread_mode if context.current else "per caller"
    items.append(
        row(
            "backend",
            "revision",
            identity.routing_name,
            "listed",
            f"Saved settings version {context.current.local if context.current else 0}; "
            f"model provider {current_provider}; "
            f"model {current_model}; conversation sharing {sharing}."
            + (" Already on this model provider." if target == current_provider else ""),
        )
    )
    if proposed is not None and target != current_provider:
        items.append(
            row(
                "storage",
                "provider_storage",
                identity.routing_name,
                "changes",
                f"{target} keeps each conversation on its service; "
                f"current model provider {current_provider}.",
            )
        )
    elif proposed is None and target != current_provider:
        items.append(
            row(
                "storage",
                "provider_storage",
                identity.routing_name,
                "listed",
                "Not checked because the target was refused.",
            )
        )

    all_routines = await list_routines_for_tenant(session, tenant_id=tenant_id)
    routines = [
        routine
        for routine in all_routines
        if routine.agent_id in identity.ids or routine.agent_name in identity.names
    ]
    jobs: list[CheckItem] = []
    parent_unknown: set[uuid.UUID] = set()
    job_facts: dict[uuid.UUID, JobAdmissionFacts | None] = {}
    workspace = await get_tenant(session, tenant_id)
    tiers = (
        await opted_in_by_many(session, all_routines, workspace.platform)
        if workspace is not None
        else {}
    )
    kept_state_count = 0
    for routine in routines:
        place = (
            f"{routine.destination_kind or 'place not set'}:"
            f"{routine.destination_id or 'place not set'}"
        )
        subject = routine_subject(routine)
        if routine.private and not routine.enabled:
            jobs.append(
                row(
                    "jobs",
                    "routine",
                    str(routine.id),
                    "listed",
                    f"{routine.name}; {place}; this private job is switched off.",
                )
            )
            continue
        if is_routine_parent_unknown(subject):
            parent_unknown.add(routine.id)
            jobs.append(
                row(
                    "jobs",
                    "routine",
                    str(routine.id),
                    "listed",
                    f"{routine.name}; {place}; the destination room could not be found. "
                    "This job is already refused; its model provider was not checked.",
                )
            )
            continue
        if workspace is None:
            jobs.append(
                row("jobs", "routine", str(routine.id), "unknown", "Team could not be read.")
            )
            continue
        try:
            before = await routine_fire_provider(
                session, subject, platform=workspace.platform, home=subject.home_channel_id
            )
            if proposed is None:
                jobs.append(
                    row(
                        "jobs",
                        "routine",
                        str(routine.id),
                        "listed",
                        f"{routine.name}; {place}; model provider now {before}; "
                        "the proposed choice was not checked because the target was refused.",
                    )
                )
                continue
            async with revision_view(session, proposed):
                saved_private_allowed = (
                    await private_job_save_allowed(session, routine)
                    if routine.private
                    and context.settings is not None
                    and context.settings.turn.channel_backends
                    else None
                )
                admission_facts = None
                if not routine.private:
                    admission_facts = await job_admission_facts(
                        session,
                        context,
                        routine,
                        admitted_by_name,
                        tenant_id=tenant_id,
                        platform=workspace.platform,
                    )
                job_facts[routine.id] = admission_facts
        except (ValueError, KeyError, AgentBackendRefused, BackendUnsupported):
            jobs.append(
                row(
                    "jobs",
                    "routine",
                    str(routine.id),
                    "unknown",
                    f"{place}: whether this job will start could not be read.",
                )
            )
            continue
        if routine.private:
            jobs.append(
                row(
                    "jobs",
                    "private_job" if saved_private_allowed is False else "routine",
                    str(routine.id),
                    "breaks" if saved_private_allowed is False else "unknown",
                    f"{routine.name}; {place}; model provider now {before}; "
                    "this job starts a new private conversation whose choice cannot be read here.",
                )
            )
            continue
        assert admission_facts is not None
        if admission_facts.unreadable is not None:
            if admission_facts.unreadable.startswith(
                "This thread has saved conversation information"
            ):
                kept_state_count += 1
            jobs.append(
                row(
                    "jobs",
                    "routine",
                    str(routine.id),
                    "unknown",
                    f"{routine.name}; {place}; model provider now {before}; "
                    f"{admission_facts.unreadable}",
                )
            )
            continue
        if admission_facts.routed_provider == DEFAULT_BACKEND:
            jobs.append(
                row(
                    "jobs",
                    "routine",
                    str(routine.id),
                    "listed",
                    f"{routine.name}; {place}; model provider after the change "
                    f"{DEFAULT_BACKEND}; this job uses the default model provider.",
                )
            )
            continue
        after = admission_facts.provider
        admitted_id = admission_facts.agent_id
        selected = admission_facts.selection
        if after is None or admitted_id is None or selected is None:
            jobs.append(
                row(
                    "jobs",
                    "routine",
                    str(routine.id),
                    "unknown",
                    "How this job will start could not be read.",
                )
            )
            continue
        profile = routine_sandbox_profile(selected)
        if not is_provider_profile(profile):
            jobs.append(
                row(
                    "jobs",
                    "routine",
                    str(routine.id),
                    "breaks",
                    f"{routine.name}; {place}; this provider job cannot run with the "
                    "admitted agent (backend_unsupported).",
                )
            )
            continue
        provider_after = (
            f"the job is sent to {admission_facts.routed_provider}, but starts with {after}"
            if admission_facts.routed_provider != after
            else f"model provider after the change {after}"
        )
        facts = (
            f"{routine.name}; {place}; switched on {'yes' if routine.enabled else 'no'}; "
            f"private {'yes' if routine.private else 'no'}; "
            f"model provider now {before}; {provider_after}. "
            "This result is about the sandbox setting only; "
            "it does not say this job will start."
        )
        if not routine.enabled:
            jobs.append(row("jobs", "routine", str(routine.id), "listed", facts))
            continue
        pin = None
        guardrail_on = None
        if tiers.get(routine.id) is not None:
            deciding = await pinned_opt_in(session, routine, workspace.platform)
            if deciding is None or (pin := stored_pin(deciding)) is None:
                jobs.append(
                    row(
                        "jobs",
                        "routine",
                        str(routine.id),
                        "unknown",
                        "The saved sandbox choice could not be read.",
                    )
                )
                continue
            if provider_pin_matches_run_agent(pin, after, admitted_id):
                if context.settings is None:
                    jobs.append(
                        row(
                            "jobs",
                            "routine",
                            str(routine.id),
                            "unknown",
                            "The tool setting for this job could not be read.",
                        )
                    )
                    continue
                guardrail_on = await builtins_allowed(
                    None,
                    context.settings,
                    tenant_id,
                    workspace.platform,
                    admitted_id,
                    session=session,
                )
        opted_in = provider_pin_allows_tools(pin, after, admitted_id, guardrail_on)
        try:
            require_routine_sandbox(profile, opted_in=opted_in)
        except AdmissionDenied as error:
            jobs.append(
                row(
                    "jobs",
                    "routine",
                    str(routine.id),
                    "breaks",
                    f"This job needs its tools turned on ({error.reason}); {facts}",
                )
            )
            continue
        if opted_in and shell_always_on(profile):
            jobs.append(
                row(
                    "jobs",
                    "routine",
                    str(routine.id),
                    "unknown",
                    "The saved sandbox choice matches, but its tools could not be confirmed; "
                    "rehearse on staging.",
                )
            )
            continue
        jobs.append(row("jobs", "routine", str(routine.id), "listed", facts))
    if kept_state_count:
        jobs.append(
            row(
                "jobs",
                "kept_state_count",
                identity.routing_name,
                "unknown",
                f"{kept_state_count} {'job has' if kept_state_count == 1 else 'jobs have'} "
                "saved conversation information in its thread; "
                "rehearse each on staging.",
            )
        )
    if any(routine.destination_kind == "dm" for routine in routines):
        if proposed is None:
            jobs.append(
                row(
                    "jobs",
                    "dm-signing",
                    identity.routing_name,
                    "listed",
                    "Private-message connection not checked because the target was refused.",
                )
            )
        elif context.settings is None:
            jobs.append(
                row(
                    "jobs",
                    "dm-signing",
                    identity.routing_name,
                    "unknown",
                    "The private-message connection setting could not be read.",
                )
            )
        else:
            enabled = provider_dm_binding_enabled(
                proposed.backend, context.settings, profile=proposed.profile
            )
            jobs.append(
                row(
                    "jobs",
                    "dm-signing",
                    identity.routing_name,
                    "listed" if enabled else "breaks",
                    "Private-message connection on the proposed model provider; "
                    f"{sum(r.destination_kind == 'dm' for r in routines)} private-message jobs. "
                    "A saved conversation may use another model provider.",
                )
            )
    items.extend(complete_rows("jobs", jobs, complete=True))

    if proposed is None:
        private_word: Word = "listed"
    else:
        async with revision_view(session, proposed):
            private_allowed = await agent_may_hold_private_job(
                session,
                tenant_id=tenant_id,
                agent_id=identity.agent_id,
                agent_name=identity.routing_name,
            )
        private_word = "listed" if private_allowed else "breaks"
    items.append(
        row(
            "private_job_creation",
            "private-job-create",
            identity.routing_name,
            private_word,
            "Whether this agent can save a private job on the proposed model provider."
            if proposed is not None
            else "Not checked because the target was refused.",
        )
    )

    values = (
        await list_feature_values(session, tenant_id=tenant_id, keys=[SANDBOX_KEY])
        if workspace is not None
        else []
    )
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
                    "The saved model provider could not be read.",
                )
            )
            continue
        if proposed is None:
            opt_ins.append(
                row(
                    "opt_ins",
                    "sandbox_opt_in",
                    str(value.routine_id or value.agent_id),
                    "listed",
                    f"Choice for {value.tier}; saved model provider {pin.provider}; "
                    "not checked because the target was refused.",
                )
            )
            continue
        if value.routine_id in parent_unknown:
            opt_ins.append(
                row(
                    "opt_ins",
                    "sandbox_opt_in",
                    str(value.routine_id),
                    "listed",
                    "Model provider not checked because this destination is already refused.",
                )
            )
            continue
        value_provider_after: Provider | None = None
        job_read: JobAdmissionFacts | None = None
        if value.routine_id is None:
            if selection is not None:
                value_provider_after = selection.backend
        else:
            job_read = read_cached_job_facts(job_facts, value.routine_id)
            if job_read is not None:
                value_provider_after = job_read.provider
        if value_provider_after is None:
            opt_ins.append(
                row(
                    "opt_ins",
                    "sandbox_opt_in",
                    str(value.routine_id or value.agent_id),
                    "unknown",
                    "The model provider for this job could not be read.",
                )
            )
            continue
        if value.routine_id is None:
            admitted_id = identity.agent_id
        elif job_read is not None:
            admitted_id = job_read.agent_id
        else:
            admitted_id = None
        if admitted_id is None:
            opt_ins.append(
                row(
                    "opt_ins",
                    "sandbox_opt_in",
                    str(value.routine_id),
                    "unknown",
                    "The agent this job will use could not be read.",
                )
            )
            continue
        word: Word = (
            "listed"
            if provider_pin_matches_run_agent(pin, value_provider_after, admitted_id)
            else "changes"
        )
        opt_ins.append(
            row(
                "opt_ins",
                "sandbox_opt_in",
                str(value.routine_id or value.agent_id),
                word,
                f"Choice for {value.tier}; saved model provider {pin.provider}; "
                f"model provider for this job after the change {value_provider_after}.",
            )
        )
    for routine in routines:
        tier = tiers.get(routine.id)
        if tier is None:
            continue
        if proposed is None:
            opt_ins.append(
                row(
                    "opt_ins",
                    "job_opt_in",
                    str(routine.id),
                    "listed",
                    f"Job uses the {tier} sandbox setting; "
                    "not checked because the target was refused.",
                )
            )
            continue
        if routine.id in parent_unknown:
            opt_ins.append(
                row(
                    "opt_ins",
                    "job_opt_in",
                    str(routine.id),
                    "listed",
                    f"Job uses the {tier} sandbox setting; model provider not checked because "
                    "this destination is already refused.",
                )
            )
            continue
        job_read = read_cached_job_facts(job_facts, routine.id)
        if job_read is None:
            opt_ins.append(
                row(
                    "opt_ins",
                    "job_opt_in",
                    str(routine.id),
                    "unknown",
                    "How this job will start could not be read.",
                )
            )
            continue
        if job_read.provider is None or job_read.agent_id is None:
            opt_ins.append(
                row(
                    "opt_ins",
                    "job_opt_in",
                    str(routine.id),
                    "unknown",
                    "How this job will start could not be read.",
                )
            )
            continue
        job_provider_after = job_read.provider
        admitted_id = job_read.agent_id
        assert workspace is not None
        deciding = await pinned_opt_in(session, routine, workspace.platform)
        if deciding is None:
            opt_ins.append(
                row(
                    "opt_ins",
                    "job_opt_in",
                    str(routine.id),
                    "unknown",
                    "The saved sandbox choice this job will use could not be read.",
                )
            )
            continue
        deciding_pin = stored_pin(deciding)
        if deciding_pin is None:
            opt_ins.append(
                row(
                    "opt_ins",
                    "job_opt_in",
                    str(routine.id),
                    "unknown",
                    "The saved sandbox choice this job will use could not be read.",
                )
            )
            continue
        word = (
            "listed"
            if provider_pin_matches_run_agent(deciding_pin, job_provider_after, admitted_id)
            else "changes"
        )
        opt_ins.append(
            row(
                "opt_ins",
                "job_opt_in",
                str(routine.id),
                word,
                f"Job uses the {tier} sandbox setting; model provider after {job_provider_after}.",
            )
        )
    items.extend(complete_rows("opt_ins", opt_ins, complete=workspace is not None))

    pins: list[CheckItem] = []
    for pin in await list_channel_pin_facts(session, tenant_id=tenant_id):
        if pin.platform == context.platform:
            pins.append(
                row(
                    "pins_and_picks",
                    "room_pin",
                    pin.channel_id,
                    "listed",
                    f"Model provider {pin.provider}; room {pin.channel_id}.",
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
                f"Model provider {binding.provider}; saved from {binding.origin}; "
                f"model {binding.model}.",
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
                f"Chosen model {choice.model.id} on {choice.model.provider}.",
            )
        )
    items.extend(complete_rows("pins_and_picks", pins, complete=not choices_truncated))

    wakes = await list_agent_switch_wakes(session, tenant_id=tenant_id, agent_ids=set(identity.ids))
    wake_rows: list[CheckItem] = []
    reasons = {wake.reason: wake for wake in wakes[:500]}
    for wake in wakes[:500]:
        scope = timer_dispatch_scope(wake.platform, wake.thread_id)
        due = wake.available_at.isoformat() if wake.available_at else "due now"
        wake_rows.append(
            row(
                "pending_wakes",
                "wake",
                str(wake.id),
                "listed",
                f"{wake.reason.replace('_', ' ')}; {scope} "
                f"{wake.parent_channel_id}/{wake.thread_id}; {due}.",
            )
        )
    for reason, example in reasons.items():
        kind = (
            "watch"
            if reason in ("watch_fired", "watch_report")
            else "long-job-wake"
            if reason == "job_finished"
            else "timer-wake"
            if reason == "timer"
            else "wake"
        )
        count = sum(wake.reason == reason for wake in wakes)
        if proposed is None:
            wake_rows.append(
                row(
                    "pending_wakes",
                    kind,
                    reason,
                    "listed",
                    f"{count} waiting; not checked because the target was refused.",
                )
            )
        elif selection is None:
            wake_rows.append(
                row(
                    "pending_wakes",
                    kind,
                    reason,
                    "unknown",
                    "The proposed model choice could not be read.",
                )
            )
        else:
            supported = wake_profile_supported(selection.profile, example.reason)
            wake_rows.append(
                row(
                    "pending_wakes",
                    kind,
                    reason,
                    "listed" if supported else "breaks",
                    f"Proposed model choice {selection.profile} for {count} "
                    f"{reason.replace('_', ' ')} "
                    f"{'item' if count == 1 else 'items'} waiting. "
                    "A saved conversation may use another model provider.",
                )
            )
    items.extend(complete_rows("pending_wakes", wake_rows, complete=len(wakes) <= 500))

    watches = await list_tenant_watches(session, tenant_id=tenant_id, now=now)
    watch_count = await count_tenant_watches_for_check(session, tenant_id=tenant_id)
    watched: list[CheckItem] = []
    for activity in watches[:500]:
        watch = activity.watch
        if watch.agent_id not in identity.ids and watch.agent_name not in identity.names:
            continue
        ended = watch.expires_at is not None and watch.expires_at <= now
        watched.append(
            row(
                "watches",
                "watch_item",
                str(watch.id),
                "listed",
                f"Sent to {watch.delivery}; {watch.parent_channel_id}/{watch.thread_id}; "
                f"fired {watch.fire_count} times; past end date {'yes' if ended else 'no'}.",
            )
        )
    if watched:
        if proposed is None:
            watched.append(
                row(
                    "watches",
                    "watch",
                    identity.routing_name,
                    "listed",
                    "Not checked because the target was refused.",
                )
            )
        elif selection is None:
            watched.append(
                row(
                    "watches",
                    "watch",
                    identity.routing_name,
                    "unknown",
                    "The proposed model choice could not be read.",
                )
            )
        else:
            supported = watch_report_supported(selection.profile)
            watched.append(
                row(
                    "watches",
                    "watch",
                    identity.routing_name,
                    "listed" if supported else "breaks",
                    f"Proposed model choice {selection.profile} for {len(watched)} "
                    f"{'watch' if len(watched) == 1 else 'watches'}. "
                    "A saved conversation may use another model provider.",
                )
            )
    items.extend(complete_rows("watches", watched, complete=watch_count <= 500))

    steps: list[CheckItem] = []
    default = default_agent_name(context.settings) if context.settings is not None else None
    if context.settings is None:
        steps.append(
            row(
                "workflow_steps",
                "read",
                "default agent setting",
                "unknown",
                "The default agent setting could not be read.",
            )
        )
    else:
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
                        "The saved version used by this workflow is missing.",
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
                        "This workflow's saved instructions could not be read.",
                    )
                )
                continue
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
                            "The agent for this workflow step could not be read.",
                        )
                    )
                elif slug(chosen) in aliases:
                    steps.append(
                        row(
                            "workflow_steps",
                            "step",
                            f"{workflow.name}/{node_id}",
                            "listed",
                            f"Agent {chosen}; this check does not test whether the step will run.",
                        )
                    )
    items.extend(complete_rows("workflow_steps", steps, complete=True))

    signed: list[CheckItem] = []
    if context.signed_error is not None:
        signed.append(
            row("signed_servers", "read", "signed servers", "unknown", context.signed_error)
        )
    elif target == DEFAULT_BACKEND:
        signed.append(
            row(
                "signed_servers",
                "read",
                "signed servers",
                "listed",
                "Not checked on this model provider.",
            )
        )
    else:
        for pair in context.signed_pairs:
            if proposed is None:
                word: Word = "listed"
                reason = (
                    f"Connected server {pair.server}; model provider now {pair.answers_on}; "
                    "not checked because the target was refused."
                )
            elif pair.closed == "unknown_server":
                word = "unknown"
                reason = (
                    f"Connected server {pair.server}; answers on {pair.answers_on}; "
                    "this installation has no server by that name."
                )
            elif pair.closed is not None:
                word = "breaks"
                reason = (
                    f"Connected server {pair.server}; answers on {pair.answers_on}; "
                    f"access is closed: {pair.closed.replace('_', ' ')}."
                )
            else:
                word = "listed"
                reason = (
                    f"Connected server {pair.server}; answers on {pair.answers_on}; "
                    "no reason to block access was found; rehearse access on staging."
                )
            signed.append(row("signed_servers", "signed_server", pair.server, word, reason))
    items.extend(complete_rows("signed_servers", signed, complete=True))

    stored_mode = (
        proposed.thread_mode
        if proposed is not None
        else (context.current.thread_mode if context.current is not None else None)
    )
    shared_word: Word = "listed"
    shared_reason = f"Saved conversation-sharing choice {stored_mode}."
    if proposed is not None and stored_mode == "shared":
        if selection is None:
            shared_word = "unknown"
            shared_reason = "The proposed model choice could not be read."
        else:
            profile = selection.profile
            try:
                require_agent_shared_thread(profile)
            except AdmissionDenied as error:
                shared_word = "breaks"
                shared_reason = (
                    f"The proposed model provider cannot start a shared "
                    f"conversation ({error.reason}). Change how this agent shares "
                    "conversations before switching."
                )
    shared: list[CheckItem] = [
        row(
            "shared_conversations",
            "thread_mode",
            identity.routing_name,
            shared_word,
            shared_reason,
        )
    ]
    for binding in bindings:
        if not binding.shared:
            continue
        shared.append(
            row(
                "shared_conversations",
                "shared_thread",
                binding.thread_id,
                "listed",
                f"Saved model provider {binding.provider}; saved from {binding.origin}; "
                "this conversation keeps its model provider.",
            )
        )
    items.extend(complete_rows("shared_conversations", shared, complete=True))

    conversations, conversation_truncated = await list_recent_live_sessions_for_agent(
        session, tenant_id=tenant_id, agent_ids=set(identity.ids)
    )
    count = len(conversations)
    conversation_rows = [
        row(
            "conversations",
            "conversation_count",
            identity.routing_name,
            "listed" if not conversation_truncated else "unknown",
            f"{'More than ' if conversation_truncated else ''}{count} "
            f"{'conversation' if count == 1 else 'conversations'} still in use; "
            "saved conversation choices may keep their model provider.",
        )
    ]
    if proposed is not None and proposed != context.current:
        other_chats = await count_other_agent_chats(
            session, tenant_id=tenant_id, agent_id=identity.agent_id
        )
        if other_chats:
            conversation_rows.append(
                row(
                    "conversations",
                    "agent_chat_changes",
                    identity.routing_name,
                    "changes",
                    f"{other_chats} other chats with this agent end when its new "
                    "settings are saved.",
                )
            )
    items.extend(conversation_rows)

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
                f"{fact.kind.replace('_', ' ')} is running; wait, then run this check again.",
            )
        )
    items.extend(complete_rows("claimed_work", claims, complete=not claimed_truncated))
    running, running_truncated = await list_running_replies(session, tenant_id=tenant_id)
    replies = [
        row(
            "running_replies",
            "running-reply",
            fact.ref,
            "unknown" if fact.unreadable else "breaks",
            f"{fact.platform} thread {fact.thread_id}: a reply is running here; "
            "the check does not tell whose. Wait and rerun, or accept: "
            "a reply that is running at the switch finishes on its present model provider."
            if not fact.unreadable
            else f"{fact.platform} thread {fact.thread_id}: whether a reply is still running "
            "could not be read.",
        )
        for fact in running
    ]
    items.extend(complete_rows("running_replies", replies, complete=not running_truncated))
    return items
