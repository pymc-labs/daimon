"""Read-only preflight for an agent's proposed provider.

Only observed claims and provider storage have a verdict. Future work whose full
live path was not run is unknown and blocks the check.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal

from daimon.core.config import Settings, SignedIdentityServer
from daimon.core.continuity.timers import timer_dispatch_scope
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.routine_provider import routine_fire_provider
from daimon.core.signed_server_access import list_refusal
from daimon.core.stores.backend_check import list_claimed_agent_work
from daimon.core.stores.domain import SANDBOX_KEY, stored_pin
from daimon.core.stores.feature_values import list_feature_values
from daimon.core.stores.long_jobs import list_agent_switch_jobs
from daimon.core.stores.mux_state import list_agent_binding_facts, list_channel_pin_facts
from daimon.core.stores.routines import list_routines_for_tenant
from daimon.core.stores.task_continuations import list_agent_switch_wakes
from daimon.core.stores.thread_models import list_agent_thread_model_choices
from daimon.core.stores.thread_sessions import list_recent_live_sessions_for_agent
from daimon.core.stores.watches import list_tenant_watches
from daimon.core.stores.workflows import get_version, list_workflows
from daimon.core.workflows.spec import AgentNode, ForEachNode, parse_spec
from mux.contracts.ids import Provider
from sqlalchemy.ext.asyncio import AsyncSession

Verdict = Literal["carries", "changes", "breaks", "breaks (accepted)", "unknown"]

_STORAGE_PROVIDER_WORDS: dict[Provider, str] = {
    "anthropic": "The Claude provider",
    "openai": "The chat API provider",
    "gemini": "The managed-agents provider",
    "selfhosted": "The self-hosted provider",
}


@dataclass(frozen=True)
class CheckItem:
    kind: str
    ref: str
    verdict: Verdict
    reason: str


@dataclass(frozen=True)
class CheckContext:
    platform: str
    agent_names: frozenset[str] = frozenset()
    now: datetime | None = None
    agent_id: str | None = None
    shared_mode: bool | None = None
    packs: tuple[tuple[str, bool | None, str | None], ...] = ()
    settings: Settings | None = None


async def signed_pack_facts(
    doors: Sequence[SignedIdentityServer],
    *,
    workspace: str,
    agent: str,
    agent_names: Sequence[str] = (),
    agent_id: uuid.UUID,
    relay_url: str | None,
    seeded: bool = False,
) -> tuple[tuple[str, bool | None, str | None], ...]:
    """Apply the relay's hosted access-list rule to signed servers in this workspace."""

    async def is_seeded() -> bool:
        return seeded

    facts: list[tuple[str, bool | None, str | None]] = []
    for door in doors:
        refusal = None
        for known_name in dict.fromkeys((agent, *agent_names)):
            refusal = await list_refusal(
                door,
                workspace=workspace,
                agent_name=known_name,
                agent_id=agent_id,
                is_seeded=is_seeded,
                must_be_named=True,
            )
            if refusal is None:
                break
        facts.append(
            (
                door.name,
                None if relay_url is None else refusal is None,
                "relay_unreadable" if relay_url is None else refusal,
            )
        )
    return tuple(facts)


def accepted_items(items: list[CheckItem], accepted: set[str]) -> list[CheckItem]:
    """An explicit, command-local acceptance leaves every broken item visible."""
    return [
        CheckItem(item.kind, item.ref, "breaks (accepted)", item.reason)
        if item.kind in accepted and item.verdict == "breaks"
        else item
        for item in items
    ]


def check_blocks(items: list[CheckItem]) -> bool:
    return any(item.verdict in ("breaks", "unknown") for item in items)


async def check_backend(
    session: AsyncSession,
    context: CheckContext,
    *,
    tenant_id: uuid.UUID,
    agent: str,
    target: Provider,
) -> list[CheckItem]:
    """List real rows. Unrehearsed future admission is explicitly unknown."""
    items: list[CheckItem] = []
    now = context.now or datetime.now(UTC)
    names = context.agent_names or frozenset({agent})

    def unknown(kind: str, ref: str, place: str, detail: str = "") -> CheckItem:
        return CheckItem(kind, ref, "unknown", f"1 {kind} in {place}; {detail}rehearse on staging.")

    routines = [
        row
        for row in await list_routines_for_tenant(session, tenant_id=tenant_id)
        if row.agent_id == context.agent_id or row.agent_name in names
    ]
    agent_ids = {row.agent_id for row in routines}
    if context.agent_id is not None:
        agent_ids.add(context.agent_id)
    agent_ids.update(
        str(derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=value)) for value in tuple(agent_ids)
    )
    routine_ids = {row.id for row in routines}
    for row in routines:
        place = f"{row.destination_kind}:{row.destination_id}"
        try:
            proposed = await routine_fire_provider(
                session, row, platform=context.platform, agent_provider=target
            )
        except Exception:
            detail = "Its provider could not be read; "
        else:
            detail = f"Resolves to {proposed}; next run was not tried; "
        if row.private:
            detail = "Private job; " + detail
        items.append(unknown("routine", str(row.id), place, detail))

    sandbox_values = await list_feature_values(session, tenant_id=tenant_id, keys=[SANDBOX_KEY])
    for value in sandbox_values:
        if value.value != "on" or not (
            value.tier == "agent"
            and value.agent_id in agent_ids
            or value.tier == "routine"
            and value.routine_id in routine_ids
        ):
            continue
        pin = stored_pin(value)
        place = (
            f"agent {value.agent_id}" if value.routine_id is None else f"routine {value.routine_id}"
        )
        detail = (
            "Stored provider unreadable; "
            if pin is None
            else f"Stored provider {pin.provider}; pin next run was not tried; "
        )
        items.append(
            unknown("sandbox_opt_in", str(value.routine_id or value.agent_id), place, detail)
        )

    wakes = await list_agent_switch_wakes(session, tenant_id=tenant_id, agent_ids=agent_ids)
    for wake in wakes:
        scope = timer_dispatch_scope(wake.platform, wake.thread_id)
        place = f"{scope} {wake.parent_channel_id}/{wake.thread_id}"
        due = wake.available_at.isoformat() if wake.available_at else "due now"
        kind = (
            "thread-timer"
            if wake.reason == "timer" and scope == "thread"
            else "timer"
            if wake.reason == "timer"
            else "pending_wake"
        )
        items.append(unknown(kind, str(wake.id), place, f"Reason {wake.reason}; due {due}; "))
    if len(wakes) == 501:
        items.append(unknown("wake_inventory", agent, "this agent", "More than 500 rows; "))

    jobs = await list_agent_switch_jobs(
        session, tenant_id=tenant_id, agent_ids=agent_ids, agent_name=agent
    )
    for job in jobs:
        place = f"{job.platform}:{job.parent_channel_id}/{job.thread_id}"
        items.append(
            unknown("long-job-wake", str(job.id), place, "Completion next run was not tried; ")
        )
    if len(jobs) == 501:
        items.append(unknown("long_job_inventory", agent, "this agent", "More than 500 rows; "))

    from daimon.core.workflows.lanes import agent_of
    from daimon.core.workflows.preflight import default_agent_name
    from daimon.core.workflows.spec import slug

    aliases = {slug(name) for name in names}
    default = default_agent_name(context.settings) if context.settings is not None else None
    for workflow in await list_workflows(session, tenant_id=tenant_id):
        if workflow.status != "active" or workflow.live_version is None:
            continue
        version = await get_version(
            session, tenant_id=tenant_id, workflow_id=workflow.id, number=workflow.live_version
        )
        if version is None:
            items.append(
                unknown("workflow", str(workflow.id), workflow.name, "Live version is missing; ")
            )
            continue
        try:
            spec = parse_spec(version.spec)
        except ValueError:
            items.append(
                unknown("workflow", str(workflow.id), workflow.name, "Spec is unreadable; ")
            )
            continue
        for node_id, node in spec.nodes.items():
            active = node.do if isinstance(node, ForEachNode) else node
            if not isinstance(active, AgentNode):
                continue
            chosen = agent_of(spec, active) or default
            if chosen is not None and slug(chosen) not in aliases:
                continue
            items.append(
                unknown(
                    "workflow_step",
                    f"{workflow.name}/{node_id}",
                    f"workflow {workflow.name}",
                    "Step next run was not tried; ",
                )
            )

    affected_channels = {
        channel
        for channel in (
            *(row.channel_id for row in routines),
            *(wake.parent_channel_id for wake in wakes),
            *(job.parent_channel_id for job in jobs),
        )
        if channel is not None
    }
    for pin in await list_channel_pin_facts(session, tenant_id=tenant_id):
        if pin.platform != context.platform or pin.channel_id not in affected_channels:
            continue
        items.append(
            unknown(
                "channel_pin",
                f"{pin.platform}:{pin.channel_id}",
                f"room {pin.channel_id}",
                f"Stored provider {pin.provider}; thread next run was not tried; ",
            )
        )
    primary_agent_id = context.agent_id or (routines[0].agent_id if routines else None)
    if primary_agent_id is not None:
        agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=primary_agent_id)
        for binding in await list_agent_binding_facts(
            session, tenant_id=tenant_id, agent_id=agent_uuid
        ):
            items.append(
                unknown(
                    "thread_binding",
                    f"{binding.platform}:{binding.channel_id}/{binding.thread_id}",
                    f"room thread {binding.thread_id}",
                    f"Stored provider {binding.provider}; next run was not tried; ",
                )
            )
        choices, truncated = await list_agent_thread_model_choices(
            session, tenant_id=tenant_id, agent_id=agent_uuid, ma_agent_id=primary_agent_id
        )
        for choice in choices:
            items.append(
                unknown(
                    "thread_model",
                    f"{choice.platform}:{choice.thread_id}",
                    f"thread {choice.thread_id}",
                    f"Explicit model {choice.model.id}; next run was not tried; ",
                )
            )
        if truncated:
            items.append(
                unknown("thread_model_inventory", agent, "this agent", "More picks exist; ")
            )
        conversations, truncated = await list_recent_live_sessions_for_agent(
            session, tenant_id=tenant_id, agent_id=agent_uuid, since=now - timedelta(days=14)
        )
        for conversation in conversations:
            items.append(
                unknown(
                    "conversation",
                    str(conversation.id),
                    f"thread {conversation.thread_id}",
                    "Next run was not tried; ",
                )
            )
        if truncated:
            items.append(
                unknown("conversation_inventory", agent, "this agent", "More conversations exist; ")
            )

    activities = await list_tenant_watches(session, tenant_id=tenant_id, now=now)
    for activity in activities:
        watch = activity.watch
        if watch.agent_id != context.agent_id and watch.agent_name not in names:
            continue
        ended = watch.expires_at is not None and watch.expires_at <= now
        end_words = "past its end date" if ended else "within its end date"
        place = f"{watch.delivery} {watch.parent_channel_id}/{watch.thread_id}"
        items.append(
            unknown(
                "watch",
                str(watch.id),
                place,
                f"Fired {watch.fire_count} time(s); {end_words}; delivery path was not run; ",
            )
        )
    if len(activities) == 500:
        items.append(unknown("watch_inventory", agent, "this agent", "More than 500 rows; "))

    if context.shared_mode is None or context.shared_mode:
        items.append(
            unknown("shared_thread", agent, "this agent", "Shared-thread next run was not tried; ")
        )
    if primary_agent_id is None:
        items.append(unknown("claimed_work", agent, "this agent", "Agent identity is unreadable; "))
    else:
        claimed, truncated = await list_claimed_agent_work(
            session,
            tenant_id=tenant_id,
            agent_id=primary_agent_id,
            agent_name=agent,
            agent_names=tuple(names),
            default_agent=default,
        )
        items.extend(
            CheckItem(
                "claimed_work", fact.ref, "breaks", f"{fact.kind} is active; wait, then rerun."
            )
            for fact in claimed
        )
        if not claimed:
            items.append(CheckItem("claimed_work", agent, "carries", "No claimed work."))
        if truncated:
            items.append(
                unknown("claimed_work", agent, "this agent", "More active work may exist; ")
            )

    for name, allowed, refusal in context.packs:
        access = "allowed" if allowed else "refused" if allowed is False else "unreadable"
        items.append(
            unknown(
                "pack",
                name,
                "this agent",
                f"Access-list read {access} ({refusal or 'no refusal'}); "
                "live relay next run was not tried; ",
            )
        )
    if context.packs:
        items.append(unknown("signed_relay", agent, "this agent", "Relay next run was not tried; "))
    if private_count := sum(row.private for row in routines):
        items.append(
            unknown(
                "private-job-create",
                agent,
                "this agent",
                f"Saved private jobs: {private_count}; create path was not run; ",
            )
        )
    items.append(
        CheckItem(
            "provider_storage",
            agent,
            "changes",
            f"{_STORAGE_PROVIDER_WORDS[target]} keeps each conversation at that provider.",
        )
    )
    return items
