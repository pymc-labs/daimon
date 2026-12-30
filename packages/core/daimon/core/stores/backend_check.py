"""Read-only inventory of work already claimed for an agent."""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass

from daimon.core._models import (
    ChannelConfigRevision,
    HelperAsk,
    HostCallCard,
    LongJobRecord,
    ProviderBinding,
    ProviderBindingSlot,
    Routine,
    TaskContinuation,
    ThreadLease,
    ThreadSession,
    WorkflowRun,
    WorkflowStep,
    WorkflowVersion,
    WriteProof,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.long_jobs import scope as long_job_scope
from daimon.core.stores.mux_state import current_lease
from daimon.core.stores.routines import (
    _open_claim,  # pyright: ignore[reportPrivateUsage]
    _unfinished,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.workflows.lanes import agent_of
from daimon.core.workflows.spec import AgentNode, ForEachNode, parse_spec, slug
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.state.lease import Slot
from sqlalchemy import Integer, String, and_, cast, or_, select
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True)
class ClaimedWork:
    kind: str
    ref: str


async def list_claimed_agent_work(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    agent_uuid: uuid.UUID | None = None,
    agent_name: str,
    agent_names: Sequence[str] = (),
    default_agent: str | None = None,
) -> tuple[list[ClaimedWork], bool]:
    """List claims and running work, without treating queued wakes as a drain block."""
    agent_uuid = agent_uuid or derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
    spellings = (agent_id, str(agent_uuid))
    names = tuple(dict.fromkeys((agent_name, *agent_names)))
    await long_job_scope(session, tenant_id)
    queries = (
        (
            "write_proof",
            select(WriteProof.id).where(
                WriteProof.tenant_id == tenant_id,
                WriteProof.agent_id == agent_uuid,
                WriteProof.status.in_(("pending", "approved", "claimed")),
            ),
        ),
        (
            "claimed_wake",
            select(TaskContinuation.id).where(
                TaskContinuation.tenant_id == tenant_id,
                TaskContinuation.target_ma_agent_id.in_(spellings),
                TaskContinuation.status == "claimed",
            ),
        ),
        (
            "host_call",
            select(HostCallCard.id).where(
                HostCallCard.tenant_id == tenant_id,
                or_(
                    HostCallCard.executing_agent_id == agent_uuid,
                    HostCallCard.executing_ma_agent_id.in_(spellings),
                ),
                HostCallCard.status.in_(("pending", "approved", "executing")),
            ),
        ),
        (
            "helper_ask",
            select(HelperAsk.id).where(
                HelperAsk.tenant_id == tenant_id,
                HelperAsk.helper_agent_id.in_(spellings),
                HelperAsk.status.in_(("queued", "running")),
            ),
        ),
        (
            "long_job",
            select(LongJobRecord.id).where(
                LongJobRecord.tenant_id == tenant_id,
                or_(LongJobRecord.agent_id.in_(spellings), LongJobRecord.agent_name.in_(names)),
                LongJobRecord.state.in_(("queued", "launching", "running")),
            ),
        ),
    )
    lease_queries = (
        select(
            ThreadLease.id,
            ThreadLease.platform,
            ThreadLease.channel_id,
            ThreadLease.thread_id,
            ThreadLease.account_id,
        )
        .join(
            ThreadSession,
            and_(
                ThreadSession.tenant_id == ThreadLease.tenant_id,
                ThreadSession.platform == ThreadLease.platform,
                ThreadSession.channel_id == ThreadLease.channel_id,
                ThreadSession.thread_id == ThreadLease.thread_id,
                or_(
                    ThreadLease.account_id.is_(None),
                    ThreadLease.account_id == cast(ThreadSession.account_id, String),
                ),
            ),
        )
        .where(
            ThreadLease.tenant_id == tenant_id,
            ThreadLease.active.is_not(None),
            ThreadSession.ma_agent_id.in_(spellings),
            ThreadSession.status == "live",
        )
        .distinct(),
        select(
            ThreadLease.id,
            ThreadLease.platform,
            ThreadLease.channel_id,
            ThreadLease.thread_id,
            ThreadLease.account_id,
        )
        .join(
            ProviderBindingSlot,
            and_(
                ProviderBindingSlot.tenant_id == ThreadLease.tenant_id,
                ProviderBindingSlot.platform == ThreadLease.platform,
                ProviderBindingSlot.channel_id == ThreadLease.channel_id,
                ProviderBindingSlot.thread_id == ThreadLease.thread_id,
                ProviderBindingSlot.account_id.is_not_distinct_from(ThreadLease.account_id),
            ),
        )
        .join(
            ProviderBinding,
            and_(
                ProviderBinding.binding_id == ProviderBindingSlot.binding_id,
                ProviderBinding.generation == ProviderBindingSlot.generation,
            ),
        )
        .join(
            ChannelConfigRevision,
            and_(
                ChannelConfigRevision.tenant_id == ProviderBindingSlot.tenant_id,
                ChannelConfigRevision.platform == ProviderBindingSlot.platform,
                ChannelConfigRevision.channel_id == ProviderBindingSlot.channel_id,
                ChannelConfigRevision.local
                == ProviderBinding.binding["config_revision"].astext.cast(Integer),
            ),
        )
        .where(
            ThreadLease.tenant_id == tenant_id,
            ThreadLease.active.is_not(None),
            ChannelConfigRevision.agent_backend_ref[0].astext == str(agent_uuid),
        )
        .distinct(),
    )
    result: list[ClaimedWork] = []
    truncated = False
    for kind, query in queries:
        ids = (await session.scalars(query.limit(501))).all()
        result.extend(ClaimedWork(kind, str(value)) for value in ids[:500])
        truncated |= len(ids) > 500
    candidates = select(Routine).where(
        Routine.tenant_id == tenant_id,
        or_(Routine.agent_id.in_(spellings), Routine.agent_name.in_(names)),
        or_(
            Routine.delivery_status.in_(("pending", "claimed")),
            and_(Routine.last_fired_at.is_not(None), _unfinished()),
        ),
    )
    after_id: uuid.UUID | None = None
    routine_count = 0
    while True:
        page = (
            await session.scalars(
                candidates.where(Routine.id > after_id).order_by(Routine.id).limit(100)
                if after_id is not None
                else candidates.order_by(Routine.id).limit(100)
            )
        ).all()
        if not page:
            break
        for candidate in page:
            stored = RoutineRow.model_validate(candidate)
            open_claim = await session.scalar(select(Routine.id).where(_open_claim(stored)))
            if stored.delivery_status in ("pending", "claimed") or open_claim is not None:
                routine_count += 1
                if routine_count > 500:
                    truncated = True
                    break
                result.append(ClaimedWork("routine_fire", str(stored.id)))
        if routine_count > 500 or len(page) < 100:
            break
        after_id = page[-1].id
    held_ids: set[str] = set()
    unknown_held_ids: set[str] = set()
    for query in lease_queries:
        rows = (await session.execute(query.limit(501))).all()
        for lease_id, platform, channel_id, thread_id, account_id in rows[:500]:
            slot = Slot(
                thread=ThreadRef(
                    channel=ChannelRef(
                        tenant_id=str(tenant_id), platform=platform, channel_id=channel_id
                    ),
                    thread_id=thread_id,
                ),
                account_id=account_id,
            )
            lease = await current_lease(session, slot, lock=False)
            if isinstance(lease, tuple):
                held_ids.add(str(lease_id))
            elif lease == "invalid":
                unknown_held_ids.add(str(lease_id))
        truncated |= len(rows) > 500
    result.extend(ClaimedWork("thread_lease", lease_id) for lease_id in sorted(held_ids))
    result.extend(
        ClaimedWork("thread_lease_unknown", lease_id) for lease_id in sorted(unknown_held_ids)
    )

    rows = (
        await session.execute(
            select(WorkflowStep.id, WorkflowStep.node_id, WorkflowVersion.spec)
            .join(WorkflowRun, WorkflowRun.id == WorkflowStep.run_id)
            .join(
                WorkflowVersion,
                and_(
                    WorkflowVersion.workflow_id == WorkflowRun.workflow_id,
                    WorkflowVersion.number == WorkflowRun.version,
                ),
            )
            .where(
                WorkflowStep.tenant_id == tenant_id,
                WorkflowStep.status == "running",
                WorkflowRun.status == "running",
            )
            .limit(501)
        )
    ).all()
    aliases = {slug(name) for name in (agent_name, *agent_names)}
    for step_id, node_id, raw_spec in rows[:500]:
        try:
            spec = parse_spec(raw_spec)
            node = spec.nodes[node_id]
        except (ValueError, KeyError):
            result.append(ClaimedWork("workflow_step_unknown", str(step_id)))
            continue
        active = node.do if isinstance(node, ForEachNode) else node
        if (
            isinstance(active, AgentNode)
            and (chosen := agent_of(spec, active) or default_agent) is not None
            and slug(chosen) in aliases
        ):
            result.append(ClaimedWork("workflow_step", str(step_id)))
        elif (
            isinstance(active, AgentNode)
            and agent_of(spec, active) is None
            and default_agent is None
        ):
            result.append(ClaimedWork("workflow_step_unknown", str(step_id)))
    truncated |= len(rows) > 500
    return result, truncated
