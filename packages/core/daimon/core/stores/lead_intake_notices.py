"""Lead intake notices' data: who is told, what is due, and each delivery's claim.

`daimon.core.lead_intake_notices` builds and delivers the notices from these reads.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Final, Literal
from uuid import UUID, uuid4

from daimon.core._models import (
    LeadIntakeConfig,
    LeadIntakeExecution,
    LeadIntakeFailure,
    LeadIntakeNotice,
    LeadIntakeRecord,
    LeadMailboxMessageRecord,
    LeadMailboxScanRecord,
    PlatformPrincipal,
    Routine,
    Workflow,
    WorkflowRun,
)
from daimon.core.lead_intake import IntakeConfig, IntakePolicy
from sqlalchemy import and_, delete, exists, false, func, or_, select, true, union_all, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

#: How far back failing runs are read.
RUN_LOOKBACK: Final = timedelta(days=2)
#: A delivery left `sending` this long belongs to a process that died; take it again.
STALE_SENDING: Final = timedelta(minutes=10)
#: How long a scan may run: one still running after its fire ended and this long after it
#: started died with its process. The longest Gmail scan is far shorter.
SCAN_GRACE: Final = timedelta(minutes=30)

Outcome = Literal["sent", "refused", "retry"]

#: Refusals the agent caused (a draft it can fix): they do not make a run a failure.
_AGENT_SLIPS: Final = frozenset(
    {
        "classification_unknown",
        "draft_invalid",
        "intake_busy",
        "lead_dossier_required",
        "message_id_required",
        "source_identity_mismatch",
        "source_invalid",
    }
)


async def recipients(
    session: AsyncSession, tenant_id: UUID, config: IntakeConfig, policy: IntakePolicy
) -> tuple[str, ...]:
    if policy.owner_user_ids:
        return policy.owner_user_ids
    if config.routine_id is not None:
        owner = await session.scalar(
            select(Routine.created_by_user_id).where(
                Routine.id == config.routine_id, Routine.tenant_id == tenant_id
            )
        )
        return (owner,) if owner else ()
    if config.workflow_id is not None:
        owners = await session.scalars(
            select(PlatformPrincipal.external_id)
            .join(Workflow, Workflow.owner_account_id == PlatformPrincipal.account_id)
            .where(
                Workflow.id == config.workflow_id,
                PlatformPrincipal.tenant_id == tenant_id,
                PlatformPrincipal.platform == "discord",
            )
        )
        return tuple(owners)
    return ()


async def failing(session: AsyncSession, tenant_id: UUID, now: datetime) -> bool | None:
    """Whether the last two finished runs both failed; None while the latest is unresolved.

    A run is a routine fire that scanned, submitted or was refused (a workflow run's lanes
    are not judged here). It is finished once its execution grant is gone: the fire ended.
    It failed when a scan of it failed or was left running past `SCAN_GRACE`, or it was
    refused for a reason the agent did not cause and recorded no mail. While either of the
    last two runs has a scan that may still be finishing, nothing is judged and an episode
    stays as it is.
    """
    since = now - RUN_LOOKBACK
    activity = union_all(
        select(
            LeadMailboxScanRecord.execution_id.label("run"),
            LeadMailboxScanRecord.started_at.label("at"),
            # A scan still running well after its run ended died with its process.
            (
                (LeadMailboxScanRecord.state == "failed")
                | (
                    (LeadMailboxScanRecord.state == "running")
                    & (LeadMailboxScanRecord.started_at < now - SCAN_GRACE)
                )
            ).label("broke"),
            false().label("refused"),
            false().label("recorded"),
            (
                (LeadMailboxScanRecord.state == "running")
                & (LeadMailboxScanRecord.started_at >= now - SCAN_GRACE)
            ).label("unsure"),
        ).where(
            LeadMailboxScanRecord.tenant_id == tenant_id,
            LeadMailboxScanRecord.execution_id.is_not(None),
            LeadMailboxScanRecord.started_at > since,
        ),
        select(
            LeadIntakeFailure.execution_id,
            LeadIntakeFailure.at,
            false(),
            LeadIntakeFailure.reason.not_in(_AGENT_SLIPS),
            false(),
            false(),
        ).where(
            LeadIntakeFailure.tenant_id == tenant_id,
            LeadIntakeFailure.routine_id.is_not(None),
            LeadIntakeFailure.execution_id.is_not(None),
            LeadIntakeFailure.at > since,
        ),
        select(
            LeadIntakeRecord.execution_id,
            LeadIntakeRecord.created_at,
            false(),
            false(),
            true(),
            false(),
        ).where(
            LeadIntakeRecord.tenant_id == tenant_id,
            LeadIntakeRecord.execution_id.is_not(None),
            LeadIntakeRecord.created_at > since,
        ),
    ).subquery()
    runs = (
        await session.execute(
            select(
                func.bool_or(activity.c.broke)
                | (func.bool_or(activity.c.refused) & ~func.bool_or(activity.c.recorded)),
                func.bool_or(activity.c.unsure),
            )
            .where(
                ~exists().where(
                    LeadIntakeExecution.tenant_id == tenant_id,
                    LeadIntakeExecution.id == activity.c.run,
                    LeadIntakeExecution.expires_at > now,
                )
            )
            .group_by(activity.c.run)
            .order_by(func.max(activity.c.at).desc())
            .limit(2)
        )
    ).all()
    if any(unsure for _, unsure in runs):
        return None
    return len(runs) == 2 and all(failed for failed, _ in runs)


async def failing_workflow(
    session: AsyncSession, tenant_id: UUID, workflow_id: UUID, now: datetime
) -> bool:
    """Whether the bound workflow's last two finished live runs both failed.

    A workflow's run records its own end: it failed when it ended `failed` or `timed_out`,
    whether or not it reached the mailbox. A cancelled run was stopped by a person and is
    not judged; a run still going is not finished.
    """
    ends = (
        await session.scalars(
            select(WorkflowRun.status)
            .where(
                WorkflowRun.tenant_id == tenant_id,
                WorkflowRun.workflow_id == workflow_id,
                WorkflowRun.mode == "live",
                WorkflowRun.ended_at.is_not(None),
                WorkflowRun.ended_at > now - RUN_LOOKBACK,
                WorkflowRun.status != "cancelled",
            )
            .order_by(WorkflowRun.ended_at.desc())
            .limit(2)
        )
    ).all()
    return len(ends) == 2 and all(status in ("failed", "timed_out") for status in ends)


async def clear_episode(
    sessions: async_sessionmaker[AsyncSession], tenant_id: UUID, kind: str
) -> None:
    """An episode ended: the next one is told again."""
    async with sessions() as session, session.begin():
        await session.execute(
            delete(LeadIntakeNotice).where(
                LeadIntakeNotice.tenant_id == tenant_id, LeadIntakeNotice.key.like(f"{kind}:%")
            )
        )


async def configured_tenants(sessions: async_sessionmaker[AsyncSession]) -> list[UUID]:
    async with sessions() as session:
        return list(await session.scalars(select(LeadIntakeConfig.tenant_id)))


async def deliveries(
    sessions: async_sessionmaker[AsyncSession], tenant_id: UUID
) -> dict[str, tuple[str, datetime]]:
    """Each delivery's key, state and last change, for one tenant."""
    async with sessions() as session:
        rows = await session.execute(
            select(LeadIntakeNotice.key, LeadIntakeNotice.state, LeadIntakeNotice.updated_at).where(
                LeadIntakeNotice.tenant_id == tenant_id
            )
        )
        return {key: (state, at) for key, state, at in rows.tuples()}


async def date_undated(
    sessions: async_sessionmaker[AsyncSession], tenant_id: UUID, now: datetime
) -> None:
    """A row an older release wrote has no time: its three hours start when first seen."""
    async with sessions() as session, session.begin():
        await session.execute(
            update(LeadMailboxMessageRecord)
            .where(
                LeadMailboxMessageRecord.tenant_id == tenant_id,
                LeadMailboxMessageRecord.disposition == "discovered",
                LeadMailboxMessageRecord.discovered_at.is_(None),
            )
            .values(discovered_at=now)
        )


async def candidates(
    session: AsyncSession, tenant_id: UUID, now: datetime
) -> list[tuple[UUID, str]]:
    """Ids and statuses of held mail and leads in review, newest first."""
    rows = await session.execute(
        select(LeadIntakeRecord.id, LeadIntakeRecord.status)
        .where(
            LeadIntakeRecord.tenant_id == tenant_id,
            LeadIntakeRecord.expires_at > now,
            LeadIntakeRecord.encrypted_payload.is_not(None),
            or_(
                and_(LeadIntakeRecord.status == "rejected", LeadIntakeRecord.needs_person),
                LeadIntakeRecord.status == "review",
            ),
        )
        .order_by(LeadIntakeRecord.created_at.desc())
    )
    return [(identity, status) for identity, status in rows.tuples()]


async def late_mail(session: AsyncSession, tenant_id: UUID, now: datetime, after: timedelta) -> int:
    """How many mails have waited undecided longer than `after`."""
    return int(
        await session.scalar(
            select(func.count()).where(
                LeadMailboxMessageRecord.tenant_id == tenant_id,
                LeadMailboxMessageRecord.disposition == "discovered",
                LeadMailboxMessageRecord.expires_at > now,
                LeadMailboxMessageRecord.discovered_at < now - after,
            )
        )
        or 0
    )


async def purge_deliveries(sessions: async_sessionmaker[AsyncSession], now: datetime) -> None:
    async with sessions() as session, session.begin():
        await session.execute(
            delete(LeadIntakeNotice).where(LeadIntakeNotice.created_at < now - timedelta(days=90))
        )


async def claim_delivery(
    sessions: async_sessionmaker[AsyncSession], tenant_id: UUID, key: str
) -> UUID | None:
    """The token of this poll's claim on the delivery, or None when another holds it.

    A claim is taken when there is none, or when a `sending` claim is stale (its process
    died); the time is the claim's own, so a long poll never makes a fresh claim stale.
    """
    now, token = datetime.now(UTC), uuid4()
    async with sessions() as session, session.begin():
        claimed = await session.scalar(
            insert(LeadIntakeNotice)
            .values(
                tenant_id=tenant_id,
                key=key,
                state="sending",
                owner_token=token,
                created_at=now,
                updated_at=now,
            )
            .on_conflict_do_update(
                index_elements=["tenant_id", "key"],
                set_={"updated_at": now, "owner_token": token},
                where=(LeadIntakeNotice.state == "sending")
                & (LeadIntakeNotice.updated_at < now - STALE_SENDING),
            )
            .returning(LeadIntakeNotice.key)
        )
    return token if claimed is not None else None


async def settle_delivery(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: UUID,
    key: str,
    token: UUID,
    outcome: Outcome,
) -> None:
    """Record a delivery's outcome under the claim's token; a retry frees the claim.

    A holder whose claim was taken over settles nothing.
    """
    where = (
        LeadIntakeNotice.tenant_id == tenant_id,
        LeadIntakeNotice.key == key,
        LeadIntakeNotice.owner_token == token,
        LeadIntakeNotice.state == "sending",
    )
    async with sessions() as session, session.begin():
        if outcome == "retry":
            await session.execute(delete(LeadIntakeNotice).where(*where))
        else:
            await session.execute(
                update(LeadIntakeNotice)
                .where(*where)
                .values(state=outcome, updated_at=datetime.now(UTC))
            )
