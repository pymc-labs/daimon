"""Store for wait decisions, the inbox reads and the event buffer.

Opening and closing waits with their steps is `workflow_runs`; this module holds a wait's
answers (one per person, deduplicated by idempotency key), its decided state, where its
asks were posted on chat, and events held for event waits. Lock order stays run, wait, step.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Sequence
from datetime import datetime
from typing import Any, cast

from daimon.core._models import (
    WorkflowEventBuffer,
    WorkflowRun,
    WorkflowWait,
    WorkflowWaitAnswer,
    WorkflowWaitPost,
)
from daimon.core.cursor import Cursor
from daimon.core.stores.tenants import live_tenant_ids
from daimon.core.stores.workflow_reads import RunScope
from pydantic import BaseModel, ConfigDict
from sqlalchemy import and_, delete, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement


class _Row(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)


class Wait(_Row):
    id: uuid.UUID
    tenant_id: uuid.UUID
    run_id: uuid.UUID
    step_id: uuid.UUID
    kind: str
    status: str
    addressees: list[Any]
    deliver: str | None
    min_approvals: int
    shown: dict[str, Any] | None
    #: What an approval with `binds` covers: the digest of `shown["binds"]` at approval.
    shown_hash: str | None = None
    event_source: str | None
    event_key: str | None
    expires_at: datetime | None
    remind_at: datetime | None
    decision: str | None
    decided_by_account_id: uuid.UUID | None
    decided_via: str | None
    comment: str | None
    answer_text: str | None
    answer_values: dict[str, Any] | None
    answer_files: list[Any] | None
    opened_at: datetime
    closed_at: datetime | None


class BufferedEvent(_Row):
    id: uuid.UUID
    source: str
    event_key: str | None
    payload: dict[str, Any]
    received_at: datetime


async def get_wait(
    session: AsyncSession, wait_id: uuid.UUID, *, tenant_id: uuid.UUID | None = None
) -> Wait | None:
    stmt = select(WorkflowWait).where(WorkflowWait.id == wait_id)
    if tenant_id is not None:
        stmt = stmt.where(WorkflowWait.tenant_id == tenant_id)
    orm = await session.scalar(stmt)
    return Wait.model_validate(orm) if orm else None


async def lock_wait(session: AsyncSession, wait_id: uuid.UUID) -> Wait | None:
    """The wait, row locked; take the run's lock first."""
    stmt = select(WorkflowWait).where(WorkflowWait.id == wait_id).with_for_update()
    orm = await session.scalar(stmt.execution_options(populate_existing=True))
    return Wait.model_validate(orm) if orm else None


async def waits_of_step(session: AsyncSession, step_id: uuid.UUID) -> list[Wait]:
    rows = await session.scalars(
        select(WorkflowWait).where(WorkflowWait.step_id == step_id).order_by(WorkflowWait.opened_at)
    )
    return [Wait.model_validate(r) for r in rows]


async def waits_by_id(
    session: AsyncSession, wait_ids: Sequence[uuid.UUID]
) -> dict[uuid.UUID, Wait]:
    if not wait_ids:
        return {}
    rows = await session.scalars(select(WorkflowWait).where(WorkflowWait.id.in_(wait_ids)))
    return {r.id: Wait.model_validate(r) for r in rows}


async def add_answer(
    session: AsyncSession,
    *,
    wait: Wait,
    account_id: uuid.UUID,
    route: str,
    via: str,
    comment: str | None,
    idempotency_key: str | None,
    now: datetime,
) -> bool:
    """Record one person's answer; False when they (or this key) answered already."""
    inserted = await session.scalar(
        insert(WorkflowWaitAnswer)
        .values(
            tenant_id=wait.tenant_id,
            wait_id=wait.id,
            account_id=account_id,
            route=route,
            via=via,
            comment=comment,
            idempotency_key=idempotency_key,
            answered_at=now,
        )
        .on_conflict_do_nothing()
        .returning(WorkflowWaitAnswer.id)
    )
    return inserted is not None


async def count_answers(session: AsyncSession, wait_id: uuid.UUID, route: str) -> int:
    """Distinct people who answered `route`."""
    found = await session.scalar(
        select(func.count(func.distinct(WorkflowWaitAnswer.account_id))).where(
            WorkflowWaitAnswer.wait_id == wait_id, WorkflowWaitAnswer.route == route
        )
    )
    return found or 0


async def pending_people(
    session: AsyncSession, run_ids: Collection[uuid.UUID]
) -> dict[uuid.UUID, set[str]]:
    """Per run, the account ids asked by an open approval or question who have not
    answered it yet."""
    if not run_ids:
        return {}
    waits = (
        await session.execute(
            select(WorkflowWait.id, WorkflowWait.run_id, WorkflowWait.addressees).where(
                WorkflowWait.run_id.in_(run_ids),
                WorkflowWait.status == "waiting",
                WorkflowWait.kind.in_(("approval", "question")),
            )
        )
    ).all()
    answered = (
        await session.execute(
            select(WorkflowWaitAnswer.wait_id, WorkflowWaitAnswer.account_id).where(
                WorkflowWaitAnswer.wait_id.in_([w.id for w in waits])
            )
        )
    ).all()
    done = {(a.wait_id, str(a.account_id)) for a in answered}
    out: dict[uuid.UUID, set[str]] = {}
    for w in waits:
        asked = {str(a) for a in cast("list[object]", w.addressees or [])}
        out.setdefault(w.run_id, set()).update(a for a in asked if (w.id, a) not in done)
    return out


async def dm_addressee_ids(session: AsyncSession, run_id: uuid.UUID) -> set[str]:
    """The account ids a run's asks reached by DM, open or closed."""
    rows = await session.scalars(
        select(WorkflowWait.addressees).where(
            WorkflowWait.run_id == run_id, WorkflowWait.deliver == "dm"
        )
    )
    return {str(a) for addressees in rows for a in cast("list[object]", addressees or [])}


async def decide(
    session: AsyncSession,
    wait_id: uuid.UUID,
    *,
    status: str,
    decision: str | None,
    by: uuid.UUID | None,
    via: str | None,
    comment: str | None = None,
    text: str | None = None,
    values: dict[str, Any] | None = None,
    files: list[Any] | None = None,
    shown: dict[str, Any] | None = None,
    shown_hash: str | None = None,
    now: datetime,
) -> None:
    """Close the wait; `shown` and `shown_hash` replace what it showed when given."""
    covered = {} if shown is None else {"shown": shown, "shown_hash": shown_hash}
    await session.execute(
        update(WorkflowWait)
        .where(WorkflowWait.id == wait_id)
        .values(
            **covered,
            status=status,
            decision=decision,
            decided_by_account_id=by,
            decided_via=via,
            comment=comment,
            answer_text=text,
            answer_values=values,
            answer_files=files,
            closed_at=now,
        )
    )


async def set_remind_at(
    session: AsyncSession, wait_id: uuid.UUID, remind_at: datetime | None
) -> None:
    await session.execute(
        update(WorkflowWait).where(WorkflowWait.id == wait_id).values(remind_at=remind_at)
    )


def _askable(
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    admin: bool,
    groups: Collection[str],
    scope: RunScope,
    closed_since: datetime | None,
) -> list[ColumnElement[bool]]:
    """The conditions for the approvals and questions one person may answer
    (`workflows.waits.may_answer`, in SQL): those still open, and with `closed_since`
    those answered since."""
    approvers = WorkflowWait.shown["approvers"]
    asked = [WorkflowWait.addressees.contains([str(account_id)])]
    if admin:
        asked.append(approvers.contains(["admins"]))
    asked += [approvers.contains([f"role:{g}"]) for g in groups]
    # A thread's ask goes to anyone who may see the run.
    seen = select(WorkflowRun.id).where(WorkflowRun.tenant_id == tenant_id, scope.clause())
    asked.append(and_(approvers.contains(["thread"]), WorkflowWait.run_id.in_(seen)))
    still = WorkflowWait.status == "waiting"
    return [
        WorkflowWait.tenant_id == tenant_id,
        WorkflowWait.kind.in_(("approval", "question")),
        or_(*asked),
        still
        if closed_since is None
        else or_(
            still, and_(WorkflowWait.status == "completed", WorkflowWait.closed_at >= closed_since)
        ),
    ]


async def count_open_asks(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    admin: bool,
    groups: Collection[str],
    scope: RunScope,
) -> int:
    """How many open approvals and questions one person may answer."""
    where = _askable(
        tenant_id=tenant_id,
        account_id=account_id,
        admin=admin,
        groups=groups,
        scope=scope,
        closed_since=None,
    )
    return await session.scalar(select(func.count()).select_from(WorkflowWait).where(*where)) or 0


async def inbox_waits(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    admin: bool,
    groups: Collection[str],
    scope: RunScope,
    closed_since: datetime | None,
    before: Cursor | None = None,
    limit: int = 100,
) -> list[Wait]:
    """The approvals and questions one person may answer, newest first, after the cursor
    `before`: those still open, and with `closed_since` those answered since."""
    query = select(WorkflowWait).where(
        *_askable(
            tenant_id=tenant_id,
            account_id=account_id,
            admin=admin,
            groups=groups,
            scope=scope,
            closed_since=closed_since,
        )
    )
    if before is not None:
        at, key = before
        query = query.where(
            or_(
                WorkflowWait.opened_at < at,
                and_(WorkflowWait.opened_at == at, WorkflowWait.id < key),
            )
        )
    rows = await session.scalars(
        query.order_by(WorkflowWait.opened_at.desc(), WorkflowWait.id.desc()).limit(limit)
    )
    return [Wait.model_validate(r) for r in rows]


async def open_event_waits(session: AsyncSession, *, limit: int) -> list[Wait]:
    rows = await session.scalars(
        select(WorkflowWait)
        .where(
            WorkflowWait.status == "waiting",
            WorkflowWait.kind == "event",
            WorkflowWait.tenant_id.in_(live_tenant_ids()),
        )
        .order_by(WorkflowWait.opened_at)
        .limit(limit)
    )
    return [Wait.model_validate(r) for r in rows]


# --- the event buffer ---


async def buffer_event(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    source: str,
    event_key: str | None,
    payload: dict[str, Any],
    now: datetime,
    expires_at: datetime,
) -> None:
    session.add(
        WorkflowEventBuffer(
            tenant_id=tenant_id,
            source=source,
            event_key=event_key,
            payload=payload,
            received_at=now,
            expires_at=expires_at,
        )
    )
    await session.flush()


async def buffered_for(session: AsyncSession, wait: Wait, *, now: datetime) -> list[BufferedEvent]:
    """Unexpired events for the wait's source (and key, when it has one), oldest first."""
    assert wait.event_source is not None
    stmt = select(WorkflowEventBuffer).where(
        WorkflowEventBuffer.tenant_id == wait.tenant_id,
        WorkflowEventBuffer.source == wait.event_source,
        WorkflowEventBuffer.expires_at > now,
    )
    if wait.event_key is not None:
        stmt = stmt.where(WorkflowEventBuffer.event_key == wait.event_key)
    rows = await session.scalars(stmt.order_by(WorkflowEventBuffer.received_at).limit(50))
    return [BufferedEvent.model_validate(r) for r in rows]


async def take_event(session: AsyncSession, event_id: uuid.UUID) -> bool:
    """Consume a buffered event; False when another wait took it first."""
    gone = await session.scalar(
        delete(WorkflowEventBuffer)
        .where(WorkflowEventBuffer.id == event_id)
        .returning(WorkflowEventBuffer.id)
    )
    return gone is not None


async def source_used(session: AsyncSession, *, tenant_id: uuid.UUID, source: str) -> bool:
    """An event for `source` is held, or a wait on it was already answered."""
    held = await session.scalar(
        select(WorkflowEventBuffer.id).where(
            WorkflowEventBuffer.tenant_id == tenant_id, WorkflowEventBuffer.source == source
        )
    )
    taken = await session.scalar(
        select(WorkflowWait.id).where(
            WorkflowWait.tenant_id == tenant_id,
            WorkflowWait.event_source == source,
            WorkflowWait.status == "completed",
        )
    )
    return held is not None or taken is not None


async def drop_expired_events(session: AsyncSession, *, now: datetime) -> None:
    await session.execute(delete(WorkflowEventBuffer).where(WorkflowEventBuffer.expires_at <= now))


class WaitPost(_Row):
    id: uuid.UUID
    tenant_id: uuid.UUID
    wait_id: uuid.UUID
    platform: str
    channel_id: str
    thread_id: str | None
    message_id: str
    addressee_account_id: uuid.UUID | None
    created_at: datetime


async def record_post(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    wait_id: uuid.UUID,
    platform: str,
    channel_id: str,
    thread_id: str | None,
    message_id: str,
    addressee_account_id: uuid.UUID | None,
) -> WaitPost:
    orm = WorkflowWaitPost(
        tenant_id=tenant_id,
        wait_id=wait_id,
        platform=platform,
        channel_id=channel_id,
        thread_id=thread_id,
        message_id=message_id,
        addressee_account_id=addressee_account_id,
    )
    session.add(orm)
    await session.flush()
    return WaitPost.model_validate(orm)


async def posts_of_wait(session: AsyncSession, wait_id: uuid.UUID) -> list[WaitPost]:
    found = await session.scalars(
        select(WorkflowWaitPost)
        .where(WorkflowWaitPost.wait_id == wait_id)
        .order_by(WorkflowWaitPost.created_at, WorkflowWaitPost.id)
    )
    return [WaitPost.model_validate(o) for o in found]


async def posts_by_message(
    session: AsyncSession,
    *,
    tenant_ids: Sequence[uuid.UUID] | None,
    platform: str,
    message_id: str,
    wait_id: uuid.UUID,
) -> list[tuple[WaitPost, Wait]]:
    """`wait_id`'s asks posted as `message_id`, whatever the wait's state: its buttons' presses.

    `tenant_ids` None: the platform's message ids are global (a Discord DM)."""
    stmt = (
        select(WorkflowWaitPost, WorkflowWait)
        .join(WorkflowWait, WorkflowWait.id == WorkflowWaitPost.wait_id)
        .where(
            WorkflowWaitPost.platform == platform,
            WorkflowWaitPost.message_id == message_id,
            WorkflowWaitPost.wait_id == wait_id,
        )
    )
    if tenant_ids is not None:
        stmt = stmt.where(WorkflowWaitPost.tenant_id.in_(tenant_ids))
    rows = (await session.execute(stmt)).all()
    return [(WaitPost.model_validate(post), Wait.model_validate(wait)) for post, wait in rows]


async def tenant_of_post(
    session: AsyncSession, *, platform: str, message_id: str
) -> uuid.UUID | None:
    """The workspace whose ask was posted as `message_id`, on a platform whose ids are global."""
    stmt = (
        select(WorkflowWaitPost.tenant_id)
        .where(WorkflowWaitPost.platform == platform, WorkflowWaitPost.message_id == message_id)
        .limit(1)
    )
    return (await session.execute(stmt)).scalar_one_or_none()


async def message_answered(
    session: AsyncSession,
    *,
    tenant_ids: Sequence[uuid.UUID],
    platform: str,
    thread_id: str | None,
    reply_to: str | None,
    idempotency_key: str,
) -> bool:
    """Whether this message answered an ask already, open or over, posted where it was
    written: message ids are unique only within a conversation."""
    places = ((WorkflowWaitPost.message_id, reply_to), (WorkflowWaitPost.thread_id, thread_id))
    found = await session.scalar(
        select(WorkflowWaitAnswer.id)
        .join(WorkflowWaitPost, WorkflowWaitPost.wait_id == WorkflowWaitAnswer.wait_id)
        .where(
            WorkflowWaitPost.tenant_id.in_(tenant_ids),
            WorkflowWaitPost.platform == platform,
            or_(*(column == value for column, value in places if value is not None)),
            WorkflowWaitAnswer.idempotency_key == idempotency_key,
        )
        .limit(1)
    )
    return found is not None


async def list_open_posts_for(
    session: AsyncSession,
    *,
    tenant_ids: Sequence[uuid.UUID],
    platform: str,
    thread_id: str | None,
    reply_to: str | None,
    sent_at: datetime | None = None,
) -> list[tuple[WaitPost, Wait]]:
    """The open asks a message may answer, one post each, newest first: the one it replies
    to, else those posted into its thread. Given `sent_at`, those open at that time, also when
    they are over by now."""
    open_then: list[ColumnElement[bool]] = [WorkflowWait.status == "waiting"]
    if sent_at is not None:
        open_then = [
            WorkflowWait.opened_at <= sent_at,
            or_(WorkflowWait.status == "waiting", WorkflowWait.closed_at > sent_at),
        ]
    for column, value in (
        (WorkflowWaitPost.message_id, reply_to),
        (WorkflowWaitPost.thread_id, thread_id),
    ):
        if value is None:
            continue
        rows = (
            await session.execute(
                select(WorkflowWaitPost, WorkflowWait)
                .join(WorkflowWait, WorkflowWait.id == WorkflowWaitPost.wait_id)
                .where(
                    WorkflowWaitPost.tenant_id.in_(tenant_ids),
                    WorkflowWaitPost.platform == platform,
                    column == value,
                    *open_then,
                )
                .order_by(WorkflowWaitPost.created_at.desc())
            )
        ).all()
        found: dict[uuid.UUID, tuple[WaitPost, Wait]] = {}
        for post, wait in rows:
            found.setdefault(wait.id, (WaitPost.model_validate(post), Wait.model_validate(wait)))
        if found:
            return list(found.values())
    return []
