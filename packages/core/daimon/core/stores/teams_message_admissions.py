"""One admission for each Teams message, across deliveries, restarts and drains.

Each step is one conditional write under the row lock, so two processes (or a
replay and a redelivery) never both win: `claim_teams_message` admits once or
reclaims a dead owner's unhandled row; `record_settled_teams_message` keeps a
receipt for what was already answered; `finish_teams_messages` is the fence
before a turn starts or any answer is sent; `mark_restart_notice` lets a drain
notice go out once; `reclaim_teams_messages` hands a boot what a dead process
left unhandled; `list_recent_teams_channels` names where a restart may have
missed some. A process is alive while it holds its advisory lock or its heartbeat
in `message_workers` is recent; only a live process may claim or reclaim.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Collection
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal, cast

import structlog
from daimon.core._models import TeamsMessageAdmission, Tenant
from daimon.core.stores.domain import TeamsMessageAdmissionRow
from daimon.core.stores.message_workers import pin_worker, register_stopped_worker
from daimon.core.stores.worker_ownership import owner_is_alive
from pydantic import JsonValue
from sqlalchemy import CursorResult, delete, event, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session

log = structlog.get_logger()


def _keys(tenant_id: uuid.UUID, channel_id: str, message_ids: Collection[str]) -> tuple[Any, ...]:
    return (
        TeamsMessageAdmission.tenant_id == tenant_id,
        TeamsMessageAdmission.channel_id == channel_id,
        TeamsMessageAdmission.message_id.in_(tuple(message_ids)),
    )


async def _keep_registered(session: AsyncSession, owner_key: int) -> None:
    """Give a row that stays under `owner_key` a registration that outlives the commit.

    A prune may have taken this process's. Pinned again after registering: another claim
    of this process may have registered it first, and then only the pin keeps it.
    """
    while not await pin_worker(session, owner_key=owner_key):
        # The mode it registered with at its start.
        await register_stopped_worker(session, owner_key=owner_key, platform="teams", mode="reader")


def _never() -> bool:
    return False


async def _may_own(
    session: AsyncSession,
    owner_key: int,
    *,
    refused: Literal["keep", "drop", "leave"],
    stopping: Callable[[], bool] = _never,
) -> bool:
    """Whether this process still counts as alive, asked once its admission row is locked.

    Its own statement, after any wait for that row: one that waited would judge the
    heartbeat as it stood before. The pin keeps the registration until the commit.
    `refused` says what the caller does with the row on a no: keep its new row under this
    key, drop it, or leave the row as it is. A row that is kept needs a registration to
    be finished by. `stopping` is what this process knows of itself, sooner than others do:
    asked last, when no wait is left before the write.
    """
    registered = await pin_worker(session, owner_key=owner_key)
    if await owner_is_alive(session, owner_key) and not stopping():
        return True
    if refused == "keep":
        await _keep_registered(session, owner_key)
    log.warning(
        "teams.admission.fenced", kept=refused != "drop", registered=registered, stopping=stopping()
    )
    return False


class TakeOverStopped(Exception):
    """The process was told to stop before its take-over was committed: nothing was taken."""


def _stop_before_commit(session: AsyncSession, stopping: Callable[[], bool]) -> None:
    """Ask `stopping` once more as the take-over is committed: a signal may have landed while
    the rows were written. On a yes the commit raises `TakeOverStopped` and is rolled back."""

    def check(_: Session) -> None:
        if stopping():
            raise TakeOverStopped

    event.listen(session.sync_session, "before_commit", check, once=True)


async def claim_teams_message(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    channel_id: str,
    message_id: str,
    conversation_id: str,
    owner_key: int,
    sent_at: datetime,
    user_id: str | None = None,
    message: dict[str, JsonValue] | None = None,
    stopping: Callable[[], bool] = _never,
) -> bool:
    """Admit a message once, or reclaim it from a process that exited unhandled.

    `channel_id` is the channel (a thread's, without `;messageid=`) or the chat,
    and `message_id` the activity id: a Graph notification for the same channel
    message carries the same pair, so either delivery path collides here. With
    no `message` the row is handled at once (nothing to replay): permission to
    answer, for an answer not sent yet. With one it is kept until
    `finish_teams_messages`. With no tenant row there is nothing to
    record against: True, and admission refuses the message. A process that no
    longer counts as alive gets False; a `message` it was the first to see stays as
    its unhandled row, which a live process reclaims like any a dead one left. A
    `stopping` process still stores a new message, but takes none over; one that stops
    before the commit gets `TakeOverStopped` from it.
    """
    if await session.scalar(select(Tenant.id).where(Tenant.id == tenant_id)) is None:
        return True
    attempt = await session.begin_nested()
    inserted = await session.scalar(
        insert(TeamsMessageAdmission)
        .values(
            tenant_id=tenant_id,
            channel_id=channel_id,
            message_id=message_id,
            conversation_id=conversation_id,
            user_id=user_id,
            owner_key=owner_key,
            handled=message is None,
            message=message,
            sent_at=sent_at,
        )
        .on_conflict_do_nothing()
        .returning(TeamsMessageAdmission.message_id)
    )
    if inserted is not None:
        kept = message is not None
        admitted = await _may_own(session, owner_key, refused="keep" if kept else "drop")
        if admitted or kept:
            await attempt.commit()
        else:  # A receipt left behind would hide the message from a restart's catch-up.
            await attempt.rollback()
        return admitted
    await attempt.commit()
    row = await session.scalar(
        select(TeamsMessageAdmission)
        .where(*_keys(tenant_id, channel_id, [message_id]))
        .with_for_update()
    )
    if row is None or row.handled or row.owner_key == owner_key:
        return False
    if await owner_is_alive(session, row.owner_key):
        return False
    if not await _may_own(session, owner_key, refused="leave", stopping=stopping):
        return False
    # A new owner's drain owes the chat its own notice.
    row.owner_key, row.notice_sent = owner_key, False
    await session.flush()
    _stop_before_commit(session, stopping)
    return True


async def record_settled_teams_message(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    channel_id: str,
    message_id: str,
    conversation_id: str,
    owner_key: int,
    sent_at: datetime,
) -> None:
    """Keep a receipt for a message that was already answered, whoever records it.

    Unlike a claim it asks no permission: the answer is out, so a process that no longer
    counts as alive records it too, or a restart's catch-up would run the message again.
    A row that still waits for a turn is closed under this key. Another owner then starts
    none. A turn this process itself has queued can still run, but after a crash before it
    nobody runs the message again.
    """
    if await session.scalar(select(Tenant.id).where(Tenant.id == tenant_id)) is None:
        return
    settled = {"owner_key": owner_key, "handled": True, "message": None}
    await session.execute(
        insert(TeamsMessageAdmission)
        .values(
            tenant_id=tenant_id,
            channel_id=channel_id,
            message_id=message_id,
            conversation_id=conversation_id,
            sent_at=sent_at,
            **settled,
        )
        .on_conflict_do_update(
            index_elements=["tenant_id", "channel_id", "message_id"],
            set_=settled,
            where=TeamsMessageAdmission.handled.is_(False),
        )
    )
    await _keep_registered(session, owner_key)


async def finish_teams_messages(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    channel_id: str,
    message_ids: Collection[str],
    owner_key: int,
    answered: bool = False,
    lost: Callable[[], bool] = _never,
) -> set[str]:
    """Mark this owner's messages handled and drop their content, before the turn or answer.

    One transaction for a whole batch. Returns the ids the caller may act on:
    its own, and any with no row (a form submit); one another process owns is
    left alone and left out. Idempotent for this owner.

    A process that is `lost`, or no longer counts as alive, may be cut off before it
    answers: its waiting messages stay for the next one, and are left out. Not those
    `answered` already, by a reply that took them or a notice: they would run again.
    """
    rows = (
        await session.execute(
            select(
                TeamsMessageAdmission.message_id,
                TeamsMessageAdmission.owner_key,
                TeamsMessageAdmission.handled,
            )
            .where(*_keys(tenant_id, channel_id, message_ids))
            .with_for_update()
        )
    ).all()
    taken = {row.message_id for row in rows if row.owner_key != owner_key}
    ours = [row.message_id for row in rows if row.owner_key == owner_key]
    waiting = {row.message_id for row in rows if row.owner_key == owner_key and not row.handled}
    if (
        waiting
        and not answered
        and not await _may_own(session, owner_key, refused="leave", stopping=lost)
    ):
        return set(message_ids) - taken - waiting
    if ours:
        await session.execute(
            update(TeamsMessageAdmission)
            .where(*_keys(tenant_id, channel_id, ours))
            .values(handled=True, message=None)
        )
    return set(message_ids) - taken


async def list_unhandled_teams_messages(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    channel_id: str,
    message_ids: Collection[str],
    owner_key: int,
) -> set[str]:
    """Which of `message_ids` this owner admitted and has not handled yet."""
    ids = await session.scalars(
        select(TeamsMessageAdmission.message_id).where(
            *_keys(tenant_id, channel_id, message_ids),
            TeamsMessageAdmission.owner_key == owner_key,
            TeamsMessageAdmission.handled.is_(False),
        )
    )
    return set(ids.all())


async def mark_restart_notice(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    channel_id: str,
    conversation_id: str,
    message_ids: Collection[str],
    owner_key: int,
) -> bool:
    """Record the restart notice on unhandled messages; True if their chat is still owed one.

    One notice per chat per drain: False once any of this owner's unhandled
    messages there carries it. The chat's rows are locked, so two holds agree.
    """
    chat = (
        TeamsMessageAdmission.tenant_id == tenant_id,
        TeamsMessageAdmission.channel_id == channel_id,
        TeamsMessageAdmission.conversation_id == conversation_id,
        TeamsMessageAdmission.owner_key == owner_key,
        TeamsMessageAdmission.handled.is_(False),
    )
    told = await session.scalars(
        select(TeamsMessageAdmission.notice_sent).where(*chat).with_for_update()
    )
    owed = not any(told.all())
    marked = await session.execute(
        update(TeamsMessageAdmission)
        .where(
            *chat,
            TeamsMessageAdmission.message_id.in_(tuple(message_ids)),
            TeamsMessageAdmission.notice_sent.is_(False),
        )
        .values(notice_sent=True)
        .returning(TeamsMessageAdmission.message_id)
    )
    return owed and bool(marked.all())


@dataclass(frozen=True)
class ReclaimedRows:
    """A dead process's unhandled rows: to replay, and too old to (now handled)."""

    replay: list[TeamsMessageAdmissionRow] = field(default_factory=list[TeamsMessageAdmissionRow])
    stale: list[TeamsMessageAdmissionRow] = field(default_factory=list[TeamsMessageAdmissionRow])


async def reclaim_teams_messages(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    owner_key: int,
    replay_after: datetime,
    horizon: datetime,
    stopping: Callable[[], bool] = _never,
) -> ReclaimedRows:
    """Take every unhandled row a dead owner left since `horizon`, oldest sent first.

    Rows since `replay_after` move to `owner_key`, still unhandled, for replay.
    Older ones are handled here, before anyone is told: a lost notice is never
    repeated. A row a live owner holds, or another reclaim has locked, is skipped.
    A taker that is `stopping`, or no longer counts as alive itself, takes nothing and
    closes nothing; one that stops before the commit gets `TakeOverStopped` from it.
    """
    rows = (
        await session.scalars(
            select(TeamsMessageAdmission)
            .where(
                TeamsMessageAdmission.tenant_id == tenant_id,
                TeamsMessageAdmission.handled.is_(False),
                TeamsMessageAdmission.owner_key != owner_key,
                TeamsMessageAdmission.created_at >= horizon,
            )
            .order_by(TeamsMessageAdmission.sent_at, TeamsMessageAdmission.created_at)
            .with_for_update(skip_locked=True)
        )
    ).all()
    taken = ReclaimedRows()
    if not rows:
        return taken
    alive = {key: await owner_is_alive(session, key) for key in {row.owner_key for row in rows}}
    if not await _may_own(session, owner_key, refused="leave", stopping=stopping):
        return taken
    for row in rows:
        if alive[row.owner_key]:
            continue
        before = TeamsMessageAdmissionRow.model_validate(row)
        fresh = row.created_at >= replay_after
        row.owner_key, row.notice_sent = owner_key, False
        if not fresh:
            row.handled, row.message = True, None
        (taken.replay if fresh else taken.stale).append(before)
    await session.flush()
    _stop_before_commit(session, stopping)
    return taken


async def list_recent_teams_channels(
    session: AsyncSession, *, tenant_id: uuid.UUID, since: datetime, limit: int
) -> list[str]:
    """The channels and chats with a message admitted since `since`, newest activity first."""
    ids = await session.scalars(
        select(TeamsMessageAdmission.channel_id)
        .where(
            TeamsMessageAdmission.tenant_id == tenant_id, TeamsMessageAdmission.created_at >= since
        )
        .group_by(TeamsMessageAdmission.channel_id)
        .order_by(func.max(TeamsMessageAdmission.created_at).desc())
        .limit(limit)
    )
    return list(ids)


async def prune_teams_messages(
    session: AsyncSession, *, tenant_id: uuid.UUID, before: datetime, owner_key: int
) -> int:
    """Forget rows older than `before`: handled ones, and dead owners' unhandled ones."""
    old = (TeamsMessageAdmission.tenant_id == tenant_id, TeamsMessageAdmission.created_at < before)
    owners = (
        await session.scalars(
            select(TeamsMessageAdmission.owner_key)
            .where(*old, TeamsMessageAdmission.handled.is_(False))
            .distinct()
        )
    ).all()
    dead = [o for o in owners if o != owner_key and not await owner_is_alive(session, o)]
    result = await session.execute(
        delete(TeamsMessageAdmission).where(
            *old,
            or_(TeamsMessageAdmission.handled.is_(True), TeamsMessageAdmission.owner_key.in_(dead)),
        )
    )
    return cast(CursorResult[Any], result).rowcount


async def forget_teams_messages_for_user(
    session: AsyncSession, *, tenant_id: uuid.UUID, user_id: str
) -> int:
    """Forget one person in one tenant's admission rows. Idempotent.

    The row stays as a content-free receipt (handled, no words, no sender) until
    the 24 h prune: it is the key that keeps a catch-up or a redelivery from
    running the same message again, which would write the erased words back.
    An unhandled message of theirs is dropped, not replayed.
    """
    result = await session.execute(
        update(TeamsMessageAdmission)
        .where(
            TeamsMessageAdmission.tenant_id == tenant_id, TeamsMessageAdmission.user_id == user_id
        )
        .values(user_id=None, message=None, handled=True)
    )
    await session.flush()
    return cast(CursorResult[Any], result).rowcount


async def count_teams_messages_for_user(
    session: AsyncSession, *, tenant_id: uuid.UUID, user_id: str
) -> int:
    """How many rows `forget_teams_messages_for_user` would clear."""
    stmt = (
        select(func.count())
        .select_from(TeamsMessageAdmission)
        .where(
            TeamsMessageAdmission.tenant_id == tenant_id, TeamsMessageAdmission.user_id == user_id
        )
    )
    return int((await session.execute(stmt)).scalar_one())
