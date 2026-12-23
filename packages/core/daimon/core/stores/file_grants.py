"""One permission to edit one file for a while, and every edit made under it.

Two ways open one: a card pressed in a private chat (`chat`, one tool), and the person's own app
(`app`, every edit tool of the server). The key says which, so neither ever serves the other.
Every time is the database's own. The person's account row is locked before a permission is.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Final, Literal, cast

from daimon.core._models import Account, FileGrant, FileGrantAttempt
from daimon.core.stores import door_offers
from daimon.core.stores.door_offers import OfferKey
from daimon_door import FILE_KEY, FileFacts, read_file_facts
from sqlalchemy import (
    ColumnElement,
    Delete,
    Select,
    Update,
    and_,
    case,
    delete,
    func,
    or_,
    select,
    update,
)
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

LASTS: Final = timedelta(minutes=30)
MAX_ATTEMPTS: Final = 100
OPEN_FOR: Final = timedelta(seconds=120)
"""Longer than the relay's own 70 seconds, so no live process can still settle an open attempt."""
KEPT: Final = timedelta(hours=24)

type Origin = Literal["chat", "app"]
type Settled = Literal["confirmed", "failed", "uncertain"]
type Closed = Literal["none", "over", "changed", "off"]
type End = Literal[
    "cancelled",
    "unanswered",
    "not_shown",
    "stopped",
    "expired",
    "limit",
    "card_lost",
    "switched_off",
    "agent_changed",
    "agent_gone",
    "access_lost",
]


@dataclass(frozen=True, slots=True)
class Conversation:
    """Who, where, and through which agent and server. `id` is a chat's thread, or the
    conversation of the agent the person's own app talks to; never an argument of a call."""

    tenant_id: uuid.UUID
    account_id: uuid.UUID
    platform_user_id: str
    id: str
    agent_id: uuid.UUID
    server: str
    origin: Origin


@dataclass(frozen=True, slots=True)
class Permission:
    id: uuid.UUID
    until: datetime
    title: str


@dataclass(frozen=True, slots=True)
class Attempt:
    """One recorded edit, not sent yet. Settle it whatever happens next."""

    id: uuid.UUID
    grant_id: uuid.UUID
    until: datetime
    origin: Origin


def _now() -> ColumnElement[datetime]:
    return func.pg_catalog.clock_timestamp()


def _here(where: Conversation) -> ColumnElement[bool]:
    return and_(
        FileGrant.tenant_id == where.tenant_id,
        FileGrant.account_id == where.account_id,
        FileGrant.conversation == where.id,
        FileGrant.agent_id == where.agent_id,
        FileGrant.server == where.server,
        FileGrant.platform_user_id == where.platform_user_id,
        FileGrant.origin == where.origin,
    )


def _covers(tool: str) -> ColumnElement[bool]:
    return or_(FileGrant.origin == "app", FileGrant.tool == tool)


# --- what the server said about a file --------------------------------------------------------


def _offer(where: Conversation, file: str) -> OfferKey:
    return OfferKey(
        tenant_id=where.tenant_id,
        account_id=where.account_id,
        conversation=where.id,
        agent_id=where.agent_id,
        server=where.server,
        kind="file",
        subject=file,
    )


async def save_offer(
    db: AsyncSession, where: Conversation, facts: FileFacts, asked_at: datetime
) -> bool:
    kept = cast("dict[str, Any]", facts.meta()[FILE_KEY])
    return await door_offers.save(db, _offer(where, facts.id), facts=kept, asked_at=asked_at)


async def fresh_offer(db: AsyncSession, where: Conversation, file: str) -> FileFacts | None:
    offer = await door_offers.fresh(db, _offer(where, file))
    return None if offer is None else read_file_facts({FILE_KEY: dict(offer.facts)})


async def forget_offer(db: AsyncSession, where: Conversation, file: str) -> bool:
    return await door_offers.forget(db, _offer(where, file))


# --- opening one ------------------------------------------------------------------------------


async def ask(
    db: AsyncSession,
    where: Conversation,
    facts: FileFacts,
    *,
    tool: str,
    workspace_id: str,
    channel_id: str,
    asked_by: str,
    wait: timedelta,
    title_asked_at: datetime | None = None,
) -> uuid.UUID | None:
    """A question in a private chat, before its card is posted. None: one is open already."""
    if where.origin != "chat":
        raise ValueError("only a chat asks with a card")
    await _hold(db, where.account_id)
    await _end_overdue(db, _here(where), FileGrant.file_id == facts.id)
    taken = await db.scalar(
        select(FileGrant.id).where(
            _here(where),
            FileGrant.file_id == facts.id,
            FileGrant.tool == tool,
            FileGrant.status != "ended",
        )
    )
    if taken is not None:
        return None
    grant = _row(where, facts, tool=tool, title_asked_at=title_asked_at)
    grant.status = "asking"
    grant.workspace_id, grant.channel_id, grant.asked_by = workspace_id, channel_id, asked_by
    now = await _clock(db)
    grant.created_at, grant.ask_until = now, now + wait
    db.add(grant)
    await db.flush()
    return grant.id


async def allow(
    db: AsyncSession, grant_id: uuid.UUID, *, account_id: uuid.UUID, asked_by: str, opened_by: str
) -> Permission | None:
    """The person's press, while the process that asked still waits. None: too late."""
    await _hold(db, account_id)
    row = (
        await db.execute(
            update(FileGrant)
            .where(
                FileGrant.id == grant_id,
                FileGrant.account_id == account_id,
                FileGrant.platform_user_id == opened_by,
                FileGrant.status == "asking",
                FileGrant.asked_by == asked_by,
                FileGrant.ask_until > _now(),
            )
            .values(
                status="live",
                answered_at=_now(),
                expires_at=_now() + LASTS,
                opened_by=opened_by,
                version=FileGrant.version + 1,
            )
            .returning(FileGrant.id, FileGrant.expires_at, FileGrant.title)
            .execution_options(synchronize_session=False)
        )
    ).one_or_none()
    return None if row is None else Permission(row.id, row.expires_at, row.title)


async def open_from_app(
    db: AsyncSession, where: Conversation, facts: FileFacts, *, setup: str, generation: int
) -> Permission:
    """The person said yes in their own app. An earlier one for the same file here ends first."""
    if where.origin != "app":
        raise ValueError("a chat asks with a card")
    await _hold(db, where.account_id)
    await _end(db, "stopped", _here(where), FileGrant.file_id == facts.id)
    grant = _row(where, facts, tool=None, title_asked_at=None)
    grant.status, grant.setup, grant.generation = "live", setup, generation
    grant.opened_by = where.platform_user_id
    now = await _clock(db)
    grant.created_at, grant.expires_at = now, now + LASTS
    db.add(grant)
    await db.flush()
    return Permission(grant.id, now + LASTS, facts.title)


def _row(
    where: Conversation, facts: FileFacts, *, tool: str | None, title_asked_at: datetime | None
) -> FileGrant:
    return FileGrant(
        id=uuid.uuid4(),
        tenant_id=where.tenant_id,
        account_id=where.account_id,
        conversation=where.id,
        agent_id=where.agent_id,
        server=where.server,
        platform_user_id=where.platform_user_id,
        origin=where.origin,
        tool=tool,
        file_id=facts.id,
        file_kind=facts.kind,
        title=facts.title,
        title_asked_at=title_asked_at,
        version=1,
        shown_version=0,
        refresh_failures=0,
    )


# --- using one --------------------------------------------------------------------------------


async def usable(
    db: AsyncSession,
    where: Conversation,
    *,
    tool: str,
    file: str,
    setup: str | None = None,
    generation: int | None = None,
) -> Permission | Closed:
    """The live permission for this file here, its row locked until the transaction ends.

    From an app the caller passes the agent's setup as it is now, and the number of the switch
    for changes from apps, read under its lock in this transaction; None while it is off."""
    covered = and_(_here(where), FileGrant.file_id == file, _covers(tool))
    row = (
        await db.execute(
            select(
                FileGrant.id,
                FileGrant.expires_at,
                FileGrant.title,
                FileGrant.setup,
                FileGrant.generation,
            )
            .where(covered, FileGrant.status == "live")
            .with_for_update()
        )
    ).one_or_none()
    if row is None:
        ended = select(FileGrant.id).where(covered, FileGrant.status == "ended").limit(1)
        return "none" if await db.scalar(ended) is None else "over"
    assert row.expires_at is not None
    if row.expires_at <= await _clock(db):
        return "over"
    if where.origin == "app":
        if generation is None or generation != row.generation:
            return "off"
        if setup != row.setup:
            return "changed"
    return Permission(row.id, row.expires_at, row.title)


async def begin_attempt(
    db: AsyncSession,
    where: Conversation,
    *,
    tool: str,
    file: str,
    setup: str | None = None,
    generation: int | None = None,
    expected: uuid.UUID | None = None,
) -> Attempt | Closed:
    """Check the permission and record one edit in the caller's transaction, the last thing in
    it. Commit before signing. The 100th edit ends the permission and still runs."""
    found = await usable(db, where, tool=tool, file=file, setup=setup, generation=generation)
    if not isinstance(found, Permission):
        return found
    if expected is not None and found.id != expected:
        return "over"
    made = await db.scalar(select(func.count()).where(FileGrantAttempt.grant_id == found.id))
    if (made or 0) >= MAX_ATTEMPTS:
        return "over"
    attempt = uuid.uuid4()
    db.add(
        FileGrantAttempt(id=attempt, grant_id=found.id, state="open", started_at=await _clock(db))
    )
    await db.flush()
    if (made or 0) + 1 >= MAX_ATTEMPTS:
        await _end(db, "limit", FileGrant.id == found.id)
    return Attempt(attempt, found.id, found.until, where.origin)


async def settle(db: AsyncSession, attempt: Attempt, state: Settled) -> bool:
    """Keep the first answer and advance the permission's version for the card."""
    await db.execute(select(FileGrant.id).where(FileGrant.id == attempt.grant_id).with_for_update())
    settled = await _changed(
        db,
        update(FileGrantAttempt)
        .where(
            FileGrantAttempt.id == attempt.id,
            FileGrantAttempt.grant_id == attempt.grant_id,
            FileGrantAttempt.state == "open",
        )
        .values(state=state, settled_at=_now()),
    )
    if settled:
        await _advance_version(db, attempt.grant_id, settled)
    return bool(settled)


# --- ending one -------------------------------------------------------------------------------


async def end(db: AsyncSession, grant_id: uuid.UUID, reason: End, *, account_id: uuid.UUID) -> bool:
    """End one, asked or live, from its row alone. False: it had ended already."""
    await _hold(db, account_id)
    return bool(
        await _end(db, reason, FileGrant.id == grant_id, FileGrant.account_id == account_id)
    )


async def end_conversation(
    db: AsyncSession, where: Conversation, reason: End, *, file: str | None = None
) -> bool:
    await _hold(db, where.account_id)
    one = () if file is None else (FileGrant.file_id == file,)
    return bool(await _end(db, reason, _here(where), *one))


async def stop_app(db: AsyncSession, *, accounts: Sequence[uuid.UUID], user: str) -> list[str]:
    """End every file this person opened from an app. Answers with the titles still open."""
    for account in sorted(accounts):
        await _hold(db, account)
    return await _end(
        db,
        "stopped",
        FileGrant.account_id.in_(accounts),
        FileGrant.platform_user_id == user,
        FileGrant.origin == "app",
        FileGrant.expires_at > _now(),
    )


async def sweep(db: AsyncSession) -> None:
    """Settle overdue edits, end overdue permissions, and delete after a day.

    Leave permissions held by other transactions for the next sweep.
    """
    overdue = and_(
        FileGrantAttempt.state == "open", FileGrantAttempt.started_at <= _now() - OPEN_FOR
    )
    # Lock permissions before attempts, as settle and the cascading delete do.
    locked = await db.scalars(
        _lock_ids(
            select(FileGrantAttempt.id)
            .where(FileGrantAttempt.grant_id == FileGrant.id, overdue)
            .exists(),
            skip_locked=True,
        )
    )
    for grant_id in locked:
        settled = await _changed(
            db,
            update(FileGrantAttempt)
            .where(FileGrantAttempt.grant_id == grant_id, overdue)
            .values(state="uncertain", settled_at=_now()),
        )
        if settled:
            await _advance_version(db, grant_id, settled)
    await _end_overdue(db, skip_locked=True)
    old = _lock_ids(FileGrant.ended_at <= _now() - KEPT, skip_locked=True)
    await _changed(db, delete(FileGrant).where(FileGrant.id.in_(old)))


async def _advance_version(db: AsyncSession, grant_id: uuid.UUID, settled: int) -> None:
    await db.execute(
        update(FileGrant)
        .where(FileGrant.id == grant_id)
        .values(version=FileGrant.version + settled)
        .execution_options(synchronize_session=False)
    )


async def count_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    count = select(func.count()).where(FileGrant.account_id == account_id)
    return await session.scalar(count) or 0


async def delete_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """The attempts go with their permissions (`ON DELETE CASCADE`)."""
    owned = _lock_ids(FileGrant.account_id == account_id)
    return await _changed(session, delete(FileGrant).where(FileGrant.id.in_(owned)))


async def _clock(db: AsyncSession) -> datetime:
    now = await db.scalar(select(_now()))
    assert now is not None
    return now


async def _hold(db: AsyncSession, account_id: uuid.UUID) -> None:
    await db.execute(select(Account.id).where(Account.id == account_id).with_for_update())


def _lock_ids(*where: ColumnElement[bool], skip_locked: bool = False) -> Select[tuple[uuid.UUID]]:
    return (
        select(FileGrant.id)
        .where(*where)
        .order_by(FileGrant.id)
        .with_for_update(skip_locked=skip_locked)
    )


async def _end(
    db: AsyncSession,
    reason: End | ColumnElement[str],
    *where: ColumnElement[bool],
    skip_locked: bool = False,
) -> list[str]:
    locked = _lock_ids(FileGrant.status != "ended", *where, skip_locked=skip_locked)
    ended = await db.execute(
        update(FileGrant)
        .where(FileGrant.id.in_(locked))
        .values(status="ended", end_reason=reason, ended_at=_now(), version=FileGrant.version + 1)
        .returning(FileGrant.title)
        .execution_options(synchronize_session=False)
    )
    return list(ended.scalars())


async def _end_overdue(
    db: AsyncSession, *where: ColumnElement[bool], skip_locked: bool = False
) -> None:
    expired = and_(FileGrant.status == "live", FileGrant.expires_at <= _now())
    unanswered = and_(FileGrant.status == "asking", FileGrant.ask_until <= _now())
    if skip_locked:
        await _end(db, "expired", expired, *where, skip_locked=True)
        await _end(db, "unanswered", unanswered, *where, skip_locked=True)
    else:
        # A caller that waits for locks must take both kinds in the same id order.
        reason = case((FileGrant.status == "live", "expired"), else_="unanswered")
        await _end(db, reason, or_(expired, unanswered), *where)


async def _changed(db: AsyncSession, statement: Update | Delete) -> int:
    done = await db.execute(statement.execution_options(synchronize_session=False))
    return cast("CursorResult[Any]", done).rowcount
