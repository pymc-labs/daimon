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

With `teams_message_lifecycle` on a process is a `writer`: what its channel and group-chat
messages come to is written by the transitions of `message_endings` over `TEAMS_MESSAGES`, and
what a dead writer left there is the pass's, never the reclaim's. A 1:1 chat's messages
follow the steps above in both modes.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Collection
from dataclasses import dataclass, field
from datetime import datetime
from enum import IntEnum
from typing import Any, Literal, cast

import structlog
from daimon.core._models import MessageWorker, TeamsMessageAdmission, Tenant
from daimon.core.stores.domain import TeamsMessageAdmissionRow
from daimon.core.stores.message_endings import Key, MessageRows, owing, prunable
from daimon.core.stores.message_workers import pin_worker, register_stopped_worker, writer
from daimon.core.stores.worker_ownership import alive, owner_is_alive
from daimon.core.teams_threads import is_personal_chat
from pydantic import JsonValue
from sqlalchemy import (
    ColumnElement,
    CursorResult,
    Table,
    Text,
    and_,
    any_,
    case,
    delete,
    event,
    func,
    literal,
    not_,
    null,
    or_,
    select,
    tuple_,
    update,
)
from sqlalchemy.dialects.postgresql import ARRAY, insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session

log = structlog.get_logger()


type Mode = Literal["reader", "writer"]
type Kind = Literal["channel", "personal"]

TEAMS_MESSAGES = MessageRows(
    table=cast(Table, TeamsMessageAdmission.__table__),
    key=("tenant_id", "channel_id", "message_id"),
    body="message",
    intent=None,
    person="user_id",
    on_takeover={"notice_sent": False},  # a new owner's drain owes the chat its own notice
    extra=("conversation_id", "user_id", "sender_only"),
)


def teams_key(tenant_id: uuid.UUID, channel_id: str, message_id: str) -> Key:
    """One message's key. The only place that builds one, so its types always match."""
    return (tenant_id, channel_id, message_id)


class Claim(IntEnum):
    """What a claim came to. An `IntEnum`, so that only a refusal is false."""

    #: A duplicate, someone else's, or this process may not claim.
    NO = 0
    #: Mine, and waiting or kept as a receipt.
    ROW = 1
    #: The organisation has no record yet, so nothing was stored.
    ROWLESS = 2


def personal_rows() -> ColumnElement[bool]:
    """The messages of 1:1 chats, those an earlier release stored without a `kind` included."""
    c = TeamsMessageAdmission
    return or_(
        func.coalesce(c.kind == "personal", False),
        and_(c.kind.is_(None), func.coalesce(c.message["kind"].as_string() == "dm", False)),
    )


def channel_rows(tenant_id: uuid.UUID) -> ColumnElement[bool]:
    """One organisation's messages in channels and group chats: what the pass looks after.

    NULL for a row that says nothing of its kind, which is a match for neither side.
    """
    c = TeamsMessageAdmission
    return and_(
        c.tenant_id == tenant_id,
        or_(c.kind == "channel", and_(c.kind.is_(None), c.message["kind"].as_string() != "dm")),
    )


def seen_by_sender_only(column: bool | None, body: object) -> bool | None:
    """Whether only the bot could see a message: what its row says, else its stored words as
    they are. None when neither does: then nothing about it may be said or answered openly."""
    told = cast(dict[str, Any], body).get("is_targeted") if isinstance(body, dict) else None
    return told if column is None and isinstance(told, bool) else column


def classify(row: TeamsMessageAdmission) -> tuple[Kind, bool | None]:
    """A row's `kind` and `sender_only`, also when an earlier release wrote it.

    Read from the stored JSON as it is, so a body of an unknown shape still answers.
    """
    body: dict[str, Any] = row.message if isinstance(row.message, dict) else {}
    told = {"dm": "personal", "channel": "channel", "group": "channel"}.get(str(body.get("kind")))
    fallback = "personal" if is_personal_chat(row.conversation_id) else "channel"
    return (
        cast(Kind, row.kind or told or fallback),
        seen_by_sender_only(row.sender_only, body),
    )


def _take(row: TeamsMessageAdmission, owner_key: int) -> None:
    """Move a dead owner's waiting row to `owner_key`, with nothing left of what it was before.

    Its kind is settled first: once the owner changes, a row without one may belong to a
    writer, and neither the reclaim nor the pass would look at it.
    """
    row.kind, row.sender_only = classify(row)
    row.owner_key, row.notice_sent = owner_key, False
    row.ending = row.decided_at = row.shown_at = None
    row.offered_intent_id = row.pass_seen_at = None


def _keys(tenant_id: uuid.UUID, channel_id: str, message_ids: Collection[str]) -> tuple[Any, ...]:
    # One array: a parameter for each id would fail above 32,767 of them.
    ids = literal(list(message_ids), ARRAY(Text()))
    return (
        TeamsMessageAdmission.tenant_id == tenant_id,
        TeamsMessageAdmission.channel_id == channel_id,
        TeamsMessageAdmission.message_id == any_(ids),
    )


#: Every statement that locks several rows takes them in this order, so two cannot deadlock.
_IN_KEY_ORDER = (
    TeamsMessageAdmission.tenant_id,
    TeamsMessageAdmission.channel_id,
    TeamsMessageAdmission.message_id,
)


async def _keep_registered(session: AsyncSession, owner_key: int, mode: Mode) -> None:
    """Give a row that stays under `owner_key` a registration that outlives the commit.

    A prune may have taken this process's. Pinned again after registering: another claim
    of this process may have registered it first, and then only the pin keeps it.
    """
    while not await pin_worker(session, owner_key=owner_key):
        await register_stopped_worker(session, owner_key=owner_key, platform="teams", mode=mode)


def _never() -> bool:
    return False


async def _may_own(
    session: AsyncSession,
    owner_key: int,
    *,
    refused: Literal["keep", "drop", "leave"],
    mode: Mode = "reader",
    stopping: Callable[[], bool] = _never,
) -> bool:
    """Whether this process still counts as alive, asked once its admission row is locked.

    Its own statement, after any wait for that row: one that waited would judge the
    heartbeat as it stood before. The pin keeps the registration until the commit.
    `refused` says what the caller does with the row on a no: keep its new row under this
    key, drop it, or leave the row as it is. A row that is kept needs a registration to
    be finished by, in the `mode` the process started with. `stopping` is what this process
    knows of itself, sooner than others do: asked last, when no wait is left before the write.
    """
    registered = await pin_worker(session, owner_key=owner_key)
    if await owner_is_alive(session, owner_key) and not stopping():
        return True
    if refused == "keep":
        await _keep_registered(session, owner_key, mode)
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
    kind: Kind = "channel",
    sender_only: bool | None = None,
    mode: Mode = "reader",
    stopping: Callable[[], bool] = _never,
    unanswerable: Callable[[], bool] = _never,
    ended: bool = False,
) -> Claim:
    """Admit a message once, or reclaim it from a process that exited unhandled.

    `channel_id` is the channel (a thread's, without `;messageid=`) or the chat,
    and `message_id` the activity id: a Graph notification for the same channel
    message carries the same pair, so either delivery path collides here. With
    no `message` the row is handled at once (nothing to replay): permission to
    answer, for an answer not sent yet. With one it is kept until
    `finish_teams_messages`. With no tenant row there is nothing to
    record against: `ROWLESS`, and admission refuses the message. A process that no
    longer counts as alive gets `NO`; a `message` it was the first to see stays as
    its unhandled row, which a live process reclaims like any a dead one left. A
    `stopping` process still stores a new message, but takes none over; one that stops
    before the commit gets `TakeOverStopped` from it. So does a receipt once its answer can no
    longer be sent (`unanswerable`): it would hide the message from the next process.

    Only a `message` can take a row over: a receipt would leave the words waiting, to be
    answered beside the refusal it stands for. What a dead writer left in a channel is the
    pass's. And a writer takes no channel row here at all: its reclaim runs the message with
    the words, the age and the audience it was stored with.

    `ended`: nothing may run this `message`. It is stored as failed and not told, for the pass
    to ask its sender to send it again. One insert, so that no crash leaves it waiting.
    """
    if await session.scalar(select(Tenant.id).where(Tenant.id == tenant_id)) is None:
        return Claim.ROWLESS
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
            handled=ended or message is None,
            ending="failed" if ended else None,
            decided_at=func.clock_timestamp() if ended else None,
            message=message,  # None is a JSON null here and below, as in earlier releases
            sent_at=sent_at,
            kind=kind,
            sender_only=sender_only,
        )
        .on_conflict_do_nothing()
        .returning(TeamsMessageAdmission.message_id)
    )
    if inserted is not None:
        kept = message is not None
        refused = "keep" if kept else "drop"
        given_up = _never if kept else unanswerable
        admitted = await _may_own(session, owner_key, refused=refused, mode=mode, stopping=given_up)
        if admitted or kept:
            await attempt.commit()
            _stop_before_commit(session, given_up)
        else:  # A receipt left behind would hide the message from a restart's catch-up.
            await attempt.rollback()
        return Claim(admitted)
    await attempt.commit()
    if message is None:
        return Claim.NO
    row = await session.scalar(
        select(TeamsMessageAdmission)
        .where(*_keys(tenant_id, channel_id, [message_id]))
        .with_for_update()
    )
    if row is None or row.handled or row.owner_key == owner_key:
        return Claim.NO
    lives, writes = (
        await session.execute(select(alive(row.owner_key), writer(row.owner_key)))
    ).one()
    if lives or (classify(row)[0] == "channel" and (mode == "writer" or writes)):
        return Claim.NO
    if not await _may_own(session, owner_key, refused="leave", mode=mode, stopping=stopping):
        return Claim.NO
    _take(row, owner_key)
    await session.flush()
    _stop_before_commit(session, stopping)
    return Claim.ROW


async def record_settled_teams_message(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    channel_id: str,
    message_id: str,
    conversation_id: str,
    owner_key: int,
    sent_at: datetime,
    mode: Mode = "reader",
) -> None:
    """Keep a receipt for a message that was already answered, whoever records it.

    Unlike a claim it asks no permission: the answer is out, so a process that no longer
    counts as alive records it too, or a restart's catch-up would run the message again.
    A row that still waits for a turn is closed under this key, but never a channel row of a
    writer, which may be with a running reply: its own recovery finishes it. Another owner
    then starts
    none. A turn this process itself has queued can still run, but after a crash before it
    nobody runs the message again.
    """
    if await session.scalar(select(Tenant.id).where(Tenant.id == tenant_id)) is None:
        return
    settled = {"owner_key": owner_key, "handled": True, "message": None}
    # Not `writer(...)`: in a conflict's condition, its own query could not refer to the row.
    writers = select(MessageWorker.owner_key).where(MessageWorker.mode == "writer")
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
            where=and_(
                TeamsMessageAdmission.handled.is_(False),
                or_(TeamsMessageAdmission.owner_key.not_in(writers), personal_rows()),
            ),
        )
    )
    await _keep_registered(session, owner_key, mode)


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
            .order_by(*_IN_KEY_ORDER)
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


async def own_teams_messages(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    channel_id: str,
    message_ids: Collection[str],
    owner_key: int,
) -> set[str]:
    """Which of `message_ids` still wait under this owner and were offered to no reply."""
    ids = await session.scalars(
        select(TeamsMessageAdmission.message_id).where(
            *_keys(tenant_id, channel_id, message_ids),
            TeamsMessageAdmission.owner_key == owner_key,
            TeamsMessageAdmission.handled.is_(False),
            TeamsMessageAdmission.offered_intent_id.is_(None),
        )
    )
    return set(ids.all())


async def teams_message_standing(
    session: AsyncSession, *, key: Key, owner_key: int
) -> Literal["mine", "other", "none"]:
    """What a claim whose reply was lost left behind, read under the row's lock.

    `mine` is waiting under this process, which does not say by which of its tasks.
    """
    tenant_id, channel_id, message_id = key
    row = (
        await session.execute(
            select(TeamsMessageAdmission.owner_key, TeamsMessageAdmission.handled)
            .where(*_keys(tenant_id, channel_id, [message_id]))
            .with_for_update()
        )
    ).one_or_none()
    if row is None:
        return "none"
    return "mine" if row.owner_key == owner_key and not row.handled else "other"


async def teams_message_exists(session: AsyncSession, *, key: Key) -> bool:
    """Whether this message was routed before, whoever by and whatever came of it."""
    tenant_id, channel_id, message_id = key
    found = await session.scalar(
        select(literal(True)).where(*_keys(tenant_id, channel_id, [message_id]))
    )
    return found is not None


async def hold_teams_messages(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    channel_id: str,
    conversation_id: str,
    message_ids: Collection[str],
    owner_key: int,
    proceed: Callable[[], bool],
) -> str | None:
    """Record the restart notice on waiting messages; the id to answer, or None.

    None when they were told already, when none of them waits any more, or when
    `proceed`, asked once the chat's rows are locked, says no: nothing is written then. The
    caller sends the notice, and takes it back with `unhold_teams_message` when it cannot.
    An open notice told the whole chat; one for a message that only the bot could see went to
    its sender alone, and covers only that person's messages. So does one that nobody can tell.
    """
    chat = (
        TeamsMessageAdmission.tenant_id == tenant_id,
        TeamsMessageAdmission.channel_id == channel_id,
        TeamsMessageAdmission.conversation_id == conversation_id,
        TeamsMessageAdmission.owner_key == owner_key,
        TeamsMessageAdmission.handled.is_(False),
    )
    rows = (
        await session.execute(
            select(
                TeamsMessageAdmission.message_id,
                TeamsMessageAdmission.user_id,
                TeamsMessageAdmission.created_at,
                TeamsMessageAdmission.notice_sent,
                TeamsMessageAdmission.offered_intent_id,
                TeamsMessageAdmission.sender_only,
                TeamsMessageAdmission.message,
            )
            .where(*chat)
            .order_by(*_IN_KEY_ORDER)
            .with_for_update()
        )
    ).all()
    told = [
        (r.user_id, seen_by_sender_only(r.sender_only, r.message)) for r in rows if r.notice_sent
    ]
    wanted = set(message_ids)
    held = [
        r
        for r in rows
        if r.message_id in wanted
        and r.offered_intent_id is None
        and not any(alone is False or who == r.user_id for who, alone in told)
    ]
    if not held or not proceed():
        return None
    await session.execute(
        update(TeamsMessageAdmission)
        .where(*_keys(tenant_id, channel_id, [r.message_id for r in held]))
        .values(notice_sent=True)
    )
    return max(held, key=lambda r: (r.created_at, r.message_id)).message_id


async def unhold_teams_message(session: AsyncSession, *, key: Key, owner_key: int) -> bool:
    """Take back a restart notice that did not go out, so the chat's next message owes it."""
    tenant_id, channel_id, message_id = key
    result = await session.execute(
        update(TeamsMessageAdmission)
        .where(
            *_keys(tenant_id, channel_id, [message_id]),
            TeamsMessageAdmission.owner_key == owner_key,
            TeamsMessageAdmission.handled.is_(False),
            TeamsMessageAdmission.notice_sent.is_(True),
        )
        .values(notice_sent=False)
    )
    return cast(CursorResult[Any], result).rowcount > 0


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
        select(TeamsMessageAdmission.notice_sent)
        .where(*chat)
        .order_by(*_IN_KEY_ORDER)
        .with_for_update()
    )
    owed = not any(told.all())
    marked = await session.execute(
        update(TeamsMessageAdmission)
        .where(
            *chat,
            TeamsMessageAdmission.message_id == any_(literal(list(message_ids), ARRAY(Text()))),
            TeamsMessageAdmission.notice_sent.is_(False),
        )
        .values(notice_sent=True)
        .returning(TeamsMessageAdmission.message_id)
    )
    return owed and bool(marked.all())


@dataclass(frozen=True)
class ReclaimedRows:
    """A dead process's unhandled rows: to replay, and too old to, which are handled now and
    the caller's to tell. Those the pass tells are in neither."""

    replay: list[TeamsMessageAdmissionRow] = field(default_factory=list[TeamsMessageAdmissionRow])
    stale: list[TeamsMessageAdmissionRow] = field(default_factory=list[TeamsMessageAdmissionRow])


async def reclaim_teams_messages(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    owner_key: int,
    replay_after: datetime,
    horizon: datetime,
    mode: Mode = "reader",
    stopping: Callable[[], bool] = _never,
) -> ReclaimedRows:
    """Take every unhandled row a dead owner left since `horizon`, oldest sent first.

    Rows since `replay_after` move to `owner_key`, still unhandled, for replay.
    Older ones are handled here, before anyone is told: a lost notice is never
    repeated. Not those a writer finds in a channel or a group chat: they end `failed`, with
    the words that say where and for whom, and its pass repeats the notice until it is out.
    A row a live owner holds, or another reclaim has locked, is skipped.
    A taker that is `stopping`, or no longer counts as alive itself, takes nothing and
    closes nothing; one that stops before the commit gets `TakeOverStopped` from it.
    What a writer left in a channel or a group chat is the pass's, so it is left out.
    """
    found = (
        await session.scalars(
            select(TeamsMessageAdmission)
            .where(
                TeamsMessageAdmission.tenant_id == tenant_id,
                TeamsMessageAdmission.handled.is_(False),
                TeamsMessageAdmission.owner_key != owner_key,
                TeamsMessageAdmission.created_at >= horizon,
                or_(not_(writer(TeamsMessageAdmission.owner_key)), personal_rows()),
            )
            .order_by(*_IN_KEY_ORDER)
            .with_for_update(skip_locked=True)
            .execution_options(populate_existing=True)
        )
    ).all()
    rows = sorted(found, key=lambda row: (row.sent_at, row.created_at))
    taken = ReclaimedRows()
    if not rows:
        return taken
    alive = {key: await owner_is_alive(session, key) for key in {row.owner_key for row in rows}}
    if not await _may_own(session, owner_key, refused="leave", mode=mode, stopping=stopping):
        return taken
    for row in rows:
        if alive[row.owner_key]:
            continue
        row.kind, row.sender_only = classify(row)
        before = TeamsMessageAdmissionRow.model_validate(row)
        fresh = row.created_at >= replay_after
        _take(row, owner_key)
        if fresh:
            taken.replay.append(before)
        elif mode == "writer" and row.kind == "channel":
            row.handled, row.ending = True, "failed"
            row.decided_at = func.clock_timestamp()
        else:
            row.handled, row.message = True, None
            taken.stale.append(before)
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
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    before: datetime,
    owner_key: int,
    scope: ColumnElement[bool] | None = None,
) -> int:
    """Forget rows older than `before` that nothing will settle any more (`prunable`).

    `scope` names the rows a pass of this release still looks after; by default this
    organisation's channel and group-chat messages. Another organisation's rows are never
    this process's to prune.
    """
    where = prunable(
        TEAMS_MESSAGES,
        me=owner_key,
        before=before,
        scope=channel_rows(tenant_id) if scope is None else scope,
    )
    here = TeamsMessageAdmission.tenant_id == tenant_id
    # A plain read bounds the locked set before the costlier conditions run again under it.
    locked = (
        await session.execute(
            select(TeamsMessageAdmission.channel_id, TeamsMessageAdmission.message_id)
            .where(here, TeamsMessageAdmission.created_at < before, where)
            .order_by(*_IN_KEY_ORDER)
            .with_for_update(skip_locked=True)
        )
    ).all()
    if not locked:
        return 0
    channels = literal([row.channel_id for row in locked], ARRAY(Text()))
    messages = literal([row.message_id for row in locked], ARRAY(Text()))
    pair = tuple_(TeamsMessageAdmission.channel_id, TeamsMessageAdmission.message_id)
    gone = (
        await session.scalars(
            delete(TeamsMessageAdmission)
            .where(here, pair.in_(select(func.unnest(channels), func.unnest(messages))), where)
            .returning(owing(TEAMS_MESSAGES))
            .execution_options(synchronize_session=False)
        )
    ).all()
    if owed := sum(gone):
        log.warning("teams.admission.pruned_owing", rows=owed)
    return len(gone)


async def forget_teams_messages_for_user(
    session: AsyncSession, *, tenant_id: uuid.UUID, user_id: str
) -> int:
    """Forget one person in one tenant's admission rows. Idempotent.

    The row stays as a content-free receipt (handled, no words, no sender) until
    the 24 h prune: it is the key that keeps a catch-up or a redelivery from
    running the same message again, which would write the erased words back.
    An unhandled message of theirs is dropped, not replayed, and no notice stays owed.
    No row gets younger by it: `decided_at` is left alone.
    """
    theirs = (
        TeamsMessageAdmission.tenant_id == tenant_id,
        TeamsMessageAdmission.user_id == user_id,
    )
    await session.execute(
        select(TeamsMessageAdmission.message_id)
        .where(*theirs)
        .order_by(*_IN_KEY_ORDER)
        .with_for_update()
    )
    c = TeamsMessageAdmission
    open_ = or_(c.handled.is_(False), and_(c.ending.is_not(None), c.shown_at.is_(None)))
    result = await session.execute(
        update(TeamsMessageAdmission)
        .where(*theirs)
        .values(
            user_id=None,
            message=null(),
            handled=True,
            ending=case((open_, "expired"), else_=c.ending),
            pass_seen_at=case((open_, null()), else_=c.pass_seen_at),
            offered_intent_id=case((open_, null()), else_=c.offered_intent_id),
        )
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
