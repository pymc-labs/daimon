"""Discord addressed-message admission, retention and bounded startup history selection.

With `discord_message_lifecycle` on a process is a `writer`: how its messages end is written
by the transitions of `message_endings` over `DISCORD_ROWS`. Otherwise it is a `reader`,
which handles its own messages as earlier releases did and leaves a writer's to the pass.
"""

from collections.abc import Callable, Collection, Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum, auto
from typing import Any, Literal, cast
from uuid import UUID

from daimon.core._models import DiscordMessageAdmission, ThreadSession, TurnCardIntent
from daimon.core.stores.direct_messages import DM_SCOPE_PREFIX
from daimon.core.stores.message_endings import NOTICE_ENDINGS, Key, MessageRows, take_over
from daimon.core.stores.message_workers import pin_worker, register_stopped_worker, writer
from daimon.core.stores.worker_ownership import alive, owner_is_alive
from sqlalchemy import (
    ColumnElement,
    DateTime,
    Select,
    Table,
    Text,
    Uuid,
    and_,
    any_,
    delete,
    exists,
    func,
    literal,
    not_,
    null,
    or_,
    select,
    update,
)
from sqlalchemy.dialects.postgresql import ARRAY, insert
from sqlalchemy.ext.asyncio import AsyncSession

type Mode = Literal["reader", "writer"]

DISCORD_ROWS = MessageRows(
    table=cast(Table, DiscordMessageAdmission.__table__),
    key=("tenant_id", "message_id"),
    intent="turn_card_intent_id",
    extra=("channel_id",),
)

#: How long a debt is kept for a server the bot has left, in case it is invited back.
DEBT_KEPT = timedelta(hours=24)

#: What a row forgets when it waits again: a decision, its notice and an offer.
_UNDECIDED: dict[str, Any] = {
    "ending": null(),
    "decided_at": null(),
    "shown_at": null(),
    "offered_intent_id": null(),
    "pass_seen_at": null(),
}


def discord_key(tenant_id: UUID, message_id: int | str) -> Key:
    """One message's key. The only place that builds one: 123 and "123" are two keys."""
    return (tenant_id, str(message_id))


class MessageClaim(Enum):
    NEW = auto()
    RECLAIMED = auto()


@dataclass(frozen=True)
class Pruned:
    """What one prune did."""

    #: Every row deleted, debts included.
    deleted: int
    #: Notices given up with a server the bot has left: deleted, or expired in place.
    debts: int
    #: Deleted rows that an old release had reopened after their notice was shown.
    reopened: int


async def routed_as_chat(session: AsyncSession, *, tenant_id: UUID, message_id: str) -> bool:
    """Whether the message has a row: only a message no workflow took is ever claimed."""
    return bool(
        await session.scalar(
            select(
                exists().where(
                    DiscordMessageAdmission.tenant_id == tenant_id,
                    DiscordMessageAdmission.message_id == message_id,
                )
            )
        )
    )


async def claim_message(
    session: AsyncSession,
    *,
    tenant_id: UUID,
    channel_id: str,
    message_id: str,
    owner_key: int,
    resume_owned: bool = False,
    mode: Mode = "reader",
    may_act: Callable[[], bool] = lambda: True,
) -> MessageClaim | None:
    """Claim once, or reclaim an unhandled receipt whose process no longer counts as alive.

    The row lock serializes competing workers. A process counts as alive while it holds its
    advisory lock or its heartbeat is recent, so a slow turn is not mistaken for a dead one.

    A writer's claim is also fenced, after the row is its own: a process others may count as
    dead, or one whose `may_act` says no, keeps the row waiting and gets None. The next
    process then answers the message or tells its sender. A reader never takes what a dead
    writer left: that is the pass's.
    """
    c = DiscordMessageAdmission
    this = (c.tenant_id == tenant_id, c.message_id == message_id)
    if mode == "writer" and resume_owned:
        # Before the thread check below: an opening mention that waited in its own thread
        # has the same id as that thread, and is not a duplicate of it.
        mine = await session.scalar(
            select(c).where(*this).with_for_update().execution_options(populate_existing=True)
        )
        if mine is not None and mine.owner_key == owner_key:
            waits = not mine.handled and mine.offered_intent_id is None and mine.picker_id is None
            if not waits or not await _may_claim(session, owner_key, may_act):
                return None
            return MessageClaim.RECLAIMED
    # Discord assigns the opening message ID to the thread it starts.
    # This also dedupes opening turns admitted before this ledger existed.
    if (
        await session.scalar(
            select(ThreadSession.id)
            .where(
                ThreadSession.tenant_id == tenant_id,
                ThreadSession.platform == "discord",
                ThreadSession.thread_id == message_id,
            )
            .limit(1)
        )
        is not None
    ):
        return None
    inserted = await session.scalar(
        insert(c)
        .values(
            tenant_id=tenant_id, channel_id=channel_id, message_id=message_id, owner_key=owner_key
        )
        .on_conflict_do_nothing()
        .returning(c.message_id)
    )
    if inserted is not None:
        if mode == "writer" and not await _may_claim(session, owner_key, may_act):
            return None
        return MessageClaim.NEW
    row = await session.scalar(
        select(c).where(*this).with_for_update().execution_options(populate_existing=True)
    )
    if row is None or row.handled:
        return None
    if row.owner_key == owner_key:
        # Only the local queue handoff uses this; gateway/replay duplicates
        # never resume a pending input that is already owned here.
        return MessageClaim.RECLAIMED if resume_owned and mode == "reader" else None
    if await owner_is_alive(session, row.owner_key):
        return None
    if mode == "writer":
        async with session.begin_nested() as savepoint:
            taken = await take_over(
                session,
                DISCORD_ROWS,
                [discord_key(tenant_id, message_id)],
                me=owner_key,
                owner=row.owner_key,
            )
            # Back to its dead owner: whoever still counts as alive finds it there.
            if taken and not may_act():
                await savepoint.rollback()
                return None
        return MessageClaim.RECLAIMED if taken else None
    if row.shown_at is not None or row.picker_id is not None:
        return None  # its sender was told already, or chooses an agent for it
    if await session.scalar(select(writer(row.owner_key))):
        return None
    await session.execute(update(c).where(*this).values(owner_key=owner_key, **_UNDECIDED))
    return MessageClaim.RECLAIMED


async def _may_claim(session: AsyncSession, me: int, may_act: Callable[[], bool]) -> bool:
    """Whether this process may have the row it just locked or inserted.

    After the lock: the wait for it can outlast the time after which others count this
    process as dead. The pin keeps the registration for as long as the row names it. A
    process silent for long enough can have lost it, and the row would then wait under a key
    that no recovery knows as a writer's. It gets a stopped one, which no beat revives.
    """
    if not await pin_worker(session, owner_key=me):
        await register_stopped_worker(session, owner_key=me, platform="discord", mode="writer")
        return False
    return bool(await session.scalar(select(alive(me)))) and may_act()


def _locked(ids: Collection[str], *where: ColumnElement[bool]) -> Select[tuple[str]]:
    """The rows of `ids` that match, locked in key order; one array, however many they are."""
    c = DiscordMessageAdmission
    return (
        select(c.message_id)
        .where(c.message_id == any_(literal(list(ids), ARRAY(Text()))), *where)
        .order_by(c.message_id)
        .with_for_update()
    )


async def finish_messages(
    session: AsyncSession,
    *,
    tenant_id: UUID,
    message_ids: Iterable[str],
    owner_key: int,
    intent_id: UUID | None = None,
) -> None:
    """Record delivery or a committed card intent before external side effects.

    Only on rows this process owns: another one may be running a message it lost.
    """
    values: dict[str, object] = {"handled": True}
    if intent_id is not None:
        values["turn_card_intent_id"] = intent_id
    c = DiscordMessageAdmission
    mine = _locked(tuple(message_ids), c.tenant_id == tenant_id, c.owner_key == owner_key)
    await session.execute(
        update(c)
        .where(c.tenant_id == tenant_id, c.owner_key == owner_key, c.message_id.in_(mine))
        .values(**values)
        .execution_options(synchronize_session=False)
    )


async def replay_channels(
    session: AsyncSession, *, tenant_id: UUID, cutoff: datetime, limit: int
) -> list[tuple[str, str | None]]:
    """Recent channels plus active threads, newest activity first and bounded.

    Keep the oldest candidate watermark across callers. The replay also scans
    recent history for per-message receipts rather than assuming completion
    order equals message order (queued mentions can straddle an answer).
    """
    activity = select(
        DiscordMessageAdmission.channel_id.label("channel_id"),
        DiscordMessageAdmission.created_at.label("at"),
    ).where(
        DiscordMessageAdmission.tenant_id == tenant_id, DiscordMessageAdmission.created_at >= cutoff
    )
    # Only a server's channels are scanned: a direct message would use up the limit.
    in_a_server = ThreadSession.thread_id.not_like(f"{DM_SCOPE_PREFIX}%")
    threads = select(
        ThreadSession.thread_id.label("channel_id"), ThreadSession.updated_at.label("at")
    ).where(
        ThreadSession.tenant_id == tenant_id,
        ThreadSession.platform == "discord",
        ThreadSession.updated_at >= cutoff,
        in_a_server,
    )
    parents = select(
        ThreadSession.ran_in().label("channel_id"), ThreadSession.updated_at.label("at")
    ).where(
        ThreadSession.tenant_id == tenant_id,
        ThreadSession.platform == "discord",
        ThreadSession.updated_at >= cutoff,
        ThreadSession.ran_in().is_not(None),
        in_a_server,
    )
    recent = activity.union_all(threads, parents).subquery()
    channels = await session.scalars(
        select(recent.c.channel_id)
        .group_by(recent.c.channel_id)
        .order_by(func.max(recent.c.at).desc(), recent.c.channel_id)
        .limit(limit)
    )
    result: list[tuple[str, str | None]] = []
    for channel_id in channels:
        # A receipt older than this window proves the ledger was already in
        # use throughout it. Scan the whole window and dedupe each input: a
        # long turn's later answer must not hide an unreceived draining mention.
        prior_receipt = await session.scalar(
            select(DiscordMessageAdmission.message_id)
            .where(
                DiscordMessageAdmission.tenant_id == tenant_id,
                DiscordMessageAdmission.channel_id == channel_id,
                DiscordMessageAdmission.created_at < cutoff,
            )
            .limit(1)
        )
        if prior_receipt is not None:
            result.append((str(channel_id), None))
            continue
        # Legacy sessions predate receipts. Their answer watermark is the safe
        # lower bound for first deployment of replay; unreceipted old mentions
        # before it must not be answered again.
        watermarks = await session.scalars(
            select(ThreadSession.watermark_message_id).where(
                ThreadSession.tenant_id == tenant_id,
                ThreadSession.platform == "discord",
                ThreadSession.thread_id == channel_id,
                ThreadSession.watermark_message_id.is_not(None),
            )
        )
        values = [value for value in watermarks if value is not None and value.isdecimal()]
        oldest_receipt = await session.scalar(
            select(DiscordMessageAdmission.message_id)
            .where(
                DiscordMessageAdmission.tenant_id == tenant_id,
                DiscordMessageAdmission.channel_id == channel_id,
                DiscordMessageAdmission.created_at >= cutoff,
                DiscordMessageAdmission.message_id.op("~")("^[0-9]+$"),
            )
            # Snowflakes are positive decimal IDs; length then text is their
            # numeric order without assuming gateway claim order or bigint size.
            .order_by(
                func.length(DiscordMessageAdmission.message_id), DiscordMessageAdmission.message_id
            )
            .limit(1)
        )
        if oldest_receipt is not None and oldest_receipt.isdecimal():
            values.append(str(int(oldest_receipt) - 1))
        result.append((str(channel_id), min(values, key=int) if values else None))
    return result


def _owes(owner_dead: ColumnElement[bool]) -> ColumnElement[bool]:
    """A dead process's debt: a writer's waiting message, or a notice nobody saw."""
    c = DiscordMessageAdmission
    return and_(
        owner_dead,
        c.shown_at.is_(None),
        or_(
            and_(c.handled.is_(False), writer(c.owner_key)),
            and_(c.handled.is_(True), func.coalesce(c.ending.in_(NOTICE_ENDINGS), False)),
        ),
    )


async def prune_old_messages(
    session: AsyncSession, *, tenant_id: UUID, cutoff: datetime, departed: bool = False
) -> Pruned:
    """Forget what is settled and older than `cutoff`, the 60-minute replay horizon.

    A message that still owes its sender something stays, however old it is, unless the bot
    has left the server (`departed`), its process is dead and it is a day old. A card that
    may still turn out never posted keeps its messages too: recovery reopens them.

    The oldest receipt per channel proves when the ledger began and is never deleted.
    Removing all old receipts would incorrectly restore the legacy answer watermark and
    hide missed inputs behind a long turn's later answer. A debt among them is expired in
    place. Dead pending inputs of a reader expire; live ones cannot.

    Rows another transaction holds are left for the next prune.
    """
    c = DiscordMessageAdmission
    anchors = (
        select(c.message_id)
        .where(c.tenant_id == tenant_id)
        .distinct(c.channel_id)
        .order_by(c.channel_id, c.created_at, c.message_id)
    )
    is_anchor = c.message_id.in_(anchors)
    dead = not_(alive(c.owner_key))
    owes = _owes(dead)
    age = func.coalesce(c.decided_at, c.created_at)
    card_unresolved = and_(
        func.coalesce(c.ending == "card", False),
        exists().where(
            TurnCardIntent.id == c.turn_card_intent_id, TurnCardIntent.status == "prepared"
        ),
    )
    unseen = and_(func.coalesce(c.ending.in_(NOTICE_ENDINGS), False), c.shown_at.is_(None))
    settled = and_(
        age < cutoff,
        or_(
            and_(c.handled.is_(True), not_(unseen), not_(card_unresolved)),
            # A reader's message, or one that an old release reopened after its notice.
            and_(
                c.handled.is_(False),
                dead,
                or_(not_(writer(c.owner_key)), c.shown_at.is_not(None)),
            ),
        ),
    )
    given_up = and_(
        literal(departed),
        owes,
        age < func.clock_timestamp(type_=DateTime(timezone=True)) - DEBT_KEPT,
    )
    found = await session.execute(
        select(
            c.message_id, is_anchor, given_up, and_(c.handled.is_(False), c.shown_at.is_not(None))
        )
        .where(c.tenant_id == tenant_id, or_(and_(settled, not_(is_anchor)), given_up))
        .order_by(c.message_id)
        .with_for_update(of=c, skip_locked=True)
    )
    anchored: list[str] = []
    going: dict[str, tuple[bool, bool]] = {}
    for message_id, anchor, debt, reopened in found.tuples():
        if anchor:
            anchored.append(message_id)
        else:
            going[message_id] = (debt, reopened)
    # A statement of its own: what was committed while a lock was taken is judged again.
    deleted = await _written(
        session,
        delete(c)
        .where(
            c.tenant_id == tenant_id,
            c.message_id == any_(literal(list(going), ARRAY(Text()))),
            or_(settled, given_up),
        )
        .returning(c.message_id)
        .execution_options(synchronize_session=False),
        going,
    )
    expired = await _written(
        session,
        update(c)
        .where(
            c.tenant_id == tenant_id,
            c.message_id == any_(literal(anchored, ARRAY(Text()))),
            given_up,
        )
        .values(
            handled=True,
            ending="expired",
            decided_at=func.clock_timestamp(),
            pass_seen_at=null(),
        )
        .returning(c.message_id)
        .execution_options(synchronize_session=False),
        anchored,
    )
    return Pruned(
        deleted=len(deleted),
        debts=len(expired) + sum(going[message_id][0] for message_id in deleted),
        reopened=sum(going[message_id][1] for message_id in deleted),
    )


async def _written(session: AsyncSession, statement: Any, ids: Collection[str]) -> list[str]:  # noqa: ANN401 - a DELETE or an UPDATE
    """Run a write over `ids`, when there are any; the ids it changed."""
    return list(await session.scalars(statement)) if ids else []


async def release_unposted_messages(session: AsyncSession, *, intent_id: UUID) -> None:
    """Let the messages of a retired intent wait again: it posted no card and ran no turn.

    Only those that ended at that card, or that a reader finished with it. One that ended
    some other way was told so, and must not be answered as well.
    """
    c = DiscordMessageAdmission
    empty_intent = select(TurnCardIntent.id).where(
        TurnCardIntent.id == intent_id,
        TurnCardIntent.status == "retired",
        TurnCardIntent.message_id.is_(None),
    )
    at_card = (
        c.turn_card_intent_id.in_(empty_intent),
        c.handled.is_(True),
        or_(c.ending.is_(None), c.ending == "card"),
    )
    locked = (
        select(c.message_id)
        .where(*at_card)
        .order_by(c.tenant_id, c.message_id)
        .with_for_update(of=c)
    )
    await session.execute(
        update(c)
        .where(c.message_id.in_(locked), *at_card)
        .values(handled=False, **_UNDECIDED)
        .execution_options(synchronize_session=False)
    )


async def fail_unfound_card(session: AsyncSession, *, intent_id: UUID) -> list[str]:
    """End as failed what a dead writer left at a card that recovery could not close.

    Only for an intent whose card had no recorded message when recovery began: its turn never
    ran. The pass tells the senders; a later recovery that finds the card only closes it.
    """
    c = DiscordMessageAdmission
    # Locked, so that another process's recovery has closed the card before, or sees this.
    still_open = await session.scalar(
        select(TurnCardIntent.id)
        .where(TurnCardIntent.id == intent_id, TurnCardIntent.status != "retired")
        .with_for_update()
    )
    if still_open is None:
        return []
    at_card = (
        c.turn_card_intent_id == intent_id,
        c.handled.is_(True),
        c.ending == "card",
        not_(alive(c.owner_key)),
    )
    locked = (
        select(c.message_id)
        .where(*at_card)
        .order_by(c.tenant_id, c.message_id)
        .with_for_update(of=c)
    )
    ended = await session.scalars(
        update(c)
        .where(c.message_id.in_(locked), *at_card)
        .values(**_UNDECIDED | {"ending": "failed", "decided_at": func.clock_timestamp()})
        .returning(c.message_id)
        .execution_options(synchronize_session=False)
    )
    return list(ended)


async def has_released_messages(session: AsyncSession, *, intent_ids: Iterable[UUID]) -> bool:
    """Whether boot card reconciliation returned an input to the replay queue."""
    return (
        await session.scalar(
            select(DiscordMessageAdmission.message_id)
            .where(
                DiscordMessageAdmission.turn_card_intent_id
                == any_(literal(list(intent_ids), ARRAY(Uuid()))),
                DiscordMessageAdmission.handled.is_(False),
            )
            .limit(1)
        )
        is not None
    )


async def unposted_thread_for_message(
    session: AsyncSession, *, tenant_id: UUID, message_id: str
) -> str | None:
    """Reuse the thread opened before a crash that never posted its first card."""
    return await session.scalar(
        select(TurnCardIntent.thread_id)
        .join(
            DiscordMessageAdmission,
            DiscordMessageAdmission.turn_card_intent_id == TurnCardIntent.id,
        )
        .where(
            DiscordMessageAdmission.tenant_id == tenant_id,
            DiscordMessageAdmission.message_id == message_id,
            TurnCardIntent.status == "retired",
            TurnCardIntent.message_id.is_(None),
        )
    )
