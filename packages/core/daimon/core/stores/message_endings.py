"""How an admitted chat message ends: every write that moves its row.

A row is waiting (`handled` false), then decided (`handled` true with an `ending`), and
an ending that owes the person a notice is confirmed by `shown_at`. Each transition
locks its rows and then runs one conditional UPDATE that names the exact state it
leaves, so a write that changes no row means another process moved it first and the
caller does nothing more. Those that recover a row also name the owner their caller
read. The writes that decide, or that give this process work, also require in the same
UPDATE that the process still counts as alive; those that record what already happened
do not. The caller's transaction must be READ COMMITTED, the
default: the UPDATE then sees what was committed while the lock was waited for.
A `proceed` is asked once the rows are locked; when it says no, nothing is written.

A writer is a process that follows these rules for the messages it owns: it may offer them to
a running reply, run them again and end them. A reader handles its own messages the way
earlier releases did, but honours and finishes what a writer left. `message_workers` says which
one a process is.

A platform supplies its table as `MessageRows`. A row decided without an `ending` was
written by a release that does not know these columns. No transition here changes one,
and a caller that read a row while it was waiting cannot stamp it once such a release
has finished it; the pass never scans these rows.
These are Core statements: a mapped object already loaded in the session keeps its old
values until it is refreshed.
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import Any, Literal
from uuid import UUID

from daimon.core.stores.message_workers import pin_worker, writer
from daimon.core.stores.worker_ownership import alive
from sqlalchemy import (
    ARRAY,
    Boolean,
    ColumnElement,
    DateTime,
    Select,
    Table,
    and_,
    case,
    column,
    func,
    literal,
    literal_column,
    not_,
    null,
    or_,
    select,
    true,
    tuple_,
    update,
)
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.selectable import TableValuedAlias
from sqlalchemy.types import TypeEngine

#: One message: its values in `MessageRows.key` order, typed as the columns return them.
Key = tuple[Any, ...]

#: The endings that owe the person a notice, confirmed by `shown_at`.
NOTICE_ENDINGS = ("failed", "unknown", "refused")

#: The columns every platform's table has and only the transitions write.
_SHARED = frozenset(
    {
        "owner_key",
        "handled",
        "ending",
        "decided_at",
        "shown_at",
        "pass_seen_at",
        "offered_intent_id",
        "picker_id",
    }
)


@dataclass(frozen=True)
class LiveFailure:
    """Where the messages of a turn that failed here stand once its failure is recorded."""

    #: Decided `failed` by this call, or by an earlier one, and not shown: confirm them if
    #: the person was told, and leave them to the periodic notice if not.
    decided: list[Key]
    #: Not this process's to end (another owner, another ending, offered): nothing to record.
    others: list[Key]
    #: No row at all: nothing to record.
    missing: list[Key]


@dataclass(frozen=True)
class MessageRows:
    """One platform's admission table, as the transitions need to see it."""

    table: Table
    #: The column names that identify one message.
    key: tuple[str, ...]
    #: The column with the stored inbound; None where a platform keeps none.
    body: str | None = None
    #: The column that links a row to its card intent; None where there is none.
    intent: str | None = None
    #: The column that names the sender on every row that can owe something; None where no
    #: column says it. A row without one was erased: it owes nothing and gets no words back.
    person: str | None = None
    #: Extra values `take_over` sets, in the platform's own columns. `created_at` and the key
    #: are the order in which the pass goes through the rows: nothing may ever change them.
    on_takeover: Mapping[str, Any] = field(default_factory=dict[str, Any])
    #: The names of further columns `scan` reads for the platform.
    extra: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        # A copy: what is checked here is what a takeover will write.
        object.__setattr__(self, "on_takeover", MappingProxyType(dict(self.on_takeover)))
        if taken := self.on_takeover.keys() & {*_SHARED, *self.key, "created_at"}:
            raise ValueError(f"on_takeover may not set {', '.join(sorted(taken))}")


@dataclass(frozen=True)
class Now:
    """A message of mine as it is while its row is locked."""

    ending: str | None
    decided_at: datetime | None
    #: When its notice window started; None when it has not.
    seen_at: datetime | None
    #: How long ago that was at this read, on the database's clock.
    age: timedelta | None = field(default=None, compare=False)


@dataclass(frozen=True)
class Owed:
    """A message that still owes its sender something, as `scan` found it."""

    key: Key
    created_at: datetime
    owner_key: int
    #: Not decided yet.
    waiting: bool
    ending: str | None
    decided_at: datetime | None
    #: The intent of the reply it was offered to.
    marked: UUID | None
    #: When its notice window started; None while no pass has seen it as it is now.
    seen_at: datetime | None
    window_closed: bool
    mine: bool
    #: Whether its owner is registered as a writer, alive or not.
    owner_writer: bool
    #: The stored inbound; None where the platform keeps none.
    body: Any | None
    #: The columns named by `MessageRows.extra`.
    extra: Mapping[str, Any]

    @property
    def stamped(self) -> bool:
        return self.seen_at is not None


async def standing(session: AsyncSession, *, me: int) -> tuple[bool, bool]:
    """Whether this process counts as alive, and whether it is registered as a writer."""
    is_alive, is_writer = (await session.execute(select(alive(me), writer(me)))).one()
    return is_alive, is_writer


async def database_time(session: AsyncSession) -> datetime:
    return (await session.execute(select(_now()))).scalar_one()


async def scan(
    session: AsyncSession,
    rows: MessageRows,
    *,
    me: int,
    scope: ColumnElement[bool],
    window_s: float,
    as_of: datetime | None = None,
    spared: Collection[int] = (),
    after: Owed | None = None,
    limit: int | None = None,
) -> list[Owed]:
    """The messages in `scope` that are mine or a dead process's to finish, oldest first.

    At most `limit` of them, behind `after`, the last one of the page before. `as_of` is a bound
    on `created_at`, and the moment as of which a window is judged that had started by then. One
    that started later is judged now, and so is everything else: who owns a message and who is
    alive. The messages of the processes in `spared` are left out, also once those are dead.
    Nothing is locked: a row may have moved by the time it is acted on. The table must
    have a `created_at`. A waiting message is returned when its owner is a writer, or when it
    is mine and offered to a reply. Any other one is left out: its own process, or the
    recovery of that process's release, looks after it.
    """
    c = rows.table.c
    key = [c[name] for name in rows.key]
    place = [c.created_at, *key]
    judged_at, page = _now(), list[ColumnElement[bool]]()
    if as_of is not None:
        moment = literal(as_of, DateTime(timezone=True))
        page.append(c.created_at <= moment)
        judged_at = case((c.pass_seen_at <= moment, moment), else_=_now())
    if after is not None:
        last = zip(place, (after.created_at, *after.key), strict=True)
        page.append(tuple_(*place) > tuple_(*(literal(value, part.type) for part, value in last)))
    found = await session.execute(
        select(
            c.owner_key,
            c.handled,
            c.ending,
            c.decided_at,
            c.offered_intent_id,
            c.pass_seen_at,
            func.coalesce(c.pass_seen_at < judged_at - timedelta(seconds=window_s), False),
            writer(c.owner_key),
            null() if rows.body is None else c[rows.body],
            c.created_at,
            *key,
            *(c[name] for name in rows.extra),
        )
        .where(
            scope,
            *page,
            c.picker_id.is_(None),
            c.shown_at.is_(None),
            or_(
                _owes_notice(rows),
                and_(
                    _waiting(rows),
                    or_(writer(c.owner_key), and_(c.owner_key == me, not_(_unmarked(rows)))),
                ),
            ),
            or_(c.owner_key == me, and_(c.owner_key != me, not_(alive(c.owner_key)))),
            c.owner_key.not_in(spared),
        )
        .order_by(*place)
        .limit(limit)
    )
    return [
        Owed(
            key=tuple(rest[: len(key)]),
            created_at=created_at,
            owner_key=owner,
            waiting=not handled,
            ending=ending,
            decided_at=decided_at,
            marked=marked,
            seen_at=seen_at,
            window_closed=closed,
            mine=owner == me,
            owner_writer=owner_writer,
            body=body,
            extra=dict(zip(rows.extra, rest[len(key) :], strict=True)),
        )
        for (
            owner,
            handled,
            ending,
            decided_at,
            marked,
            seen_at,
            closed,
            owner_writer,
            body,
            created_at,
            *rest,
        ) in found
    ]


async def decide(
    session: AsyncSession,
    rows: MessageRows,
    keys: Collection[Key],
    *,
    me: int,
    ending: Literal["failed", "refused"],
    shown: bool = False,
    proceed: Callable[[], bool] | None = None,
) -> list[Key]:
    """End my waiting messages; `shown` when no notice is owed. Returns those decided."""
    return await _decide(session, rows, keys, me=me, ending=ending, shown=shown, proceed=proceed)


async def _decide(
    session: AsyncSession,
    rows: MessageRows,
    keys: Collection[Key],
    *,
    me: int,
    ending: Literal["failed", "refused"],
    shown: bool = False,
    locked: Collection[Key] | None = None,
    proceed: Callable[[], bool] | None = None,
) -> list[Key]:
    return await _move(
        session,
        rows,
        keys,
        _mine_to_decide(rows, me),
        _with_notice(rows, ending, shown=shown),
        locked=locked,
        proceed=proceed,
    )


async def decide_at_card(
    session: AsyncSession,
    rows: MessageRows,
    keys: Collection[Key],
    *,
    me: int,
    intent_id: UUID | None,
    proceed: Callable[[], bool] | None = None,
) -> set[Key]:
    """Hand every message of a composed turn to its card, or none of them.

    Returns the keys that could not be decided; when there are any, no row changed and
    the caller's transaction is still usable. Empty means all were decided.
    """
    wanted = set(keys)
    if not wanted:
        return set()
    linked = {rows.intent: intent_id} if rows.intent and intent_id else {}
    async with session.begin_nested() as savepoint:
        decided = await _move(
            session,
            rows,
            wanted,
            _mine_to_decide(rows, me),
            {
                "handled": True,
                "ending": "card",
                "decided_at": _now(),
                "shown_at": null(),
                "pass_seen_at": null(),
                **_no_body(rows),
                **linked,
            },
            proceed=proceed,
        )
        lost = wanted - set(decided)
        if lost:
            await savepoint.rollback()
    return lost


async def reserve_offer(
    session: AsyncSession,
    rows: MessageRows,
    key: Key,
    *,
    me: int,
    intent_id: UUID,
    proceed: Callable[[], bool] | None = None,
) -> bool:
    """Mark my waiting message before it is offered to the reply behind `intent_id`."""
    return bool(
        await _move(
            session,
            rows,
            [key],
            _mine_to_decide(rows, me),
            {"offered_intent_id": intent_id, "pass_seen_at": null()},
            proceed=proceed,
        )
    )


async def clear_offer(
    session: AsyncSession, rows: MessageRows, key: Key, *, me: int, intent_id: UUID
) -> bool:
    """Withdraw the mark after that reply definitely did not take the message."""
    c = rows.table.c
    return bool(
        await _move(
            session,
            rows,
            [key],
            and_(_waiting(rows), c.owner_key == me, c.offered_intent_id == intent_id),
            {"offered_intent_id": null(), "pass_seen_at": null()},
        )
    )


async def release_offer(
    session: AsyncSession, rows: MessageRows, key: Key, *, me: int, intent_id: UUID
) -> Literal["cleared", "unmarked", "gone"]:
    """Withdraw a mark that may never have been written, and say what the row is now.

    `cleared` and `unmarked` leave my waiting message without a mark; `gone` is any other
    row, or none. Waiting for the row lock waits out a reservation that is committing.
    """
    locked = await _lock(session, rows, [key])
    c = rows.table.c
    cleared = await _move(
        session,
        rows,
        [key],
        and_(_waiting(rows), c.owner_key == me, c.offered_intent_id == intent_id),
        {"offered_intent_id": null(), "pass_seen_at": null()},
        locked=locked,
    )
    if cleared:
        return "cleared"
    unmarked = and_(_waiting(rows), c.owner_key == me, _unmarked(rows))
    return "unmarked" if locked and await _is(session, rows, key, unmarked) else "gone"


async def still_offered(
    session: AsyncSession, rows: MessageRows, key: Key, *, intent_id: UUID
) -> bool:
    """Whether a message still waits for the reply behind `intent_id`, read under its lock.

    A plain read could miss a mark whose commit is on its way; the lock waits for it.
    """
    marked = and_(_waiting(rows), rows.table.c.offered_intent_id == intent_id)
    return bool(await _lock(session, rows, [key])) and await _is(session, rows, key, marked)


async def _is(
    session: AsyncSession, rows: MessageRows, key: Key, state: ColumnElement[bool]
) -> bool:
    """Whether the row of `key` exists and is in `state`."""
    here = and_(*(rows.table.c[name] == part for name, part in zip(rows.key, key, strict=True)))
    found = await session.scalar(select(literal(True)).select_from(rows.table).where(here, state))
    return found is not None


async def record_taken(
    session: AsyncSession, rows: MessageRows, key: Key, *, intent_id: UUID
) -> bool:
    """Record that the reply behind `intent_id` took the message, whoever owns it."""
    return bool(
        await _move(
            session,
            rows,
            [key],
            and_(_waiting(rows), rows.table.c.offered_intent_id == intent_id),
            {
                "handled": True,
                "ending": "taken",
                "decided_at": _now(),
                "pass_seen_at": null(),
                **_no_body(rows),
            },
        )
    )


async def take_over(
    session: AsyncSession,
    rows: MessageRows,
    keys: Collection[Key],
    *,
    me: int,
    owner: int,
    proceed: Callable[[], bool] | None = None,
) -> list[Key]:
    """Take over a dead owner's waiting messages, to run them here.

    A mark left by a process that is not a writer means nothing, and only a writer may
    run a writer's messages. An old release reopens a row by clearing `handled` alone, so
    what is left of its decision goes too.
    """
    c = rows.table.c
    theirs_unwritten = not_(writer(c.owner_key))
    return await _move(
        session,
        rows,
        keys,
        and_(
            _waiting(rows),
            _dead(rows, me, owner),
            c.picker_id.is_(None),
            or_(_unmarked(rows), theirs_unwritten),
            or_(writer(me), theirs_unwritten),
            alive(me),
        ),
        {
            "owner_key": me,
            "ending": null(),
            "decided_at": null(),
            "shown_at": null(),
            "offered_intent_id": null(),
            "pass_seen_at": null(),
            **rows.on_takeover,
        },
        pin=me,
        proceed=proceed,
    )


async def fail_dead(
    session: AsyncSession,
    rows: MessageRows,
    keys: Collection[Key],
    *,
    me: int,
    owner: int,
    ending: Literal["failed", "refused"] = "failed",
    shown: bool = False,
    proceed: Callable[[], bool] | None = None,
) -> list[Key]:
    """End the unoffered messages of `owner`, a dead writer; `shown` when no notice is owed."""
    c = rows.table.c
    return await _move(
        session,
        rows,
        keys,
        and_(
            _waiting(rows),
            _dead(rows, me, owner),
            writer(c.owner_key),
            _unmarked(rows),
            c.picker_id.is_(None),
            alive(me),
        ),
        {**_with_notice(rows, ending, shown=shown), "owner_key": me},
        pin=me,
        proceed=proceed,
    )


async def uncertain(
    session: AsyncSession,
    rows: MessageRows,
    keys: Collection[Key],
    *,
    me: int,
    owner: int,
    ending: Literal["unknown", "refused"] = "unknown",
    shown: bool = False,
    proceed: Callable[[], bool] | None = None,
) -> list[Key]:
    """Decide offered messages nobody can account for: my own, or those of a dead writer.

    `shown` when no notice is owed.
    """
    c = rows.table.c
    mine = owner == me
    whose = c.owner_key == me if mine else and_(_dead(rows, me, owner), writer(c.owner_key))
    return await _move(
        session,
        rows,
        keys,
        and_(_waiting(rows), not_(_unmarked(rows)), whose, alive(me)),
        {**_with_notice(rows, ending, shown=shown), "owner_key": me},
        pin=None if mine else me,
        proceed=proceed,
    )


async def adopt(
    session: AsyncSession,
    rows: MessageRows,
    keys: Collection[Key],
    *,
    me: int,
    owner: int,
    proceed: Callable[[], bool] | None = None,
) -> list[Key]:
    """Take over the notices that `owner`, a dead process, still owed; their clock runs on."""
    return await _move(
        session,
        rows,
        keys,
        and_(_owes_notice(rows), _dead(rows, me, owner), alive(me)),
        {"owner_key": me},
        pin=me,
        proceed=proceed,
    )


async def silence(
    session: AsyncSession, rows: MessageRows, keys: Collection[Key], *, me: int, owner: int
) -> list[Key]:
    """Close notices that may not be posted, my own or a dead process's, with nothing sent."""
    mine = owner == me
    whose = rows.table.c.owner_key == me if mine else _dead(rows, me, owner)
    return await _move(
        session,
        rows,
        keys,
        and_(_owes_notice(rows), whose, alive(me)),
        {**_with_notice(rows, "refused", shown=True), "owner_key": me},
        pin=None if mine else me,
    )


async def confirm(
    session: AsyncSession, rows: MessageRows, keys: Collection[Key], *, me: int
) -> list[Key]:
    """Record that my notice for these messages was delivered."""
    return await _move(
        session,
        rows,
        keys,
        and_(_owes_notice(rows), rows.table.c.owner_key == me),
        {"shown_at": _now(), "pass_seen_at": null(), **_no_body(rows)},
    )


async def expire(
    session: AsyncSession,
    rows: MessageRows,
    keys: Collection[Key],
    *,
    me: int,
    owner: int,
    window_s: float,
    proceed: Callable[[], bool] | None = None,
) -> list[Key]:
    """Close, with nothing sent, what has been owed for longer than the notice window.

    `shown_at` stays empty, because nothing was shown.
    """
    c = rows.table.c
    mine = owner == me
    whose = c.owner_key == me if mine else _dead(rows, me, owner)
    return await _move(
        session,
        rows,
        keys,
        and_(
            c.shown_at.is_(None),
            c.pass_seen_at < _now() - timedelta(seconds=window_s),
            alive(me),
            whose,
            or_(
                _owes_notice(rows),
                and_(_waiting(rows), _unmarked(rows), c.picker_id.is_(None), writer(c.owner_key)),
            ),
        ),
        {
            "handled": True,
            "ending": "expired",
            "decided_at": _now(),
            "owner_key": me,
            "pass_seen_at": null(),
            **_no_body(rows),
        },
        pin=None if mine else me,
        proceed=proceed,
    )


async def card_not_posted(
    session: AsyncSession,
    rows: MessageRows,
    keys: Collection[Key],
    *,
    me: int,
    bodies: Mapping[Key, Any] | None = None,
) -> list[Key]:
    """Turn my messages back into failed ones when their turn's card was never posted.

    `bodies` gives each message its own inbound back, since its notice needs the address.
    """
    return await _card_not_posted(session, rows, keys, me=me, bodies=bodies)


async def _card_not_posted(
    session: AsyncSession,
    rows: MessageRows,
    keys: Collection[Key],
    *,
    me: int,
    bodies: Mapping[Key, Any] | None,
    locked: Collection[Key] | None = None,
) -> list[Key]:
    if locked is None:
        locked = await _lock(session, rows, keys)
    if not locked:
        return []
    c = rows.table.c
    values: dict[str, Any] = {
        "ending": "failed",
        "decided_at": _now(),
        "shown_at": null(),
        "pass_seen_at": null(),
    }
    among = None
    if rows.body is not None and bodies:
        body, order = c[rows.body], list(locked)
        writes = [bodies[key] is not None if key in bodies else None for key in order]
        among = _as_table(
            rows,
            order,
            # A None in a JSON array arrives as the JSON value null, so `writes` says which
            # keys get a value (true), SQL NULL (false), or keep what they have (null).
            value=(body.type, [bodies.get(key) for key in order]),
            writes=(Boolean(), writes),
        )
        values[rows.body] = case(
            (among.c.writes.is_(None), body), (among.c.writes, among.c.value), else_=null()
        )
    return await _move(
        session,
        rows,
        keys,
        and_(c.handled.is_(True), c.ending == "card", c.owner_key == me, _known(rows)),
        values,
        locked=locked,
        among=among,
    )


async def live_failure(
    session: AsyncSession,
    rows: MessageRows,
    keys: Collection[Key],
    *,
    me: int,
    bodies: Mapping[Key, Any] | None = None,
) -> LiveFailure:
    """Record that a running turn failed before its card was up, and sort its messages.

    Every row is locked first, which waits out a hand-over to the card that is still
    committing. A row that appears after that is reported missing and left alone.
    """
    locked = await _lock(session, rows, keys)
    missing = list(set(keys) - set(locked))
    left = set(locked)
    c = rows.table.c
    key = [c[name] for name in rows.key]
    decided = await _card_not_posted(session, rows, left, me=me, bodies=bodies, locked=left)
    left -= set(decided)
    decided += await _decide(session, rows, left, me=me, ending="failed", locked=left)
    left -= set(decided)
    if not left:
        return LiveFailure(decided=decided, others=[], missing=missing)
    # An earlier call may have committed and lost its answer: those are still ours to tell.
    unshown = and_(_owes_notice(rows), c.ending == "failed", c.owner_key == me)
    found = await session.execute(
        select(*key, func.coalesce(unshown, False)).where(tuple_(*key).in_(_among(rows, left)))
    )
    others: list[Key] = []
    for *parts, is_unshown in found:
        (decided if is_unshown else others).append(tuple(parts))
    return LiveFailure(decided=decided, others=others, missing=missing)


async def stamp(
    session: AsyncSession,
    rows: MessageRows,
    key: Key,
    *,
    owner: int,
    handled: bool,
    ending: str | None,
    offered_intent_id: UUID | None,
    decided_at: datetime | None,
    proceed: Callable[[], bool] | None = None,
) -> datetime | None:
    """Start the notice window of a row that is still in the state the pass read; when that was.

    A row that moved on since then has a clock of its own, which must not start early.
    """
    c = rows.table.c
    if not await _move(
        session,
        rows,
        [key],
        and_(
            c.owner_key == owner,
            c.handled.is_(handled),
            c.ending.is_not_distinct_from(ending),
            c.offered_intent_id.is_not_distinct_from(offered_intent_id),
            c.decided_at.is_not_distinct_from(decided_at),
            c.picker_id.is_(None),
            c.shown_at.is_(None),
            c.pass_seen_at.is_(None),
        ),
        {"pass_seen_at": _now()},
        proceed=proceed,
    ):
        return None
    here = tuple_(*(c[name] for name in rows.key)).in_(_among(rows, [key]))
    return (await session.execute(select(c.pass_seen_at).where(here))).scalar_one()


def prunable(
    rows: MessageRows, *, me: int, before: datetime, scope: ColumnElement[bool]
) -> ColumnElement[bool]:
    """Which rows older than `before` may be forgotten; the table must have a `created_at`.

    Those that owe nothing, whoever owns them. Those another, dead process left waiting,
    when it was no writer: no recovery looks at them that late. And its other debts only
    outside `scope`, where no pass will ever settle them. A debt in `scope`, or of a process
    that still counts as alive, stays however old it is.
    """
    c = rows.table.c
    theirs = and_(c.owner_key != me, not_(alive(c.owner_key)))
    decided = func.coalesce(c.decided_at, c.created_at) < before
    return or_(
        and_(not_(_waiting(rows)), not_(func.coalesce(_owes_notice(rows), False)), decided),
        and_(_waiting(rows), not_(writer(c.owner_key)), theirs, c.created_at < before),
        # A scope that is NULL says nothing of the row: it counts as outside.
        and_(owing(rows), not_(func.coalesce(scope, False)), theirs, decided),
    )


def owing(rows: MessageRows) -> ColumnElement[bool]:
    """A debt the pass settles: a writer's waiting message, or a notice still to send."""
    return or_(
        and_(_waiting(rows), writer(rows.table.c.owner_key)),
        func.coalesce(_owes_notice(rows), False),
    )


async def _lock(session: AsyncSession, rows: MessageRows, keys: Collection[Key]) -> list[Key]:
    """Lock the rows of `keys` in key order; the keys that have one.

    One order for every writer means two of them cannot deadlock.
    """
    wanted = set(keys)
    if not wanted:
        return []
    key = [rows.table.c[name] for name in rows.key]
    await session.flush()  # A Core statement does not flush pending mapped changes itself.
    found = await session.execute(
        select(*key).where(tuple_(*key).in_(_among(rows, wanted))).order_by(*key).with_for_update()
    )
    return [tuple(row) for row in found]


async def clear_stamp(session: AsyncSession, rows: MessageRows, key: Key, *, me: int) -> bool:
    """Forget when the pass first saw my waiting message, before a task runs it again."""
    return bool(
        await _move(session, rows, [key], _mine_to_decide(rows, me), {"pass_seen_at": null()})
    )


async def restore_stamp(
    session: AsyncSession, rows: MessageRows, key: Key, *, me: int, seen_at: datetime
) -> bool:
    """Put back the stamp `clear_stamp` removed, when no task could run the message."""
    return bool(
        await _move(
            session,
            rows,
            [key],
            and_(_mine_to_decide(rows, me), rows.table.c.pass_seen_at.is_(None)),
            {"pass_seen_at": seen_at},
        )
    )


async def still_waiting(
    session: AsyncSession, rows: MessageRows, key: Key, *, me: int
) -> Now | None:
    """My waiting message, locked; None unless it is undecided, not offered and I am alive."""
    return await _look_again(session, rows, key, _mine_to_decide(rows, me))


async def still_owed(session: AsyncSession, rows: MessageRows, key: Key, *, me: int) -> Now | None:
    """My decided message, locked; None unless its notice is still owed and I am alive."""
    mine = rows.table.c.owner_key == me
    return await _look_again(session, rows, key, and_(_owes_notice(rows), mine, alive(me)))


async def _look_again(
    session: AsyncSession, rows: MessageRows, key: Key, where: ColumnElement[bool]
) -> Now | None:
    """Lock a row, which waits out a write under way, then read it in a new statement."""
    locked = await _lock(session, rows, [key])
    if not locked:
        return None
    c = rows.table.c
    here = tuple_(*(c[name] for name in rows.key)).in_(_among(rows, locked))
    age = _now() - c.pass_seen_at
    found = await session.execute(
        select(c.ending, c.decided_at, c.pass_seen_at, age).where(here, where)
    )
    row = found.one_or_none()
    return None if row is None else Now(*row)


async def _move(
    session: AsyncSession,
    rows: MessageRows,
    keys: Collection[Key],
    where: ColumnElement[bool],
    values: Mapping[str, Any],
    *,
    locked: Collection[Key] | None = None,
    among: TableValuedAlias | None = None,
    pin: int | None = None,
    proceed: Callable[[], bool] | None = None,
) -> list[Key]:
    """Run one transition over `keys`; the keys whose row it changed.

    The rows are locked first. A statement that waits for a row lock keeps its view of the
    heartbeats from before the wait, so the UPDATE that judges who is alive must start
    after it. It writes only rows it locked: one that appeared during the wait would be
    taken out of order. `locked` are keys the caller has locked already, `among` is a
    table of those keys with values to write from beside them, and `pin` is the
    process that is given rows it did not own. Keys travel as arrays, so the driver's limit
    of 32,767 parameters in one statement does not bound a batch.
    """
    if locked is None:
        locked = await _lock(session, rows, keys)
    if not locked:
        return []
    if pin is not None:
        await pin_worker(session, owner_key=pin)
    if proceed is not None and not proceed():
        return []
    if among is None:
        among = _as_table(rows, list(locked))
    key = [rows.table.c[name] for name in rows.key]
    changed = await session.execute(
        update(rows.table)
        # A join: a second table of the same keys could be matched to it key by key.
        .where(*(part == among.c[part.name] for part in key), where)
        .values({rows.table.c[name]: value for name, value in values.items()})
        .returning(*key)
    )
    return [tuple(row) for row in changed]


def _among(rows: MessageRows, keys: Collection[Key]) -> Select[Any]:
    """`keys` as a subquery to match the key columns against."""
    return select(*_as_table(rows, list(keys)).c)


def _as_table(
    rows: MessageRows, keys: Sequence[Key], **beside: tuple[TypeEngine[Any], Sequence[Any]]
) -> TableValuedAlias:
    """`keys`, and what goes `beside` each, as a table made from one array per column."""
    columns = {
        name: (rows.table.c[name].type, [key[i] for key in keys]) for i, name in enumerate(rows.key)
    } | beside
    # One dimension: a value that is itself a list is one element, not a row of a matrix.
    arrays = (literal(values, ARRAY(kind, dimensions=1)) for kind, values in columns.values())
    names = (column(name, kind) for name, (kind, _) in columns.items())
    return func.unnest(*arrays).table_valued(*names).render_derived()


def _now() -> ColumnElement[Any]:
    return func.clock_timestamp(type_=DateTime(timezone=True))


def _known(rows: MessageRows) -> ColumnElement[bool]:
    """The sender is still on the row: nobody erased them."""
    return true() if rows.person is None else rows.table.c[rows.person].is_not(None)


def _waiting(rows: MessageRows) -> ColumnElement[bool]:
    return and_(rows.table.c.handled.is_(False), _known(rows))


def _unmarked(rows: MessageRows) -> ColumnElement[bool]:
    return rows.table.c.offered_intent_id.is_(None)


def _dead(rows: MessageRows, me: int, owner: int) -> ColumnElement[bool]:
    """The row's owner is still `owner`, another process that no longer counts as alive."""
    c = rows.table.c
    return and_(c.owner_key == owner, c.owner_key != me, not_(alive(c.owner_key)))


def _mine_to_decide(rows: MessageRows, me: int) -> ColumnElement[bool]:
    return and_(_waiting(rows), rows.table.c.owner_key == me, _unmarked(rows), alive(me))


def _owes_notice(rows: MessageRows) -> ColumnElement[bool]:
    c = rows.table.c
    # Literals: a plan made for any parameters could not use a partial index on these endings.
    endings: list[ColumnElement[str]] = [literal_column(f"'{ending}'") for ending in NOTICE_ENDINGS]
    return and_(c.handled.is_(True), c.ending.in_(endings), c.shown_at.is_(None), _known(rows))


def _with_notice(rows: MessageRows, ending: str, *, shown: bool = False) -> dict[str, Any]:
    """The values of an ending that owes a notice; `shown` when there is none to send."""
    return {
        "handled": True,
        "ending": ending,
        "decided_at": _now(),
        "shown_at": _now() if shown else null(),
        "pass_seen_at": null(),
        **(_no_body(rows) if shown else {}),
    }


def _no_body(rows: MessageRows) -> dict[str, Any]:
    """SQL NULL: a plain None would store the JSON value `null` in a jsonb column."""
    return {} if rows.body is None else {rows.body: null()}
