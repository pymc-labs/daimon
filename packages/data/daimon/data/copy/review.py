"""Held deletion: a stored day the copy no longer finds is hidden at once and kept, and removed
only within the delete limit or on an operator's approval (`formal/data_copy/DeleteReview.tla`).

This release keeps every held day: `HELD_DELETION` is off, so `settle` removes nothing, no unit
chooses removal (`settle_due`) and `approve_delete` refuses. The removal below is whole, for a
later release to turn on once a removed day Discord shows again is sure to come back.

Every removal Discord's answer implies (a day empty between two others, the days after a
room's last, an empty day, a room gone) is `stage`d, in the removal's own transaction: the day
gets a `review` mark, which hides it, and a candidate row with a fresh staging number. The
baseline (`source_work.high_water`) is raised to the stored count first; only an approval
lowers it, by what that approval removed. A day a fresh read finds again is written by the
copy's one day writer under the scrub gate, which `restore`s it: candidate, approvals and mark
go in that write's transaction. Nothing else removes a `review` mark but `remove_days`,
`settle` and a purge's last step.

Three rules are each one function of the store's (`delete_review`), which the copy, its
status and `data.due_sources` call alike: a room with a mark Discord refused too often is
paused and asked nothing until an operator runs `retry` (`data.paused`, `data.room_paused`);
a held day is a candidate with its `review` mark (`data.held_days`); and what may go is
`data.deletable_days`.

Once nothing else is due, a run removes what may go, a batch a unit (`settle`), before it
reads another approved day again, one a unit: found, it is written back; gone, its approval is
confirmed for this run's lease alone and the same write removes it (`settle` again), so a run
that ends at its deadline loses no confirmation; refused, its `review` mark counts the
refusal, waits as any refused mark does and pauses its room. What may go: the days
this run confirmed with no other mark since, and, when removing every day no approval names
keeps the copy at or above the baseline less its limit (`data.review_limit`), those of them
with no other mark. An approved day is never removed by the limit, and a confirmation never
outlives its run: a new lease reads the day again. `settle` takes the work row FOR UPDATE,
which waits for every writer of a mark and holds the next until it commits, and then decides
and removes in one statement, so a mark committed before it keeps its day and none commits
between. `settle` is the one function that removes a held day by its rules.

The order of locks, the store's own (work rows, the scrub gate, day rows by id, chunk rows):

- `stage`: the work row (the caller's fence), the candidates inserted in record id order, then
  their `review` marks.
- `restore`: inside `write_day`, after the scrub gate and the day's row: the candidate, its
  approvals, then its mark.
- `settle` and an exclusion's `remove_days`: the work row FOR UPDATE, then the day rows of
  the batch in id order, then their marks and rows. A purge's batch takes no work row: no
  run, approval or exclusion acts on a source being purged.
- `approve_delete`: the work row FOR UPDATE, then the source's state, then the candidates.

An approval is bound to the set the operator saw: `approve_delete` takes the work row FOR
UPDATE, which waits for a run's write in flight (the fence's update holds the row), reads the
source's state in a statement of its own (a source being purged is refused), recomputes the
digest of every (record, staging number) pair and writes approvals only if it still matches.
A day restored and held again has a new staging number, and its old approval went with its
candidate.
"""

from __future__ import annotations

import hashlib
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from typing import Final, Literal

from daimon.core.audience import scope
from daimon.core.data_store.query import all_rows, first_row
from daimon.core.ids import RecordId, RoomKey, SourceId, TenantId
from daimon.data.copy.publication import LOCK_WORK
from daimon.data.copy.state import MARK_WAITED
from daimon.data.marks import hold_for_review
from daimon.data.store import Publication
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

#: What a run skips, beside its channels, once its removal of held days deadlocked twice.
SETTLE: Final = "review:settle"
#: The most days one unit removes: its statement holds the work row, and every mark the chat
#: process writes for the source waits for it.
SETTLE_BATCH: Final = 500
#: Whether held days are ever removed: the one switch. Off, nothing reads `data.deletable_days`
#: or writes an approval (`deletion_on`, which every such function asks first).
HELD_DELETION: Final[bool] = False

type StageWhy = Literal["between", "after_last", "empty_day", "room_gone"]
"""Why a day is held: stored days between two read ones hold nothing now, the days after a
room's last, a day read empty, or Discord said the room is gone."""
type Approval = Literal["approved", "changed", "nothing", "closed", "off"]
"""What `approve_delete` did: approved every held day, refused a set that changed since the
operator looked, found nothing held, refused a source being purged, or refused because this
release removes no held day (`HELD_DELETION`)."""


def deletion_on() -> bool:
    """Whether held days are ever removed (`HELD_DELETION`), read when asked."""
    return HELD_DELETION


@dataclass(frozen=True, slots=True)
class ReviewDay:
    """One held day: its record, room and day, the staging number it was held at, and why."""

    record: RecordId
    room: RoomKey
    channel_id: str
    day: date
    stage: int
    why: StageWhy


@dataclass(frozen=True, slots=True)
class ReviewSet:
    """Every held day of a source, with the digest an approval must name, the days stored,
    the baseline, its limit (`data.review_limit`), and whether removing every held day stays
    within it (`data.within_limit`)."""

    days: tuple[ReviewDay, ...]
    digest: str
    stored: int
    baseline: int
    limit: int
    within: bool


class _Row(BaseModel):
    model_config = ConfigDict(frozen=True)


class _Held(_Row):
    record_id: RecordId
    room: RoomKey
    channel_id: str
    day: date
    stage: int
    why: StageWhy


class _Staged(_Row):
    channel_id: str
    day: date


class _Removed(_Row):
    n: int


class _Due(_Row):
    due: bool


class _Counts(_Row):
    stored: int
    baseline: int
    allowed: int
    within: bool


class _State(_Row):
    publication: Publication


#: The new candidates, of the days stored now, in id order: a day already held keeps its
#: staging number.
_STAGE = (
    "INSERT INTO data.review_candidates (source_id, tenant_id, record_id, channel_id, day, why) "
    "SELECT r.source_id, r.tenant_id, r.id, r.payload->>'channel', "
    "CAST(r.payload->>'day' AS date), h.why FROM unnest(CAST(:i AS uuid[]), "
    "CAST(:w AS text[])) AS h(id, why) JOIN data.records r ON r.id = h.id "
    "WHERE r.source_id = :s ORDER BY r.id "
    "ON CONFLICT (source_id, record_id) DO NOTHING RETURNING channel_id, day"
)
#: The baseline, raised to what is stored now: counted once per staging.
_RAISE = (
    "UPDATE data.source_work SET high_water = greatest(high_water, "
    "(SELECT count(*) FROM data.records WHERE source_id = :s)) WHERE source_id = :s"
)
_RESTORE = (
    "DELETE FROM data.review_candidates WHERE source_id = :s AND record_id = :r "
    "RETURNING channel_id, day"
)
_UNHOLD = (
    "DELETE FROM data.day_marks WHERE source_id = :s AND channel_id = :c AND day = :d "
    "AND kind = 'review'"
)
#: The one physical delete of copied days, in one statement: the days `picked` names (each a
#: `record_id` and whether an operator `approved` it) locked in id order, their `review` marks,
#: then the rows, whose candidates and approvals go with them; the baseline falls by the
#: approved days removed. Its one row: how many went.
_REMOVE = (
    "WITH picked AS ({picked}), locked AS (SELECT r.id, p.approved, "
    "r.payload->>'channel' AS channel_id, CAST(r.payload->>'day' AS date) AS day "
    "FROM data.records r JOIN picked p ON p.record_id = r.id WHERE r.source_id = :s "
    "ORDER BY r.id FOR UPDATE OF r), "
    "unheld AS (DELETE FROM data.day_marks m USING locked l WHERE m.source_id = :s "
    "AND m.channel_id = l.channel_id AND m.day = l.day AND m.kind = 'review'), "
    "gone AS (DELETE FROM data.records r USING locked l WHERE r.id = l.id "
    "RETURNING r.id, l.approved), "
    "lowered AS (UPDATE data.source_work SET high_water = greatest(0, high_water - "
    "(SELECT count(*) FROM gone WHERE approved)) WHERE source_id = :s "
    "AND EXISTS (SELECT 1 FROM gone WHERE approved)) "
    "SELECT count(*) AS n FROM gone"
)
#: Named days, those of `:a` approved.
_NAMED = (
    "SELECT id AS record_id, id = ANY(CAST(:a AS uuid[])) AS approved FROM data.records "
    "WHERE source_id = :s AND id = ANY(CAST(:i AS uuid[]))"
)
#: What may go now (`data.deletable_days`), a batch in id order.
_DELETABLE = (
    "SELECT record_id, approved FROM data.deletable_days(:s, :e) ORDER BY record_id LIMIT :n"
)
_SETTLE_DUE = "SELECT EXISTS (SELECT 1 FROM data.deletable_days(:s, :e)) AS due"
_HELD = (
    "SELECT h.record_id, r.payload->>'room' AS room, h.channel_id, h.day, h.stage, h.why "
    "FROM data.held_days(:s) h JOIN data.records r ON r.id = h.record_id "
)
_ALL_HELD = f"{_HELD} ORDER BY h.record_id"
#: An approved day not read again by this run (lease `:e`), of a room this run does not skip,
#: with no other mark on it (its own read is owed first, and wakes the source by itself),
#: whose `review` mark may be tried (`MARK_WAITED`).
_TO_CONFIRM = (
    "SELECT m.record_id, r.payload->>'room' AS room, m.channel_id, m.day, m.stage, m.why "
    "FROM data.held_days(:s) m JOIN data.records r ON r.id = m.record_id "
    "WHERE m.approved AND NOT m.marked AND m.confirmed_in IS DISTINCT FROM CAST(:e AS bigint) "
    f"AND m.channel_id <> ALL(CAST(:skip AS text[])) AND {MARK_WAITED} "
    "ORDER BY m.record_id LIMIT 1"
)
_CONFIRM = (
    "UPDATE data.review_approvals SET confirmed_in = :e WHERE source_id = :s "
    "AND record_id = :r AND stage = :g"
)
_REFUSED = (
    "UPDATE data.day_marks SET refused_at = coalesce(CAST(:a AS timestamptz), now()), "
    "refusals = least(refusals + 1, 100) WHERE source_id = :s AND channel_id = :c "
    "AND day = :d AND kind = 'review'"
)
#: The days stored, the baseline (never below them), its limit, and whether removing `:h` of
#: the days stays within it.
_COUNTS = (
    "SELECT k.stored, k.baseline, data.review_limit(k.baseline) AS allowed, "
    "data.within_limit(k.stored, :h, k.baseline) AS within FROM (SELECT k.stored, "
    "greatest(w.high_water, k.stored) AS baseline FROM data.source_work w, (SELECT count(*) "
    "AS stored FROM data.records WHERE source_id = :s) k WHERE w.source_id = :s) k"
)
#: An approval of every held day, as `review_set` showed them.
_APPROVE = (
    "INSERT INTO data.review_approvals (source_id, tenant_id, record_id, stage, approved_by) "
    "SELECT :s, :t, record_id, stage, :b FROM data.held_days(:s) ORDER BY record_id "
    "ON CONFLICT DO NOTHING"
)
_STATE = "SELECT publication FROM data.sources WHERE id = :s"


async def stage(
    conn: AsyncConnection,
    tenant: TenantId,
    source: SourceId,
    days: Sequence[tuple[RecordId, StageWhy]],
) -> int:
    """Hold each stored day of `days`, in the caller's transaction, which holds the source's
    work row: a candidate with a fresh staging number and a `review` mark that hides it from
    this commit; a day already held stays as it is, and a day not stored is passed over. The
    baseline is raised to the stored count once. Returns how many days were newly held."""
    if not days:
        return 0
    whys = dict(sorted(days, key=lambda d: str(d[0])))
    args = {"s": source, "i": list(whys), "w": list(whys.values())}
    new = await all_rows(conn, _Staged, _STAGE, args)
    if new:
        await hold_for_review(conn, tenant, source, [(n.channel_id, n.day) for n in new])
        await conn.execute(text(_RAISE), {"s": source})
    return len(new)


async def restore(conn: AsyncConnection, source: SourceId, record: RecordId) -> None:
    """A fresh read found the day and wrote it, in the caller's transaction: it is held no
    longer. Its candidate goes, with its approvals, and its `review` mark."""
    found = await first_row(conn, _Staged, _RESTORE, {"s": source, "r": record})
    if found is not None:
        args = {"s": source, "c": found.channel_id, "d": found.day}
        await conn.execute(text(_UNHOLD), args)


async def _remove(
    conn: AsyncConnection, tenant: TenantId, source: SourceId, picked: str, **args: object
) -> int:
    """`_REMOVE` of the days `picked` names, with its parameters (`args`), in the caller's
    transaction. Returns how many were removed."""
    await scope(conn, tenant)
    got = await first_row(conn, _Removed, _REMOVE.format(picked=picked), {"s": source, **args})
    return 0 if got is None else got.n


async def remove_days(
    conn: AsyncConnection,
    tenant: TenantId,
    source: SourceId,
    ids: Collection[RecordId],
    *,
    approved: Collection[RecordId] = (),
) -> int:
    """Remove the named days, in the caller's transaction: their `review` marks, then the
    rows, whose candidates and approvals go with them. The baseline falls by the days removed
    that an operator approved (`approved`). Returns how many were removed."""
    if not ids:
        return 0
    return await _remove(conn, tenant, source, _NAMED, i=sorted(ids), a=sorted(approved))


def _day(row: _Held) -> ReviewDay:
    return ReviewDay(row.record_id, row.room, row.channel_id, row.day, row.stage, row.why)


async def to_confirm(
    conn: AsyncConnection, source: SourceId, epoch: int, now: datetime, skip: Sequence[str]
) -> ReviewDay | None:
    """The first approved day the run holding lease `epoch` has not read again, of a room not
    in `skip`, with no other mark on it and its `review` mark not waiting (`MARK_WAITED`)."""
    args = {"s": source, "e": epoch, "now": now, "skip": sorted(skip)}
    found = await first_row(conn, _Held, _TO_CONFIRM, args)
    return None if found is None else _day(found)


async def confirm(conn: AsyncConnection, source: SourceId, day: ReviewDay, epoch: int) -> None:
    """The run holding lease `epoch` read the approved day again and Discord still does not
    show it: that run alone may remove it."""
    await conn.execute(text(_CONFIRM), {"s": source, "r": day.record, "g": day.stage, "e": epoch})


async def read_refused(
    conn: AsyncConnection, source: SourceId, day: ReviewDay, at: datetime | None
) -> None:
    """Discord refused the read of an approved day: its `review` mark counts one more refusal,
    with when (the schedule's clock; the database's when None), so it waits as any refused
    mark does and, refused too often, pauses its room (`data.paused`)."""
    args = {"s": source, "c": day.channel_id, "d": day.day, "a": at}
    await conn.execute(text(_REFUSED), args)


async def settle_due(conn: AsyncConnection, source: SourceId, epoch: int) -> bool:
    """Whether the run holding lease `epoch` may remove a day now (`data.deletable_days`):
    never while deletion is off."""
    if not deletion_on():
        return False
    got = await first_row(conn, _Due, _SETTLE_DUE, {"s": source, "e": epoch})
    return got is not None and got.due


async def settle(conn: AsyncConnection, tenant: TenantId, source: SourceId, epoch: int) -> int:
    """Remove a batch of what may go now, in the caller's fenced transaction: the work row FOR
    UPDATE first, which waits for a mark's writer in flight and holds the next one back, then
    one statement that decides and removes (`data.deletable_days`, at most `SETTLE_BATCH`).
    Returns the days removed: none while deletion is off."""
    if not deletion_on():
        return 0
    await scope(conn, tenant)
    await conn.execute(LOCK_WORK, {"s": source})
    return await _remove(conn, tenant, source, _DELETABLE, e=epoch, n=SETTLE_BATCH)


async def review_set(conn: AsyncConnection, source: SourceId) -> ReviewSet:
    """Every held day of the source, in the caller's transaction, and the digest an approval
    must name: the first 16 hex digits of the sha256 of each `record:stage`, by record."""
    rows = await all_rows(conn, _Held, _ALL_HELD, {"s": source})
    got = await first_row(conn, _Counts, _COUNTS, {"s": source, "h": len(rows)})
    pairs = "|".join(f"{r.record_id}:{r.stage}" for r in rows)
    digest = hashlib.sha256(pairs.encode()).hexdigest()[:16]
    days = tuple(_day(r) for r in rows)
    if got is None:
        return ReviewSet(days, digest, 0, 0, 0, within=not days)
    return ReviewSet(days, digest, got.stored, got.baseline, got.allowed, got.within)


async def approve_delete(
    engine: AsyncEngine, tenant: TenantId, source: SourceId, digest: str, by: str
) -> Approval:
    """Approve removing exactly the held days the operator saw (`digest`): the work row FOR
    UPDATE first, then the source's state in a statement of its own, then the digest
    recomputed; approvals are written only if it still matches. Each approved day is read
    again before it is removed. Refused while deletion is off."""
    if not deletion_on():
        return "off"
    async with engine.begin() as conn:
        await scope(conn, tenant)
        await conn.execute(LOCK_WORK, {"s": source})
        state = await first_row(conn, _State, _STATE, {"s": source})
        if state is None or state.publication in ("purging", "purged"):
            return "closed"
        held = await review_set(conn, source)
        if not held.days:
            return "nothing"
        if held.digest != digest:
            return "changed"
        await conn.execute(text(_APPROVE), {"s": source, "t": tenant, "b": by})
    return "approved"
