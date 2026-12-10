"""Held deletion: a stored day the copy no longer finds is hidden at once and kept, and removed
only within the delete limit or on an operator's approval (`formal/data_copy/DeleteReview.tla`).

Every removal Discord's answer implies (a day empty between two others, the days after a
room's last, an empty day, a room gone) is `stage`d, in the removal's own transaction: the day
gets a `review` mark, which hides it, and a candidate row with a fresh staging number. The
baseline (`source_work.high_water`) is raised to the stored count first; only an approval
lowers it, by what that approval removed. A day a fresh read finds again is written by the
copy's one day writer under the scrub gate, which `restore`s it: candidate, approvals and mark
go in that write's transaction. Nothing else removes a `review` mark but `remove_days` and a
purge's last step.

At a run's end the order of work reads each approved day again, one unit a day: found, it is
written back; gone, its approval is `confirmed`; refused, it stays. Then one unit removes the
confirmed days and, when what is left would keep the copy at or above the baseline less
`review_limit`, every other held day. `remove_days` is the one physical delete of a copied day:
the delete limit's, an approval's, an operator's `--exclude` and a purge's.

An approval is bound to the set the operator saw: `approve_delete` takes the work row FOR
UPDATE, which the worker's fence also takes, reads the source's state in a statement of its
own (a source being purged is refused), recomputes the digest of every (record, staging
number) pair and writes approvals only if it still matches. A day restored and held again has
a new staging number, and its old approval went with its candidate.
"""

from __future__ import annotations

import hashlib
import math
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from typing import Final, Literal

from daimon.core.audience import scope
from daimon.core.data_store.query import all_rows, first_row
from daimon.core.ids import RecordId, RoomKey, SourceId, TenantId
from daimon.data.copy.publication import LOCK_WORK
from daimon.data.marks import hold_for_review
from daimon.data.store import Publication, delete_records
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

#: A source may lose this many days, or a tenth of its baseline, without an operator; never
#: more than half of it.
REVIEW_MIN: Final = 200
REVIEW_FRACTION: Final = 0.10
#: What a run skips, beside its channels, once its removal of held days deadlocked twice.
SETTLE: Final = "review:settle"

type StageWhy = Literal["between", "after_last", "empty_day", "room_gone"]
"""Why a day is held: stored days between two read ones hold nothing now, the days after a
room's last, a day read empty, or Discord said the room is gone."""
type Approval = Literal["approved", "changed", "nothing", "closed"]
"""What `approve_delete` did: approved every held day, refused a set that changed since the
operator looked, found nothing held, or refused a source being purged."""


def review_limit(baseline: int) -> int:
    """How many days a source may lose without an operator: the larger of `REVIEW_MIN` and a
    tenth of its baseline, but never more than half of it, so a small source never loses
    all."""
    return min(max(REVIEW_MIN, math.ceil(baseline * REVIEW_FRACTION)), baseline // 2)


def within_limit(stored: int, held: int, baseline: int) -> bool:
    """Whether removing `held` of the `stored` days keeps the copy at or above its baseline
    (never below what is stored) less its limit."""
    base = max(baseline, stored)
    return stored - held >= base - review_limit(base)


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
    the baseline, its limit, and whether removing every held day stays within it."""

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


class _Id(_Row):
    id: RecordId


class _Counts(_Row):
    stored: int
    baseline: int
    held: int
    confirmed: int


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
_LOWER = (
    "UPDATE data.source_work SET high_water = greatest(0, high_water - :n) WHERE source_id = :s"
)
_RESTORE = (
    "DELETE FROM data.review_candidates WHERE source_id = :s AND record_id = :r "
    "RETURNING channel_id, day"
)
_UNHOLD = (
    "DELETE FROM data.day_marks WHERE source_id = :s AND channel_id = :c AND day = :d "
    "AND kind = 'review'"
)
#: The days to remove, locked in id order as every writer of days locks them.
_LOCK_DAYS = (
    "SELECT id FROM data.records WHERE source_id = :s AND id = ANY(CAST(:i AS uuid[])) "
    "ORDER BY id FOR UPDATE"
)
_UNHOLD_REMOVED = (
    "DELETE FROM data.day_marks m USING data.review_candidates c WHERE c.source_id = :s "
    "AND c.record_id = ANY(CAST(:i AS uuid[])) AND m.source_id = c.source_id "
    "AND m.channel_id = c.channel_id AND m.day = c.day AND m.kind = 'review'"
)
_HELD = (
    "SELECT c.record_id, r.payload->>'room' AS room, c.channel_id, c.day, c.stage, c.why "
    "FROM data.review_candidates c JOIN data.records r ON r.id = c.record_id "
    "WHERE c.source_id = :s"
)
_ALL_HELD = f"{_HELD} ORDER BY c.record_id"
#: An approved day not yet read again, of a room this run does not skip.
_TO_CONFIRM = (
    f"{_HELD} AND c.channel_id <> ALL(CAST(:skip AS text[])) AND EXISTS (SELECT 1 FROM "
    "data.review_approvals a WHERE a.source_id = c.source_id AND a.record_id = c.record_id "
    "AND a.stage = c.stage AND a.confirmed_at IS NULL) ORDER BY c.record_id LIMIT 1"
)
_CONFIRMED = (
    "SELECT c.record_id AS id FROM data.review_candidates c JOIN data.review_approvals a "
    "ON a.source_id = c.source_id AND a.record_id = c.record_id AND a.stage = c.stage "
    "WHERE c.source_id = :s AND a.confirmed_at IS NOT NULL ORDER BY c.record_id"
)
_CONFIRM = (
    "UPDATE data.review_approvals SET confirmed_at = now() WHERE source_id = :s "
    "AND record_id = :r AND stage = :g"
)
_REST = "SELECT record_id AS id FROM data.review_candidates WHERE source_id = :s ORDER BY 1"
_COUNTS = (
    "SELECT (SELECT count(*) FROM data.records WHERE source_id = :s) AS stored, "
    "w.high_water AS baseline, "
    "(SELECT count(*) FROM data.review_candidates WHERE source_id = :s) AS held, "
    "(SELECT count(*) FROM data.review_approvals WHERE source_id = :s "
    "AND confirmed_at IS NOT NULL) AS confirmed "
    "FROM data.source_work w WHERE w.source_id = :s"
)
_APPROVE = (
    "INSERT INTO data.review_approvals (source_id, tenant_id, record_id, stage, approved_by) "
    "SELECT source_id, tenant_id, record_id, stage, :b FROM data.review_candidates "
    "WHERE source_id = :s ORDER BY record_id ON CONFLICT DO NOTHING"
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


async def remove_days(
    conn: AsyncConnection,
    tenant: TenantId,
    source: SourceId,
    ids: Sequence[RecordId],
    *,
    approved: bool,
) -> int:
    """The one physical delete of copied days, in the caller's transaction: the days locked in
    id order, their `review` marks, then the rows, whose candidates and approvals go with them.
    `approved`: an operator approved it, so the baseline falls by the days removed. Returns
    how many were removed."""
    if not ids:
        return 0
    locked = [d.id for d in await all_rows(conn, _Id, _LOCK_DAYS, {"s": source, "i": list(ids)})]
    if not locked:
        return 0
    await conn.execute(text(_UNHOLD_REMOVED), {"s": source, "i": locked})
    removed = await delete_records(conn, tenant, locked)
    if approved:
        await conn.execute(text(_LOWER), {"s": source, "n": removed})
    return removed


def _day(row: _Held) -> ReviewDay:
    return ReviewDay(row.record_id, row.room, row.channel_id, row.day, row.stage, row.why)


async def to_confirm(
    conn: AsyncConnection, source: SourceId, skip: Sequence[str]
) -> ReviewDay | None:
    """The first approved day not yet read again, of a room not in `skip`."""
    found = await first_row(conn, _Held, _TO_CONFIRM, {"s": source, "skip": sorted(skip)})
    return None if found is None else _day(found)


async def confirm(conn: AsyncConnection, source: SourceId, day: ReviewDay) -> None:
    """The copy read the approved day again and Discord still does not show it."""
    await conn.execute(text(_CONFIRM), {"s": source, "r": day.record, "g": day.stage})


async def settle_due(conn: AsyncConnection, source: SourceId) -> bool:
    """Whether `settle` would remove anything now: a confirmed day, or every held day
    within the limit."""
    got = await first_row(conn, _Counts, _COUNTS, {"s": source})
    if got is None or not got.held:
        return False
    return bool(got.confirmed) or within_limit(got.stored, got.held, got.baseline)


async def settle(conn: AsyncConnection, tenant: TenantId, source: SourceId) -> int:
    """Remove the confirmed days, the baseline falling by them; then every other held day if
    removing them keeps the copy within the limit. Returns the days removed."""
    confirmed = [d.id for d in await all_rows(conn, _Id, _CONFIRMED, {"s": source})]
    removed = await remove_days(conn, tenant, source, confirmed, approved=True)
    got = await first_row(conn, _Counts, _COUNTS, {"s": source})
    if got is not None and got.held and within_limit(got.stored, got.held, got.baseline):
        rest = [d.id for d in await all_rows(conn, _Id, _REST, {"s": source})]
        removed += await remove_days(conn, tenant, source, rest, approved=False)
    return removed


async def review_set(conn: AsyncConnection, source: SourceId) -> ReviewSet:
    """Every held day of the source, in the caller's transaction, and the digest an approval
    must name: the first 16 hex digits of the sha256 of each `record:stage`, by record."""
    rows = await all_rows(conn, _Held, _ALL_HELD, {"s": source})
    got = await first_row(conn, _Counts, _COUNTS, {"s": source})
    stored = 0 if got is None else got.stored
    baseline = max(stored, 0 if got is None else got.baseline)
    pairs = "|".join(f"{r.record_id}:{r.stage}" for r in rows)
    digest = hashlib.sha256(pairs.encode()).hexdigest()[:16]
    days = tuple(_day(r) for r in rows)
    limit = review_limit(baseline)
    within = within_limit(stored, len(days), baseline)
    return ReviewSet(days, digest, stored, baseline, limit, within)


async def approve_delete(
    engine: AsyncEngine, tenant: TenantId, source: SourceId, digest: str, by: str
) -> Approval:
    """Approve removing exactly the held days the operator saw (`digest`): the work row FOR
    UPDATE first, then the source's state in a statement of its own, then the digest
    recomputed; approvals are written only if it still matches. Each approved day is read
    again before it is removed."""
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
        await conn.execute(text(_APPROVE), {"s": source, "b": by})
    return "approved"
