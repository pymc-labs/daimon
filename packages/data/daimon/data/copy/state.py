"""What a copy of a source still has to do, as the store keeps it, and what it owes.

Every value here is read from or written to the copy's tables (migration `copy_work`). A
source's schedule and lease are its `data.source_work` row; its positions, pending threads,
listing debts and marks are rows of their own tables. `debts` is the one read of what a source
owes, and `publish` is the one write that makes a source readable: under the work row's lock,
only when the first copy is complete and nothing is owed (`formal/data_copy/CopyDebt.tla`,
`PublishedAtBoundary`).

A provider's kind (`ProviderKind`, `data.sources.kind`) says who a source is; a record's kind
(`daimon.data.store.CHAT_WINDOW`) says what a record is. They are never one field.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from enum import Enum
from typing import Final, Literal

from daimon.core.data_store import all_rows, first_row
from daimon.core.directory import NO_DAY, MarkKind
from daimon.core.errors import DaimonError
from daimon.core.ids import RoomKey, SourceId, TenantId
from daimon.data.store import RecordIn
from pydantic import BaseModel, ConfigDict
from sqlalchemy.ext.asyncio import AsyncConnection

type ProviderKind = Literal["discord"]
"""Who a source is (`data.sources.kind`)."""
type UnitKind = Literal["scan", "mark", "rewalk", "walk"]
"""What a day's write is part of: a scan in order, a mark's re-read, the daily re-check, or a
whole room's walk."""
type RunEnd = Literal["done", "held", "continue", "lost", "refused_page", "off"]
"""How a run ended; logged, never stored."""
type HeldReason = Literal["refused", "not_readable", "paging_stuck"]
"""Why a parent's listing of archived threads is still owed."""

#: How long a lease holds without a write; every fenced write renews it.
LEASE: Final = timedelta(minutes=10)
#: How often a copied source is checked for new messages.
NEW_EVERY: Final = timedelta(minutes=15)
#: How often the last days of every room are read again, and each listing made again.
REWALK_EVERY: Final = timedelta(days=1)
#: How many days back the daily re-check reads.
REWALK_DAYS: Final = 7
#: Discord stamps an archive by its own clock, which may run behind the database's: a listing
#: from a parent's mark asks back to the mark less this (`CopyDebt.tla`, config NoMargin).
LISTING_MARGIN: Final = timedelta(minutes=5)
#: The rewalk position of a re-check started and not yet past its first day.
REWALK_START: Final = RoomKey("")


class LeaseLost(DaimonError):
    """The lease's number moved: another run holds the source. This run writes nothing more."""

    code: Literal["lease_lost"] = "lease_lost"


class FeatureOff(DaimonError):
    """Demo chat is off for the workspace: no request is made and no row written for it."""

    code: Literal["feature_off"] = "feature_off"


class RefusedPage(DaimonError):
    """A provider answered a page that does not move past the last one: the run stops and the
    source is tried again later. A runner raises a subclass of its own."""

    code: Literal["refused_page"] = "refused_page"


class WrongDay(DaimonError, ValueError):
    """A day's write that contradicts itself, or whose record is not the day it names: a
    runner's or a renderer's mistake."""

    code: Literal["wrong_day"] = "wrong_day"


class _Row(BaseModel):
    model_config = ConfigDict(frozen=True)


@dataclass(frozen=True, slots=True)
class Lease:
    """A run's hold on a source: valid while `epoch` is the source's lease number."""

    tenant: TenantId
    source: SourceId
    epoch: int
    holder: str


class SourceWork(_Row):
    """A source's schedule: what it still has to do and when."""

    first_copy: bool
    new_due_at: datetime | None
    rewalk_due_at: datetime | None
    rewalk_since: date | None
    rewalk_room: RoomKey | None
    rewalk_day: date | None
    continue_at: datetime | None


class ParentListing(_Row):
    """One thread parent's listing of archived threads: what it still owes."""

    parent_id: str
    name: str
    full_listed: bool
    """A full listing of it has completed."""
    listed_through: datetime | None
    """The database's clock read just before that listing's first request."""
    due: bool
    """The daily listing is owed."""
    held_reason: HeldReason | None
    held_since: datetime | None

    def owes(self) -> bool:
        return not self.full_listed or self.due


class Position(_Row):
    """A room's two positions: its last day committed in order and its newest message as
    listed before the scan that committed through it."""

    room_key: RoomKey
    channel_id: str
    committed_day: date | None
    scanned_head: str | None


def scanned_to_head(position: Position | None, head: str | None) -> bool:
    """Whether a room's scan has reached its newest message as the inventory listed it
    (`head`): its last day committed with a head, or, for a room that holds no message, its
    scan run once. The first copy ends only when every listed room's has
    (`Store.end_first_copy`)."""
    return position is not None and (position.scanned_head is not None or head is None)


class Mark(_Row):
    """A change Discord announced, or a day it refused to read: the day, thread or room it
    names is read again before the mark goes."""

    channel_id: str
    day: date
    kind: MarkKind
    seq: int
    walk_seq: int | None = None
    """A whole room's walk: the number taken at its start; older marks are answered by it."""
    walked_through: date | None = None
    """A whole room's walk: the last stored day it has read."""
    refused_at: datetime | None = None
    """Discord refused the read that was to clear it."""

    @property
    def whole(self) -> bool:
        """Whether it names a whole thread or room rather than one day."""
        return self.day == NO_DAY and self.kind not in ("edit", "delete")


class PendingThread(_Row):
    """A thread a listing found that no scan has finished, with the head the listing saw."""

    thread_id: str
    parent_id: str
    name: str
    archived_at: datetime | None
    head: str | None


@dataclass(frozen=True, slots=True)
class Debts:
    """What a source owes, read in one transaction. The first copy is apart: `none()` is about
    debts only, and `publish` needs both."""

    first_copy: bool | None
    """True: some room the inventory listed is not yet scanned to its head. None: the source
    has no work row (it never started)."""
    parents: tuple[ParentListing, ...]
    """The parents that owe a listing."""
    marks: tuple[Mark, ...]
    pending: int
    rewalking: bool
    """The daily re-check is under way."""
    recheck_due: bool
    """The daily re-check is due by the clock and not started."""

    def none(self) -> bool:
        """Up to date: nothing is owed (the first copy is not a debt)."""
        return not (
            self.parents or self.marks or self.pending or self.rewalking or self.recheck_due
        )

    def held(self) -> bool:
        """Whether something Discord refused or holds back is owed: a parent's listing held
        for a reason, or a mark whose read was refused."""
        return any(p.held_reason is not None for p in self.parents) or any(
            m.refused_at is not None for m in self.marks
        )


@dataclass(frozen=True, slots=True)
class Work:
    """Everything a run reads of its source at once."""

    kind: ProviderKind
    connection: str
    source: SourceWork
    marks: tuple[Mark, ...]
    pending: tuple[PendingThread, ...]
    positions: Mapping[RoomKey, Position]
    excluded: frozenset[str]
    parents: Mapping[str, ParentListing]


@dataclass(frozen=True, slots=True)
class DayWrite:
    """One day's write, in one fenced transaction (`Store.commit_day`)."""

    unit: UnitKind
    room: RoomKey
    channel_id: str
    day: date
    read_seq: int
    """The change number taken before the first page that held the day: marks older than it
    are answered by this read."""
    record: RecordIn | None
    """The day as read now; None: the day holds nothing now."""
    empty_between: tuple[date, date] | None = None
    """Stored days in [lo, hi) hold nothing now."""
    head: str | None = None
    """The room's newest message as listed before the scan: only with the room's last day."""
    last: bool = False
    """The room's last day: stored days after it hold nothing now."""
    position_only: bool = False
    """An empty room: its head, no day."""
    thread_done: str | None = None
    """A pending thread this scan finished."""
    rewalk: tuple[RoomKey, date] | None = None
    """The daily re-check moves past this room and day."""
    walk: MarkKind | None = None
    """A whole room's walk: its mark's `walked_through` moves to this day."""
    refused: bool = False
    """Discord refused the day: its mark, with when, and no write of the day. A refused day
    moves only the re-check past it (`rewalk`); it writes, deletes and moves nothing else."""

    def __post_init__(self) -> None:
        if self.head is not None and not self.last:
            raise WrongDay(f"{self.room} {self.day}: a head comes only with the last day")
        if not self.refused:
            return
        carried = [
            name
            for name, value in (
                ("record", self.record),
                ("empty_between", self.empty_between),
                ("head", self.head),
                ("last", self.last or None),
                ("position_only", self.position_only or None),
                ("thread_done", self.thread_done),
                ("walk", self.walk),
            )
            if value is not None
        ]
        if self.unit != "rewalk":
            carried.append(f"unit {self.unit}")
        if carried:
            raise WrongDay(
                f"{self.room} {self.day}: a refused day writes its mark and moves only the "
                f"re-check, not {', '.join(carried)}"
            )


class Keep(Enum):
    """A field of `WorkUpdate` left as it is."""

    KEEP = "keep"


KEEP: Final = Keep.KEEP

type WorkColumn = Literal[
    "new_due_at", "rewalk_due_at", "rewalk_since", "rewalk_room", "rewalk_day"
]
type WorkValue = bool | datetime | date | str | None


@dataclass(frozen=True, slots=True)
class WorkUpdate:
    """The schedule's fields a step sets; every other stays. The first copy ends only through
    `Store.end_first_copy`."""

    new_due_at: datetime | None | Keep = KEEP
    rewalk_due_at: datetime | None | Keep = KEEP
    rewalk_since: date | None | Keep = KEEP
    rewalk_room: RoomKey | None | Keep = KEEP
    rewalk_day: date | None | Keep = KEEP

    def fields(self) -> tuple[tuple[WorkColumn, WorkValue], ...]:
        """The fields set, by column name."""
        given: tuple[tuple[WorkColumn, WorkValue | Keep], ...] = (
            ("new_due_at", self.new_due_at),
            ("rewalk_due_at", self.rewalk_due_at),
            ("rewalk_since", self.rewalk_since),
            ("rewalk_room", self.rewalk_room),
            ("rewalk_day", self.rewalk_day),
        )
        return tuple((k, v) for k, v in given if not isinstance(v, Keep))


def rewalk_next(work: Work) -> tuple[RoomKey, date] | None:
    """The daily re-check's next unit: the first room and day after where it got to, over
    every room with a committed day since the re-check's first day, in order. None: it has
    read them all."""
    since = work.source.rewalk_since
    if since is None:
        return None
    units = sorted(
        (key, since + timedelta(days=i))
        for key, p in work.positions.items()
        if p.committed_day is not None and p.committed_day >= since
        for i in range((p.committed_day - since).days + 1)
    )
    at = (work.source.rewalk_room or REWALK_START, work.source.rewalk_day or date.min)
    return next((u for u in units if u > at), None)


# --- what a source owes -------------------------------------------------------------------

#: The re-check's due time against the clock read now, not at the transaction's start: a
#: publication that waited for the work row past it owes it (`CopyDebt.tla`, ClockAtStart).
_WORK = (
    "SELECT first_copy, rewalk_room IS NOT NULL AS rewalking, "
    "(rewalk_room IS NULL AND rewalk_due_at <= "
    "coalesce(CAST(:n AS timestamptz), clock_timestamp())) "
    "AS recheck_due FROM data.source_work WHERE source_id = :s"
)
_PARENTS = (
    "SELECT parent_id, name, full_listed, listed_through, due, held_reason, held_since "
    "FROM data.parent_listings WHERE source_id = :s AND (NOT full_listed OR due) "
    "ORDER BY name, parent_id"
)
_MARKS = (
    "SELECT channel_id, day, kind, seq, walk_seq, walked_through, refused_at "
    "FROM data.day_marks WHERE source_id = :s ORDER BY seq"
)
_PENDING = "SELECT count(*) AS n FROM data.pending_threads WHERE source_id = :s"


class _WorkDebt(_Row):
    first_copy: bool
    rewalking: bool
    recheck_due: bool | None


class _Count(_Row):
    n: int


async def debts(conn: AsyncConnection, source: SourceId, *, now: datetime | None) -> Debts:
    """The one read of what a source owes, in the caller's transaction (its workspace named):
    its marks, its pending threads, each parent owing a listing, and a daily re-check under
    way or due by `now` (the database's clock, read at this statement, when None) and not
    started."""
    args = {"s": source}
    work = await first_row(conn, _WorkDebt, _WORK, {**args, "n": now})
    parents = await all_rows(conn, ParentListing, _PARENTS, args)
    marks = await all_rows(conn, Mark, _MARKS, args)
    pending = await first_row(conn, _Count, _PENDING, args)
    return Debts(
        first_copy=None if work is None else work.first_copy,
        parents=tuple(parents),
        marks=tuple(marks),
        pending=0 if pending is None else pending.n,
        rewalking=work is not None and work.rewalking,
        recheck_due=work is not None and work.recheck_due is True,
    )
