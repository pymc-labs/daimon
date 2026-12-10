"""What a copy of a source still has to do, and what it owes: the values and the decisions
made from them, with no SQL.

Every value here is read from or written to the copy's tables (migration `copy_work`). A
source's schedule and lease are its `data.source_work` row; its positions, pending threads,
listing debts and marks are rows of their own tables. `publication` reads what is owed into
`Debts`; `Store` writes the rest.

A provider's kind (`ProviderKind`, `data.sources.kind`) says who a source is; a record's kind
(`daimon.data.store.CHAT_WINDOW`) says what a record is. They are never one field.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Final, Literal

from daimon.core.directory import NO_DAY, MarkKind
from daimon.core.errors import DaimonError
from daimon.core.ids import RoomKey, SourceId, TenantId
from daimon.data.store import Publication, RecordIn, Tombstones
from pydantic import BaseModel, ConfigDict

type ProviderKind = Literal["discord"]
"""Who a source is (`data.sources.kind`)."""
type UnitKind = Literal["scan", "mark", "rewalk", "walk"]
"""What a day's write is part of: a scan in order, a mark's re-read, the daily re-check, or a
whole room's walk."""
type Kind = Literal["copy", "new", "daily"]
"""The kinds of work under the marks, which take turns (`source_work.served`): rooms not yet
copied, parents owing a listing and found threads; rooms whose newest message moved; the
daily re-check of the last days, and the slow sweep of older stored days."""
type RunEnd = Literal["done", "held", "continue", "lost", "refused_page", "off", "stopped"]
"""How a run ended; logged, never stored. `stopped`: Discord refused the bot's credential
(`daimon.data.copy.stop`)."""
type HeldReason = Literal["refused", "not_readable", "paging_stuck"]
"""Why a parent's listing of archived threads is still owed."""
type RoomState = Literal["scanning", "scanned", "cannot_read"]
"""Where a room stands: its scan has not reached its newest message yet, it has, or Discord
said the bot has no access to it. Only the scan's step that reaches the newest message makes a
room `scanned`, and only `Store.cannot_read` makes it `cannot_read`; only a refused server-wide
question (`Store.cannot_read_server`) makes an unconfirmed `cannot_read` room `scanning` again."""
type CannotReadReason = Literal["missing_access", "missing_permissions"]
"""Why Discord refuses the bot a room, or the whole server: it cannot see it (Discord's 50001,
"Missing Access"), or it lacks a permission it needs to read it (50013, "Missing
Permissions")."""

#: The publications a source copies in: anything else is retired, purging or purged, and no
#: run takes it or writes to it.
LIVE: Final[tuple[Publication, ...]] = ("started", "published")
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
#: The position of a pass for new messages started and not yet past its first room.
NEW_START: Final = RoomKey("")
#: Marks in a row before one unit of another kind is let in, when one has work.
MARK_CAP: Final = 8
#: A mark Discord refused twice waits this long before its next try, doubling with each
#: refusal after, to `MARK_WAIT_MAX`.
MARK_WAIT: Final = timedelta(minutes=1)
MARK_WAIT_MAX: Final = timedelta(minutes=15)
#: A mark `m` may be tried at `:now` (`Mark.due`; `data.due_sources` holds the same rule): a
#: mark refused too often in a row (`data.paused`) waits for an operator (`daimon sources
#: retry`), still owed and still hiding what it hid.
MARK_WAITED: Final = (
    "(NOT data.paused(m.refusals) AND (m.refusals < 2 OR m.refused_at IS NULL OR "
    "m.refused_at + make_interval(secs => "
    f"least({MARK_WAIT_MAX.total_seconds()}, {MARK_WAIT.total_seconds()} "
    "* power(2, m.refusals - 2))) <= :now))"
)
#: Pages of a parent's archived threads one unit reads; the next unit goes on from there.
LIST_PAGES: Final = 10
#: The slow sweep reads one stored day older than the re-check's window after this many of the
#: re-check's own days, so it waits behind at most four of them.
SWEEP_TICKS: Final = 4
#: While no recent day is due, the sweep reads one older day at most this often.
SWEEP_GAP: Final = timedelta(minutes=1)
#: A sweep that has read every older day starts over after this rest.
SWEEP_REST: Final = timedelta(days=1)


class LeaseLost(DaimonError):
    """The lease's number moved: another run holds the source. This run writes nothing more."""

    code: Literal["lease_lost"] = "lease_lost"


class NotStarted(DaimonError):
    """The source is not live (`LIVE`: it is retired, purging or purged) or does not exist: it
    is not opened, whatever its rooms hold, and no run takes it."""

    code: Literal["not_started"] = "not_started"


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


class Schedule(_Row):
    """A source's schedule as one choice of the next unit reads it: whether it is still copying
    (`data.still_copying`), the kinds in the order they were last served and the marks in a
    row, and where each kind's pass is."""

    still_copying: bool
    unconfirmed: bool
    """Some room holds a no-access answer no server-wide question has confirmed."""
    served: tuple[Kind, ...]
    mark_run: int
    copy_item: str | None
    copy_born: int
    new_due_at: datetime | None
    new_room: RoomKey | None
    new_pass: int
    rewalk_due_at: datetime | None
    rewalk_since: date | None
    rewalk_room: RoomKey | None
    rewalk_day: date | None
    rewalk_born: int | None
    sweep_room: RoomKey | None
    sweep_day: date | None
    sweep_upto: date | None
    sweep_born: int | None
    """The sweep's pass is under way: it began at this number, over the rooms recorded by then;
    None while it rests."""
    sweep_due_at: datetime | None
    sweep_tick: int
    """The re-check's days read since the sweep's last day."""

    def sweep_open(self, now: datetime) -> bool:
        """Whether the sweep may take a day: its pass is under way, or its rest is over."""
        rested = self.sweep_due_at is not None and self.sweep_due_at <= now
        return self.sweep_born is not None or rested


@dataclass(slots=True)
class Serving:
    """The unit a run is doing: the kind it serves (None: a mark) and, for its kind, the item
    its outcome moves the kind's position past. The outcome's transaction stamps it
    (`Store._stamp`); `stamped` is set once that transaction has committed."""

    kind: Kind | None
    item: str | None = None
    day: date | None = None
    mark: Mark | None = None
    """A mark unit's mark as selected, with its number then: a refusal is written to it."""
    sweep: bool = False
    """A day of the slow sweep: its stamp moves the sweep's position, not the re-check's."""
    stamped: bool = False


class Deadlocked(DaimonError):
    """A unit's write was aborted twice to break a deadlock with the chat process's mark
    writer: its refusal and stamp are written and the channel is skipped for the run."""

    code: Literal["deadlocked"] = "deadlocked"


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
    list_before: datetime | None = None
    """A listing part way through: the next slice asks for threads archived before this."""
    list_started: datetime | None = None
    """A listing part way through: the database's clock read before its first request."""

    def owes(self) -> bool:
        return not self.full_listed or self.due


class Position(_Row):
    """A room's place in the copy: its last day committed in order, the newest message its
    last scan to the end proved copied (`DayWrite.head`), and where it stands."""

    room_key: RoomKey
    channel_id: str
    committed_day: date | None
    scanned_head: str | None
    state: RoomState
    reason: CannotReadReason | None


_SAYS: Final[Mapping[CannotReadReason, str]] = {
    "missing_access": "the bot cannot see this channel, so it is not copied.",
    "missing_permissions": "the bot is not allowed to read this channel, so it is not copied.",
}
_SERVER_SAYS: Final[Mapping[CannotReadReason, str]] = {
    "missing_access": "The bot cannot see this server, so nothing is copied or published "
    "until it can.",
    "missing_permissions": "The bot is not allowed to read this server, so nothing is copied "
    "or published until it is.",
}
_UNKNOWN_KINDS: Final = (
    "Some changes waiting here are of a kind this copy worker does not know, so nothing is "
    "published until it is upgraded."
)
_NO_ROOM_READ: Final = (
    "The bot can read no room here, so the copy is not published until it can read one."
)


class CannotRead(_Row):
    """A room Discord said the bot has no access to: nothing more is copied from it, its
    stored days stay hidden by its whole-room mark, and it does not keep the first copy
    owed. The pass for new messages reads it again."""

    room_key: RoomKey
    channel_id: str
    reason: CannotReadReason

    def line(self, name: str) -> str:
        """The room's line in a source's status, in an operator's words, after `name`, its
        display name as the caller writes it ("#general", "a thread in #team")."""
        return (
            f"{name}: {_SAYS[self.reason]} What was copied from it stays hidden until the "
            "bot can read it again."
        )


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
    """Discord refused the read that was to clear it, the last time."""
    refusals: int = 0
    """How often Discord refused it; a fresh mark has none."""
    paused: bool = False
    """Refused too often in a row (`data.paused`, read with the row): tried again only once
    an operator says so."""

    def due(self, now: datetime) -> bool:
        """Whether it may be tried now: never refused, refused once (the run that was refused
        skips its room), or past its wait, `MARK_WAIT` from the second refusal, doubling to
        `MARK_WAIT_MAX`, and not `paused` (`data.due_sources` and the store's choice hold the
        same rule)."""
        if self.paused:
            return False
        if self.refusals < 2 or self.refused_at is None:
            return True
        doublings = min(self.refusals - 2, 10)  # 1,024 minutes is past the cap already
        wait = min(MARK_WAIT_MAX, MARK_WAIT * (1 << doublings))
        return self.refused_at + wait <= now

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
    cannot_read: bool = False
    """Discord said the bot has no access to the thread: the row waits for it, owed by
    nobody and never due, and a run reads the thread again after its listings."""
    refused: bool = False
    """Discord refused its read for another reason: it stays owed, and status names it."""


type PausedKind = MarkKind | Literal["review"]
"""A paused mark's kind: one the copy settles, or a held day's hold."""


@dataclass(frozen=True, slots=True)
class PausedMark:
    """A mark Discord refused too often in a row (`data.paused`): its room, day and kind."""

    channel_id: str
    day: date
    kind: PausedKind


@dataclass(frozen=True, slots=True)
class Debts:
    """What a source owes, read in one transaction. The first copy is apart: `none()` is about
    debts only, and `publish` needs both."""

    first_copy: bool | None
    """True: the source is still copying (`data.still_copying`: no inventory yet, a room it
    recorded is scanning or holds a no-access answer not yet confirmed, or a parent's first
    listing runs: not complete, not held, and not paused for an operator). None: the source
    has no work row (it never started)."""
    parents: tuple[ParentListing, ...]
    """The parents that owe a listing."""
    marks: tuple[Mark, ...]
    pending: int
    rewalking: bool
    """The daily re-check is under way."""
    recheck_due: bool
    """The daily re-check is due by the clock and not started."""
    cannot_read: tuple[CannotRead, ...]
    """Rooms Discord said the bot cannot read: named in status. Their marks and pending rows
    wait for them and are not in `marks` or `pending`."""
    unconfirmed: int
    """Rooms that became `cannot_read` since the last answered server-wide question: the bot
    may have lost the whole server, so they are owed until one is answered."""
    server_cannot_read: CannotReadReason | None
    """Discord refused the bot a server-wide question: the source is stopped and has
    discharged nothing."""
    no_room_read: bool
    """The first copy ended, the server has a channel that holds messages and no room was
    read: it is not published."""
    refused_threads: tuple[str, ...] = ()
    """The found threads (pending) whose read Discord refused, not for want of access, by id."""
    unknown_kinds: tuple[str, ...] = ()
    """Kinds of mark a later version wrote that this copy cannot settle: owed, never cleared
    here, so nothing publishes past them."""
    in_review: int = 0
    """Stored days held for review (`data.review_candidates`): hidden, and removed only by the
    delete limit or an operator's approval (`daimon.data.copy.review`). Not a debt: the copy
    owes Discord nothing for them, and a held day stays hidden after a publication."""
    approved: int = 0
    """Held days an operator approved for removal, which a run reads again first."""
    paused: tuple[PausedMark, ...] = ()
    """Every mark that waits for an operator (`data.paused`), a held day's and those of a
    room the bot cannot read included: each pauses its room until `daimon sources retry`."""

    def none(self) -> bool:
        """Up to date: nothing is owed (the first copy is not a debt)."""
        return not (
            self.parents
            or self.marks
            or self.pending
            or self.rewalking
            or self.recheck_due
            or self.unconfirmed
            or self.server_cannot_read
            or self.unknown_kinds
        )

    def publishable(self) -> bool:
        """The first copy is complete, nothing is owed and some room was read."""
        return self.first_copy is False and self.none() and not self.no_room_read

    def stop_line(self) -> str | None:
        """Why the whole source waits, in an operator's words, beside each room's `line`."""
        if self.server_cannot_read is not None:
            return _SERVER_SAYS[self.server_cannot_read]
        if self.unknown_kinds:
            return _UNKNOWN_KINDS
        return _NO_ROOM_READ if self.no_room_read else None

    def held(self) -> bool:
        """Whether something Discord refused or holds back is owed: a parent's listing held
        for a reason, a mark whose read was refused, or a found thread whose read was."""
        return (
            any(p.held_reason is not None for p in self.parents)
            or any(m.refused_at is not None for m in self.marks)
            or bool(self.refused_threads)
        )


@dataclass(frozen=True, slots=True)
class Work:
    """What a run reads of its source once, at its start: who it is, what is left out and
    whether its first copy runs. What to do next is asked of the store before each unit."""

    kind: ProviderKind
    connection: str
    excluded: frozenset[str]
    first_copy: bool
    """The source's first copy was running when the run took it (`data.still_copying`)."""


type Render = Callable[[Tombstones], RecordIn | None]
"""A day's record rendered under the scrub gate's tombstones: a source whose days name people
renders in the write's own transaction while it holds the gate (`hold_gate`), so no scrub
commits between the render and the write."""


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
    record: RecordIn | Render | None
    """The day as read now, or how to render it under the scrub gate; None (or a render
    giving None): the day holds nothing now."""
    empty_between: tuple[date, date] | None = None
    """Stored days in [lo, hi) hold nothing now."""
    head: str | None = None
    """Only with the room's last day: the newest message the scan proves copied. A scan that
    began after this run's inventory answered and read to the end of the room (a short or
    empty last page) gives the greater of the newest message that inventory listed for the
    room and the newest it read, since Discord's pointer stays on a deleted message; any
    other scan gives the newest it read. Never a value read after the answer."""
    last: bool = False
    """The room's last day: stored days after it hold nothing now."""
    position_only: bool = False
    """An empty room: its head, no day."""
    thread_done: str | None = None
    """A pending thread this scan finished."""
    walk: MarkKind | None = None
    """A whole room's walk: its mark's `walked_through` moves to this day."""
    refused: bool = False
    """Discord refused the day: its mark, with when, and no write of the day; it writes,
    deletes and moves nothing else (the unit's stamp moves the re-check past it)."""
    intermediate: bool = False
    """A scan's day read again where it resumed, with more to come in the same unit: no
    outcome of its own, so it is not stamped."""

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
                ("intermediate", self.intermediate or None),
            )
            if value is not None
        ]
        if self.unit != "rewalk":
            carried.append(f"unit {self.unit}")
        if carried:
            raise WrongDay(
                f"{self.room} {self.day}: a refused day writes only its mark, not "
                f"{', '.join(carried)}"
            )
