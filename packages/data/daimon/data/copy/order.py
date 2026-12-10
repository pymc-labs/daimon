"""The order of work every runner keeps: the next unit, asked of the database before each one.

The rule. (1) A mark that may be tried now (`Mark.due`) goes first, in the order of its kind,
but after `MARK_CAP` marks in a row one unit of another kind is let in when one has work. (2)
Among the kinds under the marks (`Kind`) the one served longest ago that has work gets the
next unit: `copy` (rooms not copied yet, parents owing a listing, found threads), `new` (rooms
whose newest message moved) or `daily` (the re-check of the last days, and the slow sweep of
older stored days: one after `SWEEP_TICKS` of the re-check's, or one a `SWEEP_GAP` while no
recent day is due). (3) Each pass works the list it froze when it began (`copy_born`,
`new_pass`, `rewalk_born`, `sweep_born`); later items wait for the next pass. (4) A unit
ends at one committed outcome, the start or end of a pass included, and that transaction
stamps it (`Store._stamp`): its kind goes to the back of the line and the kind's position
moves past the item; a refusal's debt is written in it too. (5) A source is still copying
before its first inventory, or while a recorded room is `scanning` or holds an unconfirmed
no-access answer (`data.still_copying`). (6) Once nothing else is due, the held days that may
go are removed, a batch a unit, before an approved held day is read again, one a unit; a day
the read confirms goes in that unit's own write (`daimon.data.copy.review`).

What it promises once no worker of an earlier version runs the source: a kind with a unit it
can take (not skipped, held, refused or waiting) is served after at most two units of the
other kinds and up to `MARK_CAP` marks before each of the three turns. Not a time: marks are
not rotated among their own kinds; a mark's retry waits are capped at fifteen minutes each,
while the source's continuation, earlier work and repeated refusal add to them; a first copy
ends only when rooms stop being found and each scanning room is copied faster than it grows;
a daily pass is bounded by eight days times the rooms recorded when it began; a deletion no
mark announced, on an older day, is found only once the sweep reaches its day, and so is a day
the copy lacks between two stored days of its room (one it removed that Discord shows again).

A runner asks `choose` before each step and does what it names; the step itself is the
runner's, against its provider. Both runners call this one function.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from typing import Literal

from daimon.core.directory import MarkKind
from daimon.data.copy.review import ReviewDay
from daimon.data.copy.state import (
    MARK_CAP,
    REWALK_DAYS,
    REWALK_EVERY,
    SWEEP_REST,
    SWEEP_TICKS,
    Kind,
    Lease,
    Mark,
    ParentListing,
    PendingThread,
    Position,
    Schedule,
    Serving,
)
from daimon.data.copy.store import Store

type StepKind = Literal[
    "thread_gone",
    "walk",
    "reread",
    "scan",
    "list",
    "check",
    "pending",
    "confirm",
    "copy_pass",
    "new_pass",
    "rewalk",
    "daily",
    "daily_done",
    "sweep_start",
    "sweep_done",
    "review_read",
    "review_settle",
    "end",
]
"""What a run does next: ask about a deleted thread, walk a whole room's stored days, read a
marked day again, scan a room one day on, read a slice of a parent's archived threads, check an
owing parent the inventory lacks, scan a found thread, confirm the no-access answers with a
server-wide question, start `copy`'s list over, start (or end) a pass for new messages, read one
day of the daily re-check or of the sweep, start either, end either, read an approved held
day again, remove the held days that may go, or stop."""


@dataclass(frozen=True, slots=True)
class RunView:
    """What a run knows that the store does not: what it lists and what it skips."""

    parents: frozenset[str]
    """The thread parents this run's inventory lists as readable."""
    skip: frozenset[str]
    """Channels refused in this run, or whose write deadlocked twice: not asked again before
    the next run."""
    held: frozenset[str]
    """Parents whose listing was refused or stuck in this run."""


@dataclass(frozen=True, slots=True)
class Step:
    """The next step, with what it is about, and the unit it is (`serving`)."""

    kind: StepKind
    serving: Serving
    mark: Mark | None = None
    position: Position | None = None
    parent: ParentListing | None = None
    thread: PendingThread | None = None
    day: date | None = None
    copying: bool = False
    """The source is still copying (`data.still_copying`): an old page draws from the
    backfill's share of the budget."""
    held: ReviewDay | None = None
    """An approved held day to read again (`daimon.data.copy.review`)."""
    through: date | None = None
    """The sweep's read of `day` goes on to this day, the day before the room's next stored
    one, and writes any day it finds between (`next_work.SweepDay`)."""


_MARK_STEP: dict[MarkKind, StepKind] = {
    "thread_gone": "thread_gone",
    "room_delete": "walk",
    "room_edit": "walk",
    "edit": "reread",
    "delete": "reread",
}

type _Pick = Callable[[Store, Lease, Schedule, RunView, datetime], Awaitable[Step | None]]


async def _mark(store: Store, lease: Lease, run: RunView, now: datetime) -> Step | None:
    mark = await store.due_mark(lease, now, run.skip)
    if mark is None:
        return None
    return Step(_MARK_STEP[mark.kind], Serving(None, mark=mark), mark=mark)


async def _copy(
    store: Store, lease: Lease, sch: Schedule, run: RunView, now: datetime
) -> Step | None:
    found = await store.next_copy(lease, sch, run.skip, run.held, now)
    match found:
        case Position():
            return Step("scan", Serving("copy", f"1:{found.room_key}"), position=found)
        case ParentListing():
            listed = found.parent_id in run.parents
            kind: StepKind = "list" if listed else "check"
            return Step(kind, Serving("copy", f"2:{found.parent_id}"), parent=found)
        case PendingThread():
            return Step("pending", Serving("copy", f"3:{found.thread_id}"), thread=found)
        case None:
            if await store.copy_more(lease, run.skip, run.held, now):  # through its list: over
                return Step("copy_pass", Serving("copy"))
            return Step("confirm", Serving("copy")) if sch.unconfirmed else None


async def _new(
    store: Store, lease: Lease, sch: Schedule, run: RunView, now: datetime
) -> Step | None:
    if sch.new_room is None:
        due = sch.new_due_at is None or sch.new_due_at <= now
        return Step("new_pass", Serving("new")) if due else None
    room = await store.next_new(lease, sch, run.skip)
    if room is None:  # through its list: the next starts at once if a room is still owed
        return Step("new_pass", Serving("new"))
    return Step("scan", Serving("new", room.room_key), position=room)


async def _daily(
    store: Store, lease: Lease, sch: Schedule, run: RunView, now: datetime
) -> Step | None:
    if sch.rewalk_room is not None:
        if sch.sweep_tick >= SWEEP_TICKS and sch.sweep_open(now):
            return await _sweep(store, lease, sch, run, now)
        nxt = await store.next_daily(lease, sch, run.skip)
        if nxt is None:
            return Step("daily_done", Serving("daily"))
        room, day = nxt
        return Step("rewalk", Serving("daily", room.room_key, day), position=room, day=day)
    if sch.rewalk_due_at is not None and sch.rewalk_due_at <= now:
        since = now.date() - timedelta(days=REWALK_DAYS)
        return Step("daily", Serving("daily"), day=since)
    if sch.sweep_due_at is not None and sch.sweep_due_at <= now:  # no recent day is due
        return await _sweep(store, lease, sch, run, now)
    return None


async def _sweep(store: Store, lease: Lease, sch: Schedule, run: RunView, now: datetime) -> Step:
    """The sweep's next unit: its pass's start (the days up to the day before the re-check's
    window), a stored day of a room recorded before it began, or its end."""
    if sch.sweep_born is None:
        upto = now.date() - timedelta(days=REWALK_DAYS + 1)
        return Step("sweep_start", Serving("daily"), day=upto)
    nxt = await store.next_sweep(lease, sch, run.skip)
    if nxt is None:
        return Step("sweep_done", Serving("daily"))
    serving = Serving("daily", nxt.room_key, nxt.day, sweep=True)
    return Step("rewalk", serving, position=nxt, day=nxt.day, through=nxt.through)


_KINDS: dict[Kind, _Pick] = {"copy": _copy, "new": _new, "daily": _daily}


async def _held(store: Store, lease: Lease, run: RunView, now: datetime) -> Step | None:
    """The held days' unit, once nothing else is due: a mark unit, as their marks are the
    copy's own."""
    found = await store.next_review(lease, now, run.skip)
    if found is None:
        return None
    if found == "settle":
        return Step("review_settle", Serving(None))
    return Step("review_read", Serving(None), held=found)


async def choose(store: Store, lease: Lease, run: RunView, now: datetime) -> Step:
    """The next step: a mark that may be tried now (until `MARK_CAP` in a row), else the first
    kind in the order it was last served that has a unit, else a mark, else the held days'
    unit, else `end`. `now` is the schedule's clock; a lease that is no longer the run's is
    `LeaseLost`."""
    sch = await store.schedule(lease)
    capped = sch.mark_run >= MARK_CAP
    if not capped and (step := await _mark(store, lease, run, now)) is not None:
        return step
    for kind in sch.served:
        step = await _KINDS[kind](store, lease, sch, run, now)
        if step is not None:
            return replace(step, copying=sch.still_copying)
    if capped and (step := await _mark(store, lease, run, now)) is not None:
        return step
    return await _held(store, lease, run, now) or Step("end", Serving(None))


async def write_pass(
    store: Store, lease: Lease, step: Step, now: datetime, skip: Collection[str]
) -> bool:
    """A step that asks the provider nothing, written: a pass's start or end, the held days
    that may go removed, or the no-access answers confirmed once the runner has asked its
    server-wide question. False: the step is the runner's to do against its provider."""
    match step:
        case Step(kind="confirm"):
            await store.confirm(lease)
        case Step(kind="copy_pass"):
            await store.copy_pass(lease)
        case Step(kind="new_pass"):
            await store.new_pass(lease, now, skip)
        case Step(kind="daily", day=date() as since):
            await store.start_daily(lease, since)
        case Step(kind="daily_done"):
            await store.daily_done(lease, now + REWALK_EVERY)
        case Step(kind="sweep_start", day=date() as upto):
            await store.sweep_start(lease, upto)
        case Step(kind="sweep_done"):
            await store.sweep_done(lease, now + SWEEP_REST)
        case Step(kind="review_settle"):
            await store.review_settle(lease)
        case _:
            return False
    return True


def scan_gap(prev: date | None, start: date, day: date) -> tuple[date, date]:
    """The stored days a scan's write of `day` proves hold nothing now (`DayWrite.empty_between`):
    those after the day it read before, or, for its first day, every one from the day the scan
    started from. A scan from a room's start (a first copy, or one after a resume) so deletes
    the stored days before the first day the provider returns."""
    return (prev + timedelta(days=1) if prev else start, day)


def held_end(run: RunView) -> bool:
    """Whether something was refused in this run: the run ends `held` if it is still owed."""
    return bool(run.skip or run.held)
