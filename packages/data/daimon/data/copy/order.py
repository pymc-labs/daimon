"""The order of work every runner keeps: the first step that holds, given what the source
owes and what this run listed.

Marks of deleted threads, whole-room deletes, day marks, whole-room edits, the first copy's
rooms (each the store records `scanning`, listed or not, and each its end found short of its
listed head, again once a run), each owing parent's listing, the check of an owing parent
missing from the inventory, found threads, the end of the first copy (`Store.end_first_copy`,
which says which rooms keep it owed), the pass for new messages (once a run), the daily
re-check under way, and the daily tick. A runner asks `next_step` before each step and does
what it names; the step itself is the runner's, against its provider.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Literal

from daimon.core.directory import DAY_KINDS, MarkKind
from daimon.core.ids import RoomKey
from daimon.data.copy.state import (
    NEW_EVERY,
    REWALK_DAYS,
    REWALK_EVERY,
    Mark,
    ParentListing,
    PendingThread,
    Work,
    WorkUpdate,
    rewalk_next,
)

type StepKind = Literal[
    "thread_gone",
    "walk",
    "reread",
    "scan",
    "list",
    "check",
    "pending",
    "finish",
    "end_first_copy",
    "new_done",
    "rewalk",
    "daily",
    "end",
]
"""What a run does next: ask about a deleted thread, walk a whole room's stored days, read a
marked day again, scan a room in order, list a parent's archived threads, check an owing
parent the inventory lacks, scan a found thread, set the schedule (`finish`), end the first
copy (`end_first_copy`, with every listed room's head in `heads`), close the pass
for new messages, read one day of the daily re-check, start the daily tick, or stop."""


@dataclass(frozen=True, slots=True)
class Listed:
    """A room with days of its own, as this run's inventory listed it."""

    key: RoomKey
    channel_id: str
    head: str | None
    """Its newest message as listed; None when it holds none."""


@dataclass(frozen=True, slots=True)
class RunView:
    """What a run knows that the store does not: its listing and what it skips."""

    rooms: Sequence[Listed]
    parents: frozenset[str]
    """The thread parents this run's inventory lists as readable."""
    skip: frozenset[str]
    """Channels refused in this run: not asked again before the next run."""
    held: frozenset[str]
    """Parents whose listing was refused or stuck in this run."""
    did_new: bool
    """The pass for new messages ran in this run."""
    scanned: frozenset[RoomKey] = frozenset()
    """Rooms scanned in this run: the pass for new messages does not scan one again, so a
    room whose listed head no read reaches (its newest message deleted) ends the pass."""
    short: frozenset[RoomKey] = frozenset()
    """Rooms the first copy's end found short of their listed head: scan them again."""
    first_copy_open: bool = False
    """The first copy's end found rooms this run may not scan again: not asked again."""


@dataclass(frozen=True, slots=True)
class Step:
    """The next step, with what it is about."""

    kind: StepKind
    mark: Mark | None = None
    room: RoomKey | None = None
    parent: ParentListing | None = None
    thread: PendingThread | None = None
    day: date | None = None
    update: WorkUpdate | None = None
    heads: Mapping[RoomKey, str | None] | None = None


_END = Step("end")
_NEW_DONE = Step("new_done")
#: Marks first, in this order: deleted threads, whole-room deletes, days, whole-room edits.
_MARK_ORDER: tuple[tuple[frozenset[MarkKind], StepKind], ...] = (
    (frozenset({"thread_gone"}), "thread_gone"),
    (frozenset({"room_delete"}), "walk"),
    (frozenset(DAY_KINDS), "reread"),
    (frozenset({"room_edit"}), "walk"),
)


def _scanned_head(work: Work, key: RoomKey) -> str | None:
    position = work.positions.get(key)
    return None if position is None else position.scanned_head


def _first_copy_scan(work: Work, run: RunView) -> RoomKey | None:
    """The first room by key the first copy still scans: recorded `scanning` or found short,
    not skipped, and not a found thread (its own step scans it)."""
    threads = {p.thread_id for p in work.pending}
    return next(
        (
            key
            for key, p in sorted(work.positions.items())
            if (p.state == "scanning" or key in run.short)
            and p.channel_id not in run.skip
            and p.channel_id not in threads
        ),
        None,
    )


def _marks(work: Work, run: RunView) -> Step | None:
    marks = [m for m in work.marks if m.channel_id not in run.skip]
    for kinds, kind in _MARK_ORDER:
        found = next((m for m in marks if m.kind in kinds), None)
        if found is not None:
            return Step(kind, mark=found)
    return None


def _changed(work: Work, run: RunView) -> list[Listed]:
    """Rooms not skipped nor scanned in this run whose listed head differs from their
    scanned one, by key."""
    return [
        r
        for r in sorted(run.rooms, key=lambda r: r.key)
        if r.channel_id not in run.skip
        and r.key not in run.scanned
        and r.head != _scanned_head(work, r.key)
    ]


def _listings(work: Work, run: RunView) -> Step | None:
    owing = [p for p in work.parents.values() if p.owes() and p.parent_id not in run.held]
    to_list = next((p for p in owing if p.parent_id in run.parents), None)
    if to_list is not None:
        return Step("list", parent=to_list)
    to_check = next((p for p in owing if p.parent_id not in run.parents), None)
    if to_check is not None:
        return Step("check", parent=to_check)
    pending = next((p for p in work.pending if p.thread_id not in run.skip), None)
    return None if pending is None else Step("pending", thread=pending)


def _schedule(work: Work, run: RunView, now: datetime) -> Step:
    src = work.source
    if src.new_due_at is not None and src.new_due_at <= now and not run.did_new:
        changed = _changed(work, run)
        return Step("scan", room=changed[0].key) if changed else _NEW_DONE
    if src.rewalk_room is not None:
        nxt = rewalk_next(work)
        if nxt is None:
            done = WorkUpdate(
                rewalk_due_at=now + REWALK_EVERY,
                rewalk_room=None,
                rewalk_day=None,
                rewalk_since=None,
            )
            return Step("finish", update=done)
        return Step("rewalk", room=nxt[0], day=nxt[1])
    if src.rewalk_due_at is not None and src.rewalk_due_at <= now:
        return Step("daily", day=now.date() - timedelta(days=REWALK_DAYS))
    return _END


def next_step(work: Work, run: RunView, now: datetime) -> Step:
    """The first step that holds, in the order of work; `now` is the schedule's clock."""
    marked = _marks(work, run)
    if marked is not None:
        return marked
    to_scan = _first_copy_scan(work, run) if work.source.first_copy else None
    if to_scan is not None:
        return Step("scan", room=to_scan)
    listed = _listings(work, run)
    if listed is not None:
        return listed
    if work.source.first_copy and not run.first_copy_open:
        heads = {r.key: r.head for r in run.rooms}
        update = WorkUpdate(new_due_at=now + NEW_EVERY, rewalk_due_at=now + REWALK_EVERY)
        return Step("end_first_copy", update=update, heads=heads)
    return _schedule(work, run, now)


def scan_again(
    owed: Sequence[RoomKey], work: Work, run: RunView, rescanned: Collection[RoomKey]
) -> frozenset[RoomKey]:
    """Of the rooms the first copy's end says keep it owed, those this run scans again: once a
    run each, and none it skipped. None left: the first copy stays owed until the next run."""
    return frozenset(
        k
        for k in owed
        if k not in rescanned
        and k in work.positions
        and work.positions[k].channel_id not in run.skip
    )


def held_end(run: RunView) -> bool:
    """Whether something was refused in this run: the run ends `held` if it is still owed."""
    return bool(run.skip or run.held)
