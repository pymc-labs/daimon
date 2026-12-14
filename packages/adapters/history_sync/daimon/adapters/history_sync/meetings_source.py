"""Copying a workspace's recorder meetings into the history store.

The recorder collections a Space holds are copied. A meeting copied in one that was then
withdrawn, or moved to a collection no Space holds, is removed. A collection no Space holds
any more is dropped from the store at once, without asking the recorder.

A meeting in no collection is a personal recording. It is copied only while `personal` is
set, under `PERSONAL` (a unit no Space holds, so it never shows in a room), with the people
the recorder says it is for: its uploader and those it is shared with, never its
participants (`Detail.uploader`, `Detail.shared`). A recording that names no uploader is
not kept; one whose uploader was erased is removed whole and never read again. The history
search shows it only in one of those people's own place, and only after the recorder opens
it to them live. With `personal` unset every copied recording is removed (`drop_personal`).
The worker's own sign-in lists what it lists: a recording it cannot list is never copied.

A meeting's notes and transcript are fetched only right after the recorder's listing showed
it in a collection a Space holds, in the same pass, and are stored under that collection.
Nothing is fetched by the collection it was stored in before, so a meeting made private or
moved out is never read again for its old audience. Each page the listing fetches, the
first page read ahead included, first applies every move and withdrawal it shows: a meeting
shown in another collection than the one it is stored under, or in none held, loses its old
copy before any read of that page, so a failed read or a spent budget never leaves it. The
read then stores a moved meeting under its new collection, or a later pass does.

Each pass:

1. Collections no Space holds are dropped (`left_out`), and the recorder's webhook
   deliveries waiting are taken (with no collection held they are all marked read, since
   none can be used), at most `DELIVERIES_PER_PASS` (which also forgets those
   done with, `meeting_changes`).
2. When a delivery names a meeting the listing under way has passed, and the budget leaves a
   page and a read for the listing after it, the listing's first page is read first, and a
   meeting of those deliveries it shows is read at once, with at most half the reads left
   (a new meeting is expected there; this is not checked against the recorder). The saved
   listing always moves on within the pass's budget.
3. The whole listing is read page by page. A pass reads at most `Budget.pages` pages and
   `Budget.reads` meetings, then the next one goes on from the first page not finished, kept
   in the state of the unit `meetings_unit("")`. A meeting shown in a held collection is read
   when it is not stored, is stored under another collection, has a delivery waiting, or
   was last read more than `RECHECK_AFTER` ago (at most `Budget.rechecks` of those a pass,
   so an edit the webhook never told of is still found). When the last page is read, each
   held collection removes the stored meetings the listing did not show (`sweep`) and is
   recorded as up to date, and the next pass starts a new listing. A Space that begins to
   hold a collection while a listing is under way starts the listing again.
4. Exactly the deliveries taken in step 2 whose meeting was dealt with are marked read: read,
   removed, kept out by an erasure, or not shown by a whole listing that began after the
   delivery came. A delivery that came after they were taken stays for the next pass.

The pass stops between calls when told to. The recorder's rate limit (on a renewal of the
sign-in as on any call) ends it at once; the time to wait is kept in the store whole, up to
a year (`recorder.RETRY_MOST_S`), and no call is made for the workspace before then, by this
worker or another. A
sign-in the recorder refused stops copying quietly and shows in `history_status` as needing
to be connected again, until it is.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Protocol, cast

import structlog
from daimon.adapters.history_sync.recorder import (
    PAGE_SIZE,
    Detail,
    NotFound,
    Page,
    RateLimited,
    ReconnectNeeded,
    RecorderError,
    RenewalBusy,
    Row,
    SignInMissing,
    SignInRefused,
)
from daimon.adapters.history_sync.store import PERSONAL, DropWhy, Meeting, Stored, meetings_unit

log = structlog.get_logger(__name__)

LISTING = meetings_unit("")
"""The unit that keeps where the listing under way is, and the recorder's marks."""
DELIVERIES_PER_PASS = 200
"""The most waiting webhook deliveries one pass takes."""
RECHECK_AFTER = timedelta(days=1)
"""A stored meeting is read again once this long has passed since it was last read."""
_POSITION = ("page", "started", "held")
_MARKS = ("wait_until", "sign_in")


class Api(Protocol):
    """What the pass asks the recorder (`recorder.Connection`)."""

    async def list_collections(self) -> dict[str, str]: ...

    async def list_meetings(self, page: int, size: int = PAGE_SIZE) -> Page: ...

    async def get_meeting(self, meeting_id: str) -> Detail: ...


class Store(Protocol):
    """What the pass asks the store (`store.Writer`, holding the meetings lock)."""

    async def stamp(self) -> int: ...

    async def cursors(self) -> dict[str, dict[str, Any]]: ...

    async def save_state(self, unit: str, state: Mapping[str, Any]) -> None: ...

    async def end_pass(
        self, unit: str, *, pass_stamp: int, complete: bool, started: datetime, note: str | None
    ) -> None: ...

    async def drop_unit(self, unit: str, *, why: DropWhy) -> int: ...

    async def rebuild(self) -> int: ...

    async def put_meeting(self, meeting: Meeting) -> bool: ...

    async def drop_meeting(self, meeting_id: str) -> bool: ...

    async def stored_meetings(self, meeting_ids: Sequence[str]) -> dict[str, Stored]: ...

    async def meeting_units(self) -> list[str]: ...

    async def listed(self, collection: str, meeting_ids: Sequence[str]) -> None: ...

    async def sweep(self, collection: str) -> int: ...

    async def drop_personal(self) -> int: ...

    async def put_collections(self, names: Mapping[str, str]) -> None: ...

    async def meeting_changes(self, limit: int) -> list[tuple[str, str, datetime]]: ...

    async def changes_read(self, deliveries: Sequence[str]) -> None: ...


@dataclass(slots=True)
class Budget:
    """What one pass may read from one workspace."""

    pages: int
    reads: int
    rechecks: int = 10
    """Of `reads`, how many may re-read a stored meeting only because it is due."""
    used_pages: int = 0
    used_reads: int = 0
    used_rechecks: int = 0
    kept: int = 0
    """Reads set aside for the saved listing while the first page is read ahead for waiting
    deliveries, so that the listing always moves on within the pass's budget."""

    def pages_left(self) -> bool:
        return self.used_pages < self.pages

    def reads_left(self) -> int:
        return max(self.reads - self.used_reads - self.kept, 0)

    def ahead(self) -> bool:
        """Whether the first page may be read ahead: only with a page and a read left over
        for the saved listing after it."""
        return self.pages - self.used_pages >= 2 and self.reads_left() >= 2

    def rechecks_left(self) -> bool:
        return self.used_rechecks < self.rechecks


@dataclass(slots=True)
class Result:
    pages: int = 0
    read: int = 0
    put: int = 0
    rechecked: int = 0
    dropped: int = 0
    """Meetings removed: gone at the recorder, moved out of every held collection, or
    withdrawn to private."""
    swept: int = 0
    units_dropped: int = 0
    deliveries: int = 0
    """Webhook deliveries marked read."""
    complete: bool = False
    """The whole listing was read to its end in this pass."""
    stopped: bool = False
    failed: str | None = None
    retry_after: float | None = None
    """Set with `failed == "rate_limited"`: seconds to make no call for the workspace."""
    waiting_until: datetime | None = None
    """Set when the pass made no call because the recorder asked to wait until then."""
    idle: bool = False
    """With no collection held: the pass found nothing of the meetings copy to remove, no
    listing under way and no delivery waiting, so another pass with none held has nothing
    to do."""

    def changed(self) -> bool:
        return bool(self.put or self.dropped or self.swept or self.units_dropped)


class _Halt(Exception):
    """The pass ends here, for a reason already in the result."""


@dataclass(slots=True)
class _State:
    """The state kept in the unit `LISTING`: where the listing is, and the recorder's
    marks (`wait_until`, `sign_in`), saved together."""

    writer: Store
    position: dict[str, Any]
    marks: dict[str, Any]

    @classmethod
    async def load(cls, writer: Store) -> _State:
        state = (await writer.cursors()).get(LISTING) or {}
        return cls(
            writer,
            {k: state[k] for k in _POSITION if k in state},
            {k: state[k] for k in _MARKS if k in state},
        )

    async def save(self) -> None:
        await self.writer.save_state(LISTING, {**self.position, **self.marks})

    def wait_until(self) -> datetime | None:
        said = self.marks.get("wait_until")
        try:
            return datetime.fromisoformat(said) if isinstance(said, str) else None
        except ValueError:
            return None

    def waiting(self, now: datetime) -> datetime | None:
        """When the wait the recorder asked for ends, while it lasts; else None."""
        until = self.wait_until()
        return until if until is not None and now < until else None

    async def asked_to_wait(self, seconds: float, now: datetime) -> None:
        """Keep the wait the recorder asked for, never shortening one kept before."""
        until = now + timedelta(seconds=seconds)
        earlier = self.wait_until()
        self.marks["wait_until"] = max(until, earlier or until).isoformat()
        await self.save()


async def recorder_waiting(writer: Store, clock: Callable[[], datetime]) -> datetime | None:
    """When the wait the recorder asked the workspace for ends, while it lasts: the copy
    worker sends it nothing before then, neither the meetings copy's calls nor the
    keep-alive's renewals of people's sign-ins. The history tools' live check neither reads
    nor keeps this wait: a wait asked of it fails that check, nothing more."""
    return (await _State.load(writer)).waiting(clock())


async def recorder_asked_to_wait(
    writer: Store, seconds: float, clock: Callable[[], datetime]
) -> None:
    """Keep the wait the recorder asked for (`RateLimited.retry_after`) for every later call
    to it from the workspace's copy worker (`recorder_waiting`)."""
    await (await _State.load(writer)).asked_to_wait(seconds, clock())


@dataclass(slots=True)
class _Pending:
    """The webhook deliveries this pass took, and those dealt with."""

    by_meeting: dict[str, list[tuple[str, datetime]]] = field(
        default_factory=dict[str, list[tuple[str, datetime]]]
    )
    done: list[str] = field(default_factory=list[str])

    def __contains__(self, meeting_id: object) -> bool:
        return meeting_id in self.by_meeting

    def handled(self, meeting_id: str) -> None:
        for delivery, _ in self.by_meeting.pop(meeting_id, ()):
            self.done.append(delivery)

    def before(self, started: datetime) -> None:
        """A whole listing that began at `started` ended: a delivery that came before it
        and whose meeting it never showed is about a meeting no longer there."""
        for meeting_id, taken in list(self.by_meeting.items()):
            if all(at < started for _, at in taken):
                self.handled(meeting_id)


async def copy_meetings(
    writer: Store,
    recorder: Api | None,
    held: frozenset[str],
    *,
    budget: Budget,
    stop: asyncio.Event,
    clock: Callable[[], datetime],
    personal: bool = False,
) -> Result:
    """One bounded pass for one workspace; never raises for the recorder's failures.
    `personal`: the recordings in no collection are copied too."""
    result = Result()
    state = await _State.load(writer)
    pending = _Pending()
    held = held - {PERSONAL}
    copied = held | {PERSONAL} if personal else held
    try:
        await _drop_left_out(writer, held, result)
        if not personal:
            result.dropped += await writer.drop_personal()
        for delivery, meeting_id, at in await writer.meeting_changes(DELIVERIES_PER_PASS):
            pending.by_meeting.setdefault(meeting_id, []).append((delivery, at))
        if not copied:
            # Nothing is copied: a waiting delivery can never be used, so it is read now
            # and forgotten a day later.
            result.idle = not (
                result.units_dropped or result.dropped or pending.by_meeting or state.position
            )
            for meeting_id in list(pending.by_meeting):
                pending.handled(meeting_id)
            if state.position:
                state.position = {}
                await state.save()
            return result
        waiting = state.waiting(clock())
        if waiting is not None:
            result.waiting_until = waiting
            return result
        if recorder is None:
            return result
        await _listing(writer, recorder, copied, budget, stop, clock, result, state, pending)
    except _Halt:
        pass
    except RateLimited as err:
        result.failed, result.retry_after = "rate_limited", err.retry_after
        await state.asked_to_wait(err.retry_after, clock())
    except ReconnectNeeded:
        result.failed = "sign_in"
        await _sign_in(writer, held, clock, state, needed=True)
    except SignInMissing:
        result.failed = "no_sign_in"
    except SignInRefused:
        result.failed = "sign_in_refused"
    except RenewalBusy:
        result.failed = "busy"
    except RecorderError:
        result.failed = "recorder_failed"
    finally:
        if pending.done:
            await writer.changes_read(pending.done)
            result.deliveries = len(pending.done)
        if result.changed():
            await writer.rebuild()
    if result.failed is None and result.pages and state.marks.get("sign_in"):
        await _sign_in(writer, held, clock, state, needed=False)
    return result


async def _sign_in(
    writer: Store,
    held: frozenset[str],
    clock: Callable[[], datetime],
    state: _State,
    *,
    needed: bool,
) -> None:
    """Show on each held collection that the recorder's sign-in needs connecting again, or
    that it works again."""
    for collection in sorted(held):
        await writer.end_pass(
            meetings_unit(collection),
            pass_stamp=await writer.stamp(),
            complete=False,
            started=clock(),
            note="sign_in" if needed else None,
        )
    if needed:
        state.marks["sign_in"] = True
    else:
        state.marks.pop("sign_in", None)
    await state.save()


async def _drop_left_out(writer: Store, held: frozenset[str], result: Result) -> None:
    keep = {meetings_unit(c) for c in held}
    for unit in await writer.meeting_units():
        if unit != LISTING and unit not in keep:
            await writer.drop_unit(unit, why="left_out")
            result.units_dropped += 1


def _check(stop: asyncio.Event, result: Result) -> None:
    if stop.is_set():
        result.stopped = True
        raise _Halt


async def _read(
    writer: Store,
    recorder: Api,
    meeting_id: str,
    collection: str,
    row_at: datetime | None,
    clock: Callable[[], datetime],
    budget: Budget,
    result: Result,
) -> None:
    """Read one meeting the listing just showed in `collection`, and store it there; remove
    it when the recorder no longer has it, or when it is a personal recording that names no
    uploader."""
    budget.used_reads += 1
    result.read += 1
    try:
        found: Detail = await recorder.get_meeting(meeting_id)
    except NotFound:
        if await writer.drop_meeting(meeting_id):
            result.dropped += 1
        return
    personal = collection == PERSONAL
    if personal and not found.uploader:
        if await writer.drop_meeting(meeting_id):
            result.dropped += 1
        return
    if await writer.put_meeting(
        Meeting(
            meeting_id,
            collection,
            found.title,
            found.at or row_at or clock(),
            found.people,
            found.lines,
            (found.uploader or "") if personal else "",
            found.shared if personal else (),
        )
    ):
        result.put += 1


async def _listing(
    writer: Store,
    recorder: Api,
    held: frozenset[str],
    budget: Budget,
    stop: asyncio.Event,
    clock: Callable[[], datetime],
    result: Result,
    state: _State,
    pending: _Pending,
) -> None:
    page, started, resumed = _resume(state.position, held, clock)
    if not resumed:
        _check(stop, result)
        await writer.put_collections(await recorder.list_collections())
    if pending.by_meeting and page > 1 and budget.ahead():
        _check(stop, result)
        first = await recorder.list_meetings(1, PAGE_SIZE)
        budget.used_pages += 1
        result.pages += 1
        budget.kept = (budget.reads_left() + 1) // 2
        try:
            await _page(
                writer, recorder, first, held, budget, stop, clock, result, pending, head=True
            )
        finally:
            budget.kept = 0
    while True:
        _check(stop, result)
        if not budget.pages_left() or budget.reads_left() == 0:
            await _keep(state, page, started, held)
            return
        listing = await recorder.list_meetings(page, PAGE_SIZE)
        budget.used_pages += 1
        result.pages += 1
        if not await _page(writer, recorder, listing, held, budget, stop, clock, result, pending):
            await _keep(state, page, started, held)
            return
        if listing.last or not listing.rows:
            break
        page += 1
        await _keep(state, page, started, held)
    for collection in sorted(held):
        result.swept += await writer.sweep(collection)
        if collection == PERSONAL:
            continue  # its unit is the listing's: its state is not a collection's pass
        await writer.end_pass(
            meetings_unit(collection),
            pass_stamp=await writer.stamp(),
            complete=True,
            started=started,
            note=None,
        )
    state.marks.pop("sign_in", None)
    state.position = {}
    await state.save()
    pending.before(started)
    result.complete = True


def _resume(
    state: Mapping[str, Any], held: frozenset[str], clock: Callable[[], datetime]
) -> tuple[int, datetime, bool]:
    """Where the listing goes on: its next page, when it started and that it is under way;
    a new listing at page 1 when none is, or when a collection was added to what is held
    since it began."""
    page, began, earlier = state.get("page"), state.get("started"), state.get("held")
    if isinstance(page, int) and page >= 1 and isinstance(began, str):
        try:
            when = datetime.fromisoformat(began)
        except ValueError:
            when = None
        if (
            when is not None
            and isinstance(earlier, list)
            and held <= set(map(str, cast("list[Any]", earlier)))
        ):
            return page, when, True
    return 1, clock(), False


async def _keep(state: _State, page: int, started: datetime, held: frozenset[str]) -> None:
    state.position = {"page": page, "started": started.isoformat(), "held": sorted(held)}
    await state.save()


def _where(row: Row) -> str | None:
    """What a listed meeting is kept under: its collection, or `PERSONAL` for a recording
    in none (copied only when `PERSONAL` is among those held for the pass); None for a row
    that names an empty collection."""
    if row.collection is None:
        return PERSONAL
    return row.collection or None


def _due(known: Stored, now: datetime) -> bool:
    return known.read_at is None or now - known.read_at >= RECHECK_AFTER


async def _page(
    writer: Store,
    recorder: Api,
    listing: Page,
    held: frozenset[str],
    budget: Budget,
    stop: asyncio.Event,
    clock: Callable[[], datetime],
    result: Result,
    pending: _Pending,
    *,
    head: bool = False,
) -> bool:
    """One page of the listing; False when the page was not finished (a bound was hit).
    `head`: the first page read ahead of the listing for waiting deliveries, of which only
    their meetings are read, and which counts for no sweep.

    Every move and withdrawal the validated page shows is applied first, for every row,
    before any read: a read that fails, a budget that ends or a stop never leaves a moved
    or withdrawn meeting's old copy searchable."""
    rows = list(listing.rows)
    stored = await writer.stored_meetings([r.id for r in rows])
    if not head:
        shown: dict[str, list[str]] = {}
        for row in rows:
            where = _where(row)
            if where is not None and where in held:
                shown.setdefault(where, []).append(row.id)
        for collection, ids in shown.items():
            await writer.listed(collection, ids)
    reads: list[tuple[Row, Stored | None]] = []
    for row in rows:
        known = stored.get(row.id)
        if known is not None and known.erased:
            pending.handled(row.id)  # kept out by an erasure: never read again
            continue
        where = _where(row)
        if where is None or where not in held:
            # A collection not copied, or a personal recording while those are not: never
            # read.
            if known is not None and await writer.drop_meeting(row.id):
                result.dropped += 1
            pending.handled(row.id)
            continue
        if known is not None and known.collection != where:
            # Moved to another held collection: the old audience loses it now; the read
            # below stores it under the new one, or a later pass does.
            if await writer.drop_meeting(row.id):
                result.dropped += 1
            known = None
        if not head or row.id in pending:
            reads.append((row, known))
    for row, known in reads:
        collection = cast("str", _where(row))
        recheck = known is not None and row.id not in pending
        if known is not None and recheck and not (_due(known, clock()) and budget.rechecks_left()):
            continue
        if budget.reads_left() == 0:
            return False
        _check(stop, result)
        await _read(writer, recorder, row.id, collection, row.created, clock, budget, result)
        if recheck:
            budget.used_rechecks += 1
            result.rechecked += 1
        pending.handled(row.id)
    return True
