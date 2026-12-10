"""The writes of a run's outcomes: each in its own fenced transaction, which stamps the unit
it ends (`daimon.data.copy.lease`).

A day's write, and every physical delete of a stored day, is `days`'s, in the fenced
transaction a method here opens. The rest is what a run learns and where it got to: the
server's inventory and its no-access answers, the marks a read settles and a whole room's walk,
the thread parents' listings and the threads they find, Discord's refusals, and the start and
end of each pass.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from datetime import date, datetime
from typing import Literal

from daimon.core.data_store.query import all_rows, first_row
from daimon.core.directory import NO_DAY, ROOM_KINDS, MarkKind
from daimon.core.ids import RoomKey
from daimon.data.copy import review
from daimon.data.copy.days import Refusal, forget_room, mark_refused, write_day
from daimon.data.copy.lease import Leased
from daimon.data.copy.next_work import NEW_OWED
from daimon.data.copy.review import SETTLE, ReviewDay
from daimon.data.copy.state import (
    NEW_EVERY,
    NEW_START,
    REWALK_EVERY,
    REWALK_START,
    CannotReadReason,
    DayWrite,
    HeldReason,
    Lease,
    Mark,
    PendingThread,
)
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text

_CONSUME = (
    "DELETE FROM data.day_marks WHERE source_id = :s AND channel_id = :c "
    "AND (CAST(:d AS date) IS NULL OR day = CAST(:d AS date)) AND kind = ANY(:k) "
    "AND kind <> 'review' AND seq < :q"
)
#: Every room an inventory lists is recorded, `scanning`, unless it has a row: the source is
#: still copying until it is copied.
_ROOM_ROWS = (
    "INSERT INTO data.copy_positions (source_id, tenant_id, room_key, channel_id) "
    "SELECT :s, :t, k, c FROM unnest(CAST(:k AS text[]), CAST(:c AS text[])) AS r(k, c) "
    "ON CONFLICT (source_id, room_key) DO NOTHING"
)
#: Each room's newest message as the run's inventory lists it ('' when it lists the room with
#: none, NULL when it does not list the room), so the database finds the rooms a pass for new
#: messages owes.
_LISTED_HEADS = (
    "UPDATE data.copy_positions c SET listed_head = l.h FROM (SELECT c2.room_key, "
    "CASE WHEN f.k IS NOT NULL THEN coalesce(f.h, '') END AS h FROM "
    "data.copy_positions c2 LEFT JOIN unnest(CAST(:k AS text[]), CAST(:h AS text[])) "
    "AS f(k, h) ON f.k = c2.room_key WHERE c2.source_id = :s) l "
    "WHERE c.source_id = :s AND c.room_key = l.room_key AND c.listed_head IS DISTINCT FROM l.h"
)
#: The first inventory's schedule: the pass for new messages is due now and the re-check in a
#: day, the sweep of older days with it, and the copy's first list is every room recorded so
#: far. A due time also says the source has had an inventory (`data.still_copying`).
_SCHEDULE_FIRST = (
    "UPDATE data.source_work SET new_due_at = coalesce(new_due_at, :now), "
    "rewalk_due_at = coalesce(rewalk_due_at, :later), "
    "sweep_due_at = coalesce(sweep_due_at, :later), copy_born = CASE WHEN copy_born = 0 "
    "THEN nextval('data.change_seq') ELSE copy_born END WHERE source_id = :s"
)
#: Only a change into `cannot_read` is unconfirmed: a room already `cannot_read` that is refused
#: again keeps what it was.
_CANNOT_READ = (
    "INSERT INTO data.copy_positions (source_id, tenant_id, room_key, channel_id, state, "
    "reason, unconfirmed) VALUES (:s, :t, :k, :c, 'cannot_read', :r, true) "
    "ON CONFLICT (source_id, room_key) DO UPDATE SET state = 'cannot_read', "
    "reason = excluded.reason, unconfirmed = data.copy_positions.unconfirmed "
    "OR data.copy_positions.state <> 'cannot_read'"
)
_CONFIRM = "UPDATE data.copy_positions SET unconfirmed = false WHERE source_id = :s AND unconfirmed"
_REVERT = (
    "UPDATE data.copy_positions SET state = 'scanning', reason = NULL, unconfirmed = false "
    "WHERE source_id = :s AND unconfirmed"
)
_SERVER_SEEN = (
    "UPDATE data.source_work SET server_cannot_read = NULL, server_channels = :n, "
    "all_excluded = :x WHERE source_id = :s"
)
_SERVER_CANNOT_READ = "UPDATE data.source_work SET server_cannot_read = :r WHERE source_id = :s"
_WALK_RESTART = (
    "UPDATE data.day_marks SET walk_seq = nextval('data.change_seq'), walked_through = NULL "
    "WHERE source_id = :s AND channel_id = :c AND kind = :k AND day = :n"
)
_WALK_END = (
    "DELETE FROM data.day_marks WHERE source_id = :s AND channel_id = :c AND day = :n "
    "AND kind = ANY(:k) AND kind <> 'review' AND seq < :q RETURNING kind"
)
#: Whether a room under the channel (a forum's post, a channel's thread) holds a stored day:
#: the channel's whole-room mark hides it (`data.room_state`), and a walk does not read it.
_UNDER = (
    "SELECT 1 AS one FROM data.copy_positions c JOIN data.records r "
    "ON r.source_id = c.source_id AND r.payload->>'channel' = c.channel_id "
    "WHERE c.source_id = :s AND c.parent_channel = :c LIMIT 1"
)
_REFUSED_PENDING = (
    "UPDATE data.pending_threads SET refused_at = now() WHERE source_id = :s AND thread_id = :i"
)
#: A thread to read again, with no head: a row a listing wrote keeps its own.
_KEEP_PENDING = (
    "INSERT INTO data.pending_threads (source_id, tenant_id, thread_id, parent_id, name) "
    "VALUES (:s, :t, :i, :p, :n) ON CONFLICT (source_id, thread_id) DO NOTHING"
)
_PARENT_ROWS = (
    "INSERT INTO data.parent_listings (source_id, tenant_id, parent_id, name) "
    "SELECT :s, :t, i, n FROM unnest(CAST(:i AS text[]), CAST(:n AS text[])) AS p(i, n) "
    "ON CONFLICT (source_id, parent_id) DO UPDATE SET name = excluded.name "
    "WHERE data.parent_listings.name <> excluded.name"
)
_ALL_DUE = "UPDATE data.parent_listings SET due = true WHERE source_id = :s"
_REWALK_ON = (
    "UPDATE data.source_work SET rewalk_room = :k, rewalk_day = NULL, rewalk_since = :since, "
    "rewalk_born = nextval('data.change_seq') WHERE source_id = :s"
)
_REWALK_OFF = (
    "UPDATE data.source_work SET rewalk_due_at = :due, rewalk_room = NULL, rewalk_day = NULL, "
    "rewalk_since = NULL, rewalk_born = NULL WHERE source_id = :s"
)
_SWEEP_ON = (
    "UPDATE data.source_work SET sweep_upto = :u, sweep_room = NULL, sweep_day = NULL, "
    "sweep_born = nextval('data.change_seq') WHERE source_id = :s"
)
_SWEEP_OFF = (
    "UPDATE data.source_work SET sweep_due_at = :due, sweep_room = NULL, sweep_day = NULL, "
    "sweep_upto = NULL, sweep_born = NULL, sweep_tick = 0 WHERE source_id = :s"
)
_LISTED = (
    "UPDATE data.parent_listings SET full_listed = true, listed_through = :m, due = false, "
    "held_reason = NULL, held_since = NULL, access = NULL, list_before = NULL, "
    "list_started = NULL WHERE source_id = :s AND parent_id = :p"
)
_LIST_SLICE = (
    "UPDATE data.parent_listings SET list_before = :b, list_started = :st, held_reason = NULL, "
    "held_since = NULL, access = NULL WHERE source_id = :s AND parent_id = :p"
)
_HOLD_PARENT = (
    "UPDATE data.parent_listings SET held_reason = :r, held_since = coalesce(held_since, now()), "
    "access = coalesce(CAST(:a AS text), access) WHERE source_id = :s AND parent_id = :p"
)
_ADD_PENDING = (
    "INSERT INTO data.pending_threads (source_id, tenant_id, thread_id, parent_id, name, "
    "archived_at, head) SELECT :s, :t, i, p, n, a, h FROM unnest(CAST(:i AS text[]), "
    "CAST(:p AS text[]), CAST(:n AS text[]), CAST(:a AS timestamptz[]), CAST(:h AS text[])) "
    "AS f(i, p, n, a, h) ON CONFLICT (source_id, thread_id) DO UPDATE SET "
    "head = excluded.head, archived_at = excluded.archived_at, name = excluded.name"
)
_COPY_PASS = (
    "UPDATE data.source_work SET copy_born = nextval('data.change_seq'), copy_item = NULL "
    "WHERE source_id = :s"
)
_NEW_NUMBER = (
    "UPDATE data.source_work SET new_pass = new_pass + 1 WHERE source_id = :s RETURNING new_pass"
)
_NEW_COHORT = (
    "UPDATE data.copy_positions c SET new_pass = :p WHERE c.source_id = :s "
    f"AND c.channel_id <> ALL(CAST(:skip AS text[])) AND {NEW_OWED}"
)
_NEW_START = "UPDATE data.source_work SET new_room = :r WHERE source_id = :s"
_NEW_DONE = "UPDATE data.source_work SET new_room = NULL, new_due_at = :due WHERE source_id = :s"


class _Row(BaseModel):
    model_config = ConfigDict(frozen=True)


class _One(_Row):
    one: int


class _Number(_Row):
    new_pass: int


class _Kind(_Row):
    kind: MarkKind


class Outcomes(Leased):
    """The store's writes of a run's outcomes, each fenced."""

    async def commit_day(self, lease: Lease, write: DayWrite) -> None:
        """One day, in one fenced transaction (`days.write_day`), stamped unless more of its
        unit follows (`DayWrite.intermediate`). Refused twice by a deadlock, its debt is the
        day's mark."""
        exempt = "a resumed day read again, more of its unit to come"

        async def body() -> None:
            async with self._fenced(lease, exempt=exempt if write.intermediate else None) as tx:
                await write_day(tx.conn, lease, write, at=self._at())
                if not write.intermediate:
                    await self._stamp(tx, lease)

        own = Refusal(write.channel_id, write.day, "edit", write.read_seq)
        await self._retried(lease, body, write.channel_id, own)

    async def consume(
        self,
        lease: Lease,
        channel_id: str,
        day: date | None,
        seq: int,
        kinds: frozenset[MarkKind],
    ) -> None:
        """The marks of `kinds` older than `seq`, for the day (every day when None): their
        read succeeded."""
        args = {"s": lease.source, "c": channel_id, "d": day, "k": sorted(kinds), "q": seq}

        async def body() -> None:
            async with self._fenced(lease) as tx:
                await tx.conn.execute(text(_CONSUME), args)
                await self._stamp(tx, lease)

        await self._retried(lease, body, channel_id, None)

    async def walk_restart(self, lease: Lease, mark: Mark) -> None:
        """A whole room's walk starts: a new number, from the first stored day."""
        args = {"s": lease.source, "c": mark.channel_id, "k": mark.kind, "n": NO_DAY}
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_WALK_RESTART), args)
            await self._stamp(tx, lease)

    async def walk_end(
        self, lease: Lease, mark: Mark, *, there: bool = False
    ) -> Literal["ended", "again", "ask"]:
        """A walk that has read every stored day of its room: the room's marks older than its
        number go (a delete walk answers an edit mark too), `ended`; or the mark is newer than
        the walk, which starts again from the first day, `again`.

        A whole-room delete also hides the rooms under its room, whose days the walk does not
        read, so it goes only with them: while one holds a stored day, nothing is written and
        the answer is `ask`. The runner then asks the provider for the room: gone, the room is
        deleted with them (`delete_room`); refused, the mark keeps its refusal; there (`there`,
        asked after the walk began), the walk ends."""
        if mark.walk_seq is None:
            raise ValueError("a walk ends only once it has started")
        args = {"s": lease.source, "c": mark.channel_id, "n": NO_DAY}
        if mark.kind == "room_delete" and not there:
            async with self._begin(lease.tenant) as conn:
                if await first_row(conn, _One, _UNDER, args) is not None:
                    return "ask"
        kinds = list(ROOM_KINDS) if mark.kind == "room_delete" else ["room_edit"]
        walked = {**args, "k": kinds, "q": mark.walk_seq}

        async def body() -> Literal["ended", "again"]:
            async with self._fenced(lease) as tx:
                gone = await all_rows(tx.conn, _Kind, _WALK_END, walked)
                cleared = mark.kind in {g.kind for g in gone}
                if not cleared:
                    await tx.conn.execute(text(_WALK_RESTART), {**args, "k": mark.kind})
                await self._stamp(tx, lease)
            return "ended" if cleared else "again"

        return await self._retried(lease, body, mark.channel_id, None)

    async def delete_room(
        self, lease: Lease, channel_id: str, room: RoomKey, *, before: int, seq: int | None = None
    ) -> int:
        """Discord said the room is gone (10003), answering a request made after change number
        `before`: `forget_room`, fenced (`seq`: only marks older than it go), its days held for
        review. Returns the room's stored days. Refused twice by a deadlock, its debt is the
        room's whole deletion, a `room_delete` mark older than `before`, which hides the room
        until it is read again."""

        async def body() -> int:
            async with self._fenced(lease) as tx:
                days = await forget_room(
                    tx.conn, lease.tenant, lease.source, channel_id, room, seq=seq
                )
                await self._stamp(tx, lease)
            return len(days)

        own = Refusal(channel_id, NO_DAY, "room_delete", before)
        return await self._retried(lease, body, channel_id, own)

    async def review_gone(self, lease: Lease, day: ReviewDay) -> None:
        """An approved held day read again, and Discord still does not show it: its approval
        is confirmed for this lease, and the same write removes it with what else may go
        (`review.settle`), so a run that ends after the read loses no confirmation. Refused
        twice by a deadlock, the day stays held and approved, and the run skips its room."""

        async def body() -> None:
            async with self._fenced(lease) as tx:
                await review.confirm(tx.conn, lease.source, day, lease.epoch)
                await review.settle(tx.conn, lease.tenant, lease.source, lease.epoch)
                await self._stamp(tx, lease)

        await self._retried(lease, body, day.channel_id, None)

    async def review_refused(self, lease: Lease, day: ReviewDay) -> None:
        """Discord refused the read of an approved held day: its `review` mark counts the
        refusal (`review.read_refused`)."""
        async with self._fenced(lease) as tx:
            await review.read_refused(tx.conn, lease.source, day, self._at())
            await self._stamp(tx, lease)

    async def review_settle(self, lease: Lease) -> int:
        """A batch of the held days that may go now (`review.settle`), in one fenced write:
        the work row FOR UPDATE, then one statement that decides and removes. Refused twice by
        a deadlock, every day stays held and approved, and the run asks no more of them
        (`SETTLE`). Returns the days removed."""

        async def body() -> int:
            async with self._fenced(lease) as tx:
                removed = await review.settle(tx.conn, lease.tenant, lease.source, lease.epoch)
                await self._stamp(tx, lease)
            return removed

        return await self._retried(lease, body, SETTLE, None)

    async def inventory(
        self,
        lease: Lease,
        rooms: Mapping[RoomKey, str],
        channels: int,
        heads: Mapping[RoomKey, str | None],
        *,
        all_excluded: bool,
    ) -> None:
        """Discord answered the run's server-wide questions and listed `rooms` (key to channel
        id) of the `channels` that hold messages in the server's whole channel list, readable or
        not, less those left out (`all_excluded`: the operator left out every channel the copy
        reads, so the copy is empty by choice): the source's stop (`cannot_read_server`) is
        lifted, every unconfirmed no-access answer is the room's own, and each room is
        recorded, `scanning`, unless it has a row, with its newest message as listed (`heads`,
        None when it holds none). A room is no longer owed only by its scan reaching its newest
        message, Discord's no-access answer, Discord saying it is gone (`delete_room`) or an
        operator leaving it out: never by missing from a listing. With `channels` above 0 and
        no room `scanned`, nothing is published (`CopyDebt.tla`, NoneRead). The first sets
        the schedule (`_SCHEDULE_FIRST`)."""
        keys = sorted(rooms)
        args = {"s": lease.source, "t": lease.tenant, "k": keys, "c": [rooms[k] for k in keys]}
        listed = sorted(heads)
        now = await self.clock()
        async with self._fenced(lease, exempt="the run's start") as tx:
            seen = {"s": lease.source, "n": channels, "x": all_excluded}
            await tx.conn.execute(text(_SERVER_SEEN), seen)
            await tx.conn.execute(text(_CONFIRM), {"s": lease.source})
            await tx.conn.execute(text(_ROOM_ROWS), args)
            at = {"s": lease.source, "k": listed, "h": [heads[k] for k in listed]}
            await tx.conn.execute(text(_LISTED_HEADS), at)
            first = {"s": lease.source, "now": now, "later": now + REWALK_EVERY}
            await tx.conn.execute(text(_SCHEDULE_FIRST), first)

    async def cannot_read_server(self, lease: Lease, reason: CannotReadReason) -> None:
        """Discord refused the bot a server-wide question (the channel list, its own member or
        roles) for want of access: the source is stopped, and every room or thread whose
        no-access answer is unconfirmed is `scanning` again, since the bot may have lost the
        server before that answer. Nothing is discharged and nothing published until
        `inventory` records an answer (`CopyDebt.tla`, Stop)."""
        async with self._fenced(lease, exempt="the source stops: the run ends") as tx:
            await tx.conn.execute(text(_SERVER_CANNOT_READ), {"s": lease.source, "r": reason})
            await tx.conn.execute(text(_REVERT), {"s": lease.source})

    async def cannot_read(
        self,
        lease: Lease,
        channel_id: str,
        room: RoomKey,
        reason: CannotReadReason,
        *,
        again: PendingThread | None = None,
    ) -> None:
        """Discord said the bot has no access to the room (or thread): it is `cannot_read`, with
        why, and gets a whole-room mark, refused, so every stored day of it stays hidden. Its
        marks and its pending row then wait for it, and it keeps the first copy owed no longer.
        Until a server-wide question is answered the answer is unconfirmed, and owed. The pass
        for new messages reads the room again, and a run its pending thread; once a scan
        reaches the newest message it is `scanned` and its marks are read. `again`, a thread
        the daily re-check found it cannot read, gets its pending row unless it has one, so a
        run reads it again (`CopyDebt.tla`, the re-check's no-access answer). The whole-room
        mark is the one refusal written whatever its number: it must hide the room."""
        args = {"s": lease.source, "t": lease.tenant, "k": room, "c": channel_id, "r": reason}
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_CANNOT_READ), args)
            hide = Refusal(channel_id, NO_DAY, "room_edit", None)
            await mark_refused(tx.conn, lease, hide, at=self._at())
            if again is not None:
                found = {"s": lease.source, "t": lease.tenant, "i": again.thread_id}
                await tx.conn.execute(
                    text(_KEEP_PENDING), {**found, "p": again.parent_id, "n": again.name}
                )
            await self._stamp(tx, lease)

    async def parent_rows(self, lease: Lease, parents: Mapping[str, str]) -> None:
        """Each thread parent (id to name) gets its listing row, owing a full listing, unless
        it has one; a renamed one takes its new name."""
        if not parents:
            return
        ids = sorted(parents)
        args = {"s": lease.source, "t": lease.tenant, "i": ids, "n": [parents[i] for i in ids]}
        async with self._fenced(lease, exempt="the run's start") as tx:
            await tx.conn.execute(text(_PARENT_ROWS), args)

    async def start_daily(self, lease: Lease, rewalk_since: date) -> None:
        """The daily tick, in one write: every parent's listing is due and the re-check
        starts from `rewalk_since`, over the rooms recorded by now."""
        args = {"s": lease.source, "k": REWALK_START, "since": rewalk_since}
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_ALL_DUE), args)
            await tx.conn.execute(text(_REWALK_ON), args)
            await self._stamp(tx, lease)

    async def daily_done(self, lease: Lease, due: datetime) -> None:
        """The re-check has read every room and day of its window: the next is due at `due`."""
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_REWALK_OFF), {"s": lease.source, "due": due})
            await self._stamp(tx, lease)

    async def sweep_start(self, lease: Lease, upto: date) -> None:
        """The sweep's pass starts, over the days up to `upto` of the rooms recorded by now."""
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_SWEEP_ON), {"s": lease.source, "u": upto})
            await self._stamp(tx, lease)

    async def sweep_done(self, lease: Lease, due: datetime) -> None:
        """The sweep has read every day of its pass: it rests until `due`."""
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_SWEEP_OFF), {"s": lease.source, "due": due})
            await self._stamp(tx, lease)

    async def listed(self, lease: Lease, parent_id: str, started: datetime) -> None:
        """A complete listing of one parent: listed through `started` (the database's clock
        before its first request), its debt cleared."""
        args = {"s": lease.source, "p": parent_id, "m": started}
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_LISTED), args)
            await self._stamp(tx, lease)

    async def list_slice(
        self, lease: Lease, parent_id: str, before: datetime, started: datetime
    ) -> None:
        """A slice of a parent's listing is read and its threads written: the next slice asks
        for threads archived before `before`; `started` is the database's clock before the
        listing's first request, kept to the write that completes it. Discord answered, so
        a hold an earlier slice left (`hold_parent`) is over."""
        args = {"s": lease.source, "p": parent_id, "b": before, "st": started}
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_LIST_SLICE), args)
            await self._stamp(tx, lease)

    async def hold_parent(
        self,
        lease: Lease,
        parent_id: str,
        reason: HeldReason,
        *,
        no_access: CannotReadReason | None = None,
    ) -> None:
        """A parent's listing is still owed, and why; when it was first held stays. With
        `no_access` Discord said the bot cannot read the parent itself (a forum has no days
        to scan, so this is its own access fact): its posts are hidden until a complete
        listing (`listed`) clears it, and no other answer does: a later failure of any kind
        holds the listing and keeps the fact."""
        args = {"s": lease.source, "p": parent_id, "r": reason, "a": no_access}
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_HOLD_PARENT), args)
            await self._stamp(tx, lease)

    async def add_pending(self, lease: Lease, threads: Sequence[PendingThread]) -> None:
        """Threads a listing found, each with the head it saw, before the parent's row moves."""
        if not threads:
            return
        args = {
            "s": lease.source,
            "t": lease.tenant,
            "i": [p.thread_id for p in threads],
            "p": [p.parent_id for p in threads],
            "n": [p.name for p in threads],
            "a": [p.archived_at for p in threads],
            "h": [p.head for p in threads],
        }
        async with self._fenced(lease, exempt="found threads, before the outcome") as tx:
            await tx.conn.execute(text(_ADD_PENDING), args)

    async def refused_mark(
        self, lease: Lease, channel_id: str, day: date, kind: MarkKind, *, before: int
    ) -> None:
        """A read Discord refused: the mark of what it was to read, with when and one more
        refusal while it is older than `before`, the number taken before the read."""
        async with self._fenced(lease) as tx:
            await mark_refused(
                tx.conn, lease, Refusal(channel_id, day, kind, before), at=self._at()
            )
            await self._stamp(tx, lease)

    async def refused_pending(self, lease: Lease, thread_id: str) -> None:
        """A found thread's read Discord refused: its pending row says when."""
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_REFUSED_PENDING), {"s": lease.source, "i": thread_id})
            await self._stamp(tx, lease)

    async def ended_unit(self, lease: Lease) -> None:
        """A unit whose outcome has no row of its own (a refusal that leaves the room owed by
        its position): only its stamp."""
        async with self._fenced(lease) as tx:
            await self._stamp(tx, lease)

    async def confirm(self, lease: Lease) -> None:
        """Discord answered a server-wide question just before (the bot's own member): every
        unconfirmed no-access answer is the room's own (`CopyDebt.tla`, EndRun)."""
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_CONFIRM), {"s": lease.source})
            await self._stamp(tx, lease)

    async def copy_pass(self, lease: Lease) -> None:
        """`copy` starts its list over: the items recorded by now, from the first."""
        async with self._fenced(lease) as tx:
            await tx.conn.execute(text(_COPY_PASS), {"s": lease.source})
            await self._stamp(tx, lease)

    async def new_pass(self, lease: Lease, now: datetime, skip: Collection[str]) -> None:
        """A pass for new messages starts over the rooms it owes now (`NEW_OWED`), but those
        skipped in this run: they are its list, and a room that falls short later waits for
        the next. With none, the pass is done and the next is due `NEW_EVERY` on. It is also
        how a pass ends: one that left a room short starts the next at once."""
        args = {"s": lease.source, "skip": sorted(skip)}
        async with self._fenced(lease) as tx:
            number = await first_row(tx.conn, _Number, _NEW_NUMBER, args)
            assert number is not None, "the fence holds the work row"
            cohort = await tx.conn.execute(text(_NEW_COHORT), {**args, "p": number.new_pass})
            if cohort.rowcount:
                await tx.conn.execute(text(_NEW_START), {**args, "r": NEW_START})
            else:
                await tx.conn.execute(text(_NEW_DONE), {**args, "due": now + NEW_EVERY})
            await self._stamp(tx, lease)
