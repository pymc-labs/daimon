"""A runner that copies a `copy_world.Provider` through the copy's real `Store`.

The runner keeps the order of work every runner keeps (`choose`, `daimon.data.copy`), one
stamped unit a step. It writes only through the `Store`, so every write is fenced, and it draws
each request's token through `Store.draw`, so Demo chat is read at each request. The Discord
runner and its stand-in are separate. It reads a parent's listing in one unit, not in slices,
and a surviving thread's mark does not queue the thread again: it is not the connector's twin.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Mapping
from contextlib import aclosing
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from typing import Literal

from daimon.core.audience import AccessExpr, room_holder
from daimon.core.directory import MarkKind
from daimon.core.ids import RoomKey, discord_room
from daimon.core.limits.discord_budget import Wait
from daimon.data.copy import (
    LISTING_MARGIN,
    CannotReadReason,
    DayWrite,
    Deadlocked,
    Mark,
    ParentListing,
    PendingThread,
    Position,
    ProviderKind,
    ReviewDay,
    RunDeps,
    Runner,
    RunView,
    Step,
    Store,
    UnitKind,
    Unstamped,
    Work,
    choose,
    day_id,
    held_end,
    scan_gap,
    write_pass,
)
from daimon.data.store import CHAT_WINDOW, RecordIn
from daimon.testing.copy_world import GUILD, Gone, NotAdvancing, Provider, Refused, Room

_DAY_MARKS: frozenset[MarkKind] = frozenset(("edit", "delete"))


def render(
    deps: RunDeps, room: RoomKey, holder: RoomKey, channel: str, day: date, lines: list[str]
) -> RecordIn | None:
    """A day's record, or None when it holds nothing."""
    if not lines:
        return None
    return RecordIn(
        id=day_id(deps.lease.source, room, day),
        tenant_id=deps.lease.tenant,
        source_id=deps.lease.source,
        kind=CHAT_WINDOW,
        expr=AccessExpr.of([room_holder(holder)]),
        title=f"{room} {day.isoformat()}",
        payload={"room": room, "day": day.isoformat(), "channel": channel, "messages": len(lines)},
        chunks=tuple(lines),
        occurred_at=datetime.combine(day, datetime.min.time(), UTC),
    )


@dataclass(frozen=True)
class Seen:
    """A room as the run's inventory answered it: a snapshot, never the provider's room."""

    channel_id: str
    key: RoomKey
    name: str
    holds_threads: bool
    has_days: bool
    head: str | None


def newest(*ids: str | None) -> str | None:
    """The newest of message ids, None when none is given."""
    known = [int(i) for i in ids if i is not None]
    return str(max(known)) if known else None


@dataclass
class WorldRun:
    """One run of a source over a `Provider`, through the real `Store`."""

    deps: RunDeps
    world: Provider
    skip: set[str] = field(default_factory=set[str])
    held_parents: set[str] = field(default_factory=set[str])
    heads: dict[RoomKey, str | None] = field(default_factory=dict[RoomKey, str | None])
    """Each listed room's newest message, as the run's inventory listed it."""

    @property
    def store(self) -> Store:
        return self.deps.store

    async def get(self, what: str, channel: str) -> None:
        """Before every request: its token (Demo chat read with it), the waits, the log."""
        await self.deps.pause("request", {"channel": channel})
        while self.world.budget_waits:
            self.deps.deadline.allow_wait(self.world.budget_waits.pop(0), "budget")
        drawn = await self.store.draw(self.deps.lease.tenant, self.world.bot, "sync", route=None)
        if isinstance(drawn, Wait):
            self.deps.deadline.allow_wait(drawn.seconds, "budget")
        while self.world.waits:
            self.deps.deadline.allow_wait(self.world.waits.pop(0), "429")
        self.world.requests.append(what)

    async def answered(self, channel: str) -> None:
        await self.deps.pause("response", {"channel": channel})

    async def run(self) -> Literal["done", "held"]:
        lease = self.deps.lease
        try:
            inv, channels, all_excluded = await self.inventory(self.deps.work)
        except Refused as refused:
            return await self.server_lost(refused)
        await self.deps.pause("inventory", {})
        parents = {r.channel_id: r.name for r in inv.values() if r.holds_threads}
        await self.store.parent_rows(lease, parents)
        listed = [r for r in inv.values() if r.has_days]
        self.heads = {r.key: r.head for r in listed}
        rooms = {r.key: r.channel_id for r in listed}
        await self.store.inventory(lease, rooms, channels, self.heads, all_excluded=all_excluded)
        while True:
            now = await self.store.clock()
            view = RunView(
                parents=frozenset(r.channel_id for r in inv.values() if r.holds_threads),
                skip=frozenset(self.skip | self.store.held_this_run),
                held=frozenset(self.held_parents),
            )
            step = await choose(self.store, lease, view, now)
            if step.kind == "end":
                refused = held_end(view)
                return "held" if refused and await self.store.owed(lease) else "done"
            if step.kind == "confirm" and not await self.confirm():
                return "held"
            self.deps.deadline.at_boundary()
            self.store.serving = step.serving
            try:
                await self.do(step, inv, now)
            except Deadlocked:
                pass
            finally:
                self.store.serving = None
            if not step.serving.stamped:
                raise Unstamped(f"a {step.kind} step ended with no outcome written")
            self.deps.deadline.unit_done()

    async def do(self, step: Step, inv: Mapping[str, Seen], now: datetime) -> None:
        """The step, done over the provider."""
        lease = self.deps.lease
        if await write_pass(self.store, lease, step, now, self.skip | self.store.held_this_run):
            return
        match step:
            case Step(kind="thread_gone", mark=Mark() as mark):
                await self.thread_gone(mark)
            case Step(kind="walk", mark=Mark() as mark):
                await self.walk(mark)
            case Step(kind="reread", mark=Mark() as mark):
                await self.reread(mark, inv)
            case Step(kind="scan", position=Position() as pos):
                await self.scan(self.world.rooms[pos.channel_id], pos)
            case Step(kind="list", parent=ParentListing() as row):
                await self.list_parent(self.world.rooms[row.parent_id], row)
            case Step(kind="check", parent=ParentListing() as row):
                await self.check_parent(row)
            case Step(kind="pending", thread=PendingThread() as p):
                room = self.world.rooms[p.thread_id]
                pos = await self.store.position(lease, room.key)
                await self.scan(room, pos, thread=p.thread_id, listed=p.head)
            case Step(kind="rewalk", position=Position() as pos, day=date() as day):
                await self.rewalk_day(pos, day, step.through or day)
            case Step(kind="review_read", held=ReviewDay() as held):
                await self.read_held(held)
            case _:
                raise AssertionError(f"a step the runner does not know: {step}")

    async def confirm(self) -> bool:
        """The bot's own member is asked again. Refused for want of access, the source stops
        (False); answered, every no-access answer is the room's own (`CopyDebt.tla`,
        EndRun)."""
        try:
            await self.get("member", "")
            self.world.server()
        except Refused as refused:
            await self.server_lost(refused)
            return False
        return True

    async def server_lost(self, refused: Refused) -> Literal["held"]:
        assert refused.reason is not None
        await self.store.cannot_read_server(self.deps.lease, refused.reason)
        return "held"

    async def inventory(self, work: Work) -> tuple[dict[str, Seen], int, bool]:
        """The channel list's rooms the bot may read, and active threads, as snapshots; how
        many channels that hold messages the whole list has, readable or not, less those left
        out; and whether every channel was left out."""
        await self.get("inventory", "")
        self.world.server()
        channels = [r for r in self.world.rooms.values() if r.parent is None and not r.gone]
        chosen = [
            r for r in channels if r.name not in work.excluded and r.channel_id not in work.excluded
        ]
        top = {r.channel_id: r for r in chosen if self.world.readable(r)}
        threads = [
            r
            for r in self.world.rooms.values()
            if r.parent in top and r.archived_at is None and self.world.readable(r)
        ]
        inv = {
            r.channel_id: Seen(r.channel_id, r.key, r.name, r.holds_threads, r.has_days, r.head)
            for r in [*top.values(), *threads]
        }
        return inv, sum(r.has_days for r in chosen), bool(channels) and not chosen

    async def read_days(
        self, room: Room, start: date, *, stop_after: date | None = None
    ) -> AsyncGenerator[tuple[date, list[str], int, bool, int]]:
        """Pages oldest first from `start`: (day, lines, read_seq, closed, newest id) per
        day."""
        after = start.toordinal() * 10**6
        day: date | None = None
        lines: list[str] = []
        day_seq = 0
        top = 0
        while True:
            seq = await self.store.next_seq()
            await self.get("messages", room.channel_id)
            msgs = self.world.page(room, after)
            await self.answered(room.channel_id)
            for m in msgs:
                if stop_after is not None and m.day > stop_after:
                    if day is not None:
                        yield day, lines, day_seq, True, top
                    return
                if day is not None and m.day != day:
                    yield day, lines, day_seq, True, top
                    lines = []
                if day is None or m.day != day:
                    day, day_seq = m.day, seq
                lines.append(m.text)
                top = m.id
            if msgs:
                after = msgs[-1].id
            if len(msgs) < self.world.page_size:
                if day is not None:
                    yield day, lines, day_seq, False, top
                return
            await self.store.renew(self.deps.lease)
            self.deps.deadline.at_boundary()

    async def commit(self, write: DayWrite) -> None:
        info = {"room": write.room, "day": write.day, "unit": write.unit}
        await self.deps.pause("commit", info)
        await self.store.commit_day(self.deps.lease, write)
        await self.deps.pause("committed", info)

    def day(self, unit: UnitKind, room: Room, day: date, lines: list[str], seq: int) -> DayWrite:
        record = render(self.deps, room.key, room.holder, room.channel_id, day, lines)
        return DayWrite(unit, room.key, room.channel_id, day, seq, record)

    async def scan(
        self,
        room: Room,
        pos: Position | None,
        *,
        thread: str | None = None,
        listed: str | None = None,
    ) -> None:
        """A room in order from its last committed day, one day on, the day it resumes at read
        again first; with its last day the newest message it proves copied: the greater of the
        newest listed before the scan began (the run's inventory, or a found thread's listing)
        and the newest read (`DayWrite.head`)."""
        listed = self.heads.get(room.key, listed)
        resume = pos.committed_day if pos is not None else None
        start = resume or room.created
        seq = await self.store.next_seq()
        prev: date | None = None
        try:
            async with aclosing(self.read_days(room, start)) as days:
                async for day, lines, read_seq, closed, top in days:
                    write = replace(
                        self.day("scan", room, day, lines, read_seq),
                        empty_between=scan_gap(prev, start, day),
                        head=None if closed else newest(listed, str(top)),
                        thread_done=None if closed else thread,
                        last=not closed,
                        intermediate=day == resume and closed,
                    )
                    await self.commit(write)
                    if not write.intermediate:
                        return
                    prev = day
            await self.commit(
                replace(
                    self.day("scan", room, start, [], await self.store.next_seq()),
                    empty_between=(resume or start, start),
                    head=listed,
                    thread_done=thread,
                    last=True,
                    position_only=resume is None,
                )
            )
        except Gone:
            await self.store.delete_room(self.deps.lease, room.channel_id, room.key, before=seq)
        except Refused as refused:
            if await self.cannot_read(room, refused):
                return
            at = prev + timedelta(days=1) if prev else start
            if thread is None:
                await self.store.refused_mark(
                    self.deps.lease, room.channel_id, at, "edit", before=seq
                )
            else:
                await self.store.refused_pending(self.deps.lease, thread)
            self.skip.add(room.channel_id)

    async def cannot_read(
        self, room: Room, refused: Refused, *, again: PendingThread | None = None
    ) -> bool:
        """Discord said the bot has no access to the room: it ends as cannot-read (`again`: a
        thread to read again) and is skipped for the rest of the run (True). Any other
        refusal: False."""
        if refused.reason is None:
            return False
        await self.store.cannot_read(
            self.deps.lease, room.channel_id, room.key, refused.reason, again=again
        )
        self.skip.add(room.channel_id)
        return True

    async def reread(self, mark: Mark, inv: Mapping[str, Seen]) -> None:
        lease = self.deps.lease
        room = self.world.rooms.get(mark.channel_id)
        seq = await self.store.next_seq()
        known = room is not None and (
            room.channel_id in inv or await self.store.position(lease, room.key) is not None
        )
        if room is None or not known:
            await self.store.consume(lease, mark.channel_id, mark.day, seq, _DAY_MARKS)
            return
        try:
            got = [x async for x in self.read_days(room, mark.day, stop_after=mark.day)]
        except Gone:
            await self.store.delete_room(lease, room.channel_id, room.key, before=seq)
            return
        except Refused as refused:
            if not await self.cannot_read(room, refused):
                where = (mark.channel_id, mark.day, mark.kind)
                await self.store.refused_mark(lease, *where, before=seq)
                self.skip.add(mark.channel_id)
            return
        lines = got[0][1] if got and got[0][0] == mark.day else []
        await self.commit(self.day("mark", room, mark.day, lines, seq))

    async def read_held(self, held: ReviewDay) -> None:
        """An approved held day read again: found, written back; empty or gone, its approval
        confirmed; refused, its hold counts the refusal and its room is skipped for the run."""
        lease = self.deps.lease
        room = self.world.rooms.get(held.channel_id)
        seq = await self.store.next_seq()
        lines: list[str] = []
        try:
            if room is not None:
                got = [x async for x in self.read_days(room, held.day, stop_after=held.day)]
                lines = got[0][1] if got and got[0][0] == held.day else []
        except Gone:
            lines = []
        except Refused:
            self.skip.add(held.channel_id)
            await self.store.review_refused(lease, held)
            return
        if room is not None and lines:
            await self.commit(self.day("mark", room, held.day, lines, seq))
        else:
            await self.store.review_gone(lease, held)

    async def walk(self, mark: Mark) -> None:
        """A whole room's mark: every stored day after `walked_through`, one a unit."""
        lease = self.deps.lease
        if mark.walk_seq is None:
            await self.store.walk_restart(lease, mark)
            return
        room = self.world.rooms.get(mark.channel_id)
        day = await self.store.next_stored_day(lease, mark.channel_id, mark.walked_through)
        if room is None or day is None:
            if await self.store.walk_end(lease, mark) == "ask":
                await self.walk_asks(mark, room)
            return
        seq = await self.store.next_seq()
        try:
            got = [x async for x in self.read_days(room, day, stop_after=day)]
        except Gone:
            await self.store.delete_room(lease, room.channel_id, room.key, before=seq)
            return
        except Refused as refused:
            if not await self.cannot_read(room, refused):
                where = (room.channel_id, mark.day, mark.kind)
                await self.store.refused_mark(lease, *where, before=seq)
                self.skip.add(room.channel_id)
            return
        lines = got[0][1] if got and got[0][0] == day else []
        await self.commit(replace(self.day("walk", room, day, lines, seq), walk=mark.kind))

    async def walk_asks(self, mark: Mark, room: Room | None) -> None:
        """A whole-room delete walked to its end while rooms under it still hold days
        (`Store.walk_end`): the room asked for. Gone, it is deleted with them; refused, the
        mark keeps its refusal and the room is asked nothing more this run; there, the walk
        ends."""
        lease = self.deps.lease
        seq = await self.store.next_seq()
        await self.get("channel", mark.channel_id)
        if room is None or room.gone:
            key = discord_room(GUILD, mark.channel_id) if room is None else room.key
            await self.store.delete_room(lease, mark.channel_id, key, before=seq)
        elif not self.world.readable(room):
            await self.store.refused_mark(lease, mark.channel_id, mark.day, mark.kind, before=seq)
            self.store.held_this_run.add(mark.channel_id)
        else:
            await self.store.walk_end(lease, mark, there=True)

    async def rewalk_day(self, pos: Position, day: date, through: date) -> None:
        """One day of the re-check or the sweep, read on to `through`: a day after it that
        keeps a message is written first, with no outcome of its own."""
        room = self.world.rooms[pos.channel_id]
        seq = await self.store.next_seq()
        try:
            got = [x async for x in self.read_days(room, day, stop_after=through)]
        except Gone:
            await self.store.delete_room(self.deps.lease, room.channel_id, room.key, before=seq)
            return
        except Refused as refused:
            again = None
            if room.parent is not None:
                again = PendingThread(
                    thread_id=room.channel_id,
                    parent_id=room.parent,
                    name=room.name,
                    archived_at=None,
                    head=None,
                )
            if await self.cannot_read(room, refused, again=again):
                return
            got = None
        lines: list[str] = []
        for other, found, *_ in got or ():
            if other == day:
                lines = found
            elif found:
                await self.commit(
                    replace(self.day("rewalk", room, other, found, seq), intermediate=True)
                )
        await self.commit(replace(self.day("rewalk", room, day, lines, seq), refused=got is None))
        if got is None:
            self.skip.add(room.channel_id)

    async def thread_gone(self, mark: Mark) -> None:
        lease = self.deps.lease
        seq = await self.store.next_seq()
        room = self.world.rooms.get(mark.channel_id)
        await self.get("channel", mark.channel_id)
        if room is None or room.gone:
            pos = (await self.store.positions_of(lease, [mark.channel_id])).get(mark.channel_id)
            key = RoomKey(mark.channel_id) if pos is None else pos.room_key
            await self.store.delete_room(lease, mark.channel_id, key, before=seq, seq=seq)
        elif not self.world.readable(room):
            where = (mark.channel_id, mark.day, "thread_gone")
            await self.store.refused_mark(lease, *where, before=seq)
            self.skip.add(mark.channel_id)
        else:
            await self.store.consume(lease, mark.channel_id, None, seq, frozenset({"thread_gone"}))

    async def list_parent(self, parent: Room, row: ParentListing) -> None:
        """Every archived thread since the parent's last complete listing (less the margin),
        found threads before the parent's row. A thread the bot could not read is found
        again."""
        started = await self.store.db_now()
        seq = await self.store.next_seq()
        since = (
            row.listed_through - LISTING_MARGIN if row.full_listed and row.listed_through else None
        )
        try:
            await self.get("archived", parent.channel_id)
            found = self.world.archived(parent, since)
        except Gone:
            await self.store.delete_room(self.deps.lease, parent.channel_id, parent.key, before=seq)
            return
        except Refused as refused:
            await self.store.hold_parent(
                self.deps.lease, parent.channel_id, "refused", no_access=refused.reason
            )
            self.held_parents.add(parent.channel_id)
            return
        except NotAdvancing:
            await self.store.hold_parent(self.deps.lease, parent.channel_id, "paging_stuck")
            self.held_parents.add(parent.channel_id)
            return
        known = await self.store.positions_of(self.deps.lease, [t.channel_id for t in found])
        new = [
            PendingThread(
                thread_id=t.channel_id,
                parent_id=parent.channel_id,
                name=t.name,
                archived_at=t.archived_at,
                head=t.head,
            )
            for t in found
            if (pos := known.get(t.channel_id)) is None
            or pos.state == "cannot_read"
            or pos.scanned_head != t.head
        ]
        await self.store.add_pending(self.deps.lease, new)
        await self.store.listed(self.deps.lease, parent.channel_id, started)
        await self.deps.pause("listing_done", {"parent": parent.channel_id})

    async def check_parent(self, row: ParentListing) -> None:
        room = self.world.rooms.get(row.parent_id)
        seq = await self.store.next_seq()
        await self.get("channel", row.parent_id)
        if room is None or room.gone:
            key = discord_room(GUILD, row.parent_id)
            await self.store.delete_room(self.deps.lease, row.parent_id, key, before=seq)
            return
        no_access: CannotReadReason | None = None
        if not self.world.readable(room):
            no_access = "missing_access"
        await self.store.hold_parent(
            self.deps.lease, row.parent_id, "not_readable", no_access=no_access
        )
        self.held_parents.add(row.parent_id)


def runner_for(world: Provider) -> Mapping[ProviderKind, Runner]:
    """`Worker.runners` for a world: every source runs over it."""
    return {"discord": lambda deps: WorldRun(deps, world)}
