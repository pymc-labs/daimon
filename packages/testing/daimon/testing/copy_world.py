"""A provider held in memory and a runner that copies it through the copy's real `Store`.

The runner keeps the order of work every runner keeps (`daimon.data.copy`): marks of deleted
threads, whole-room deletes, day marks, whole-room edits, the first copy's rooms, each owing
parent's listing, the check of an owing parent missing from the inventory, found threads, then
found threads the bot could not read, the end of the first copy (after a server-wide question),
the pass for new messages (each room at most once a run), the daily tick and the rewalk.
It writes only through the `Store`, so every write is fenced, and it draws each request's
token through `Store.draw`, so Demo chat is read at each request.

`Provider` is the truth the copy must equal (`expected`). It answers like Discord in the ways
the copy depends on: pages oldest first, a room gone (10003), no access to a room (403 with
50001 or 50013), to every room once the bot lost the server, any other refusal, a wait (429),
archived threads stamped by a clock that may run behind the database's, and a room's pointer to
its newest message that stays on a deleted one. Nothing here speaks HTTP: the Discord runner
and its stand-in are separate.
"""

from __future__ import annotations

import itertools
import uuid
from collections.abc import AsyncIterator, Coroutine, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from typing import Literal

from daimon.core.audience import AccessExpr, room_holder
from daimon.core.ids import BotId, RoomKey, discord_room
from daimon.core.limits.discord_budget import Wait, bot_id
from daimon.data.copy import (
    LISTING_MARGIN,
    NEW_EVERY,
    REWALK_DAYS,
    REWALK_EVERY,
    CannotReadReason,
    DayWrite,
    Mark,
    ParentListing,
    PendingThread,
    Position,
    ProviderKind,
    RefusedPage,
    RunDeps,
    Runner,
    Store,
    UnitKind,
    Work,
    WorkUpdate,
    day_id,
    rewalk_next,
)
from daimon.data.store import CHAT_WINDOW, RecordIn

GUILD = "900000000000000001"

type Step = Coroutine[object, object, None]


class Gone(Exception):
    """10003: the channel is gone for good."""


class Refused(Exception):
    """Discord refused a read: `reason` when it said the bot has no access to the room; None
    for any other refusal (an error, a timeout, a 403 with another code)."""

    def __init__(self, channel: str, reason: CannotReadReason | None) -> None:
        super().__init__(channel)
        self.reason: CannotReadReason | None = reason


class NotAdvancing(RefusedPage):
    """A page at or before the last one."""


@dataclass
class Msg:
    id: int
    day: date
    text: str


@dataclass
class Room:
    """A channel or a thread as the provider holds it."""

    channel_id: str
    name: str
    parent: str | None = None
    """A thread's parent channel."""
    holds_threads: bool = False
    has_days: bool = True
    """False: a forum, whose posts are threads only."""
    messages: list[Msg] = field(default_factory=list[Msg])
    refused: bool = False
    gone: bool = False
    archived_at: datetime | None = None
    """A thread archived at this time by the provider's clock."""
    created: date = date(2026, 1, 1)
    head: str | None = None
    """Discord's pointer to the newest message: a deleted message keeps it."""

    @property
    def key(self) -> RoomKey:
        if self.parent is None:
            return discord_room(GUILD, self.channel_id)
        return discord_room(GUILD, self.parent, self.channel_id)

    @property
    def holder(self) -> RoomKey:
        return discord_room(GUILD, self.parent or self.channel_id)

    def days(self) -> dict[date, list[str]]:
        out: dict[date, list[str]] = {}
        for m in self.messages:
            out.setdefault(m.day, []).append(m.text)
        return out


@dataclass
class Provider:
    """The truth, and how it answers."""

    rooms: dict[str, Room] = field(default_factory=dict[str, Room])
    page_size: int = 3
    refused_days: dict[tuple[str, date], CannotReadReason | None] = field(
        default_factory=dict[tuple[str, date], CannotReadReason | None]
    )
    """A page that starts on this room's day is refused, with no access (its reason) or
    another refusal (None)."""
    waits: list[float] = field(default_factory=list[float])
    """Each next request is answered 429 with this wait first."""
    budget_waits: list[float] = field(default_factory=list[float])
    """Each next draw is answered with this wait first."""
    stuck: set[str] = field(default_factory=set[str])
    """Parents whose listing pages never advance."""
    server_refused: CannotReadReason | None = None
    """The bot lost the server: every server-wide question, and every read, is refused for
    want of access (its reason)."""
    requests: list[str] = field(default_factory=list[str])
    bot: BotId = field(default_factory=lambda: bot_id(str(10**17 + uuid.uuid4().int % 10**17)))
    _ids: itertools.count[int] = field(default_factory=lambda: itertools.count(1))

    def channel(self, name: str, *, holds_threads: bool = False, has_days: bool = True) -> Room:
        room = Room(str(10**17 + len(self.rooms) + 1), name, None, holds_threads, has_days)
        self.rooms[room.channel_id] = room
        return room

    def thread(self, parent: Room, name: str) -> Room:
        room = Room(str(10**17 + len(self.rooms) + 1), name, parent.channel_id)
        self.rooms[room.channel_id] = room
        return room

    def post(self, room: Room, day: date, text: str) -> Msg:
        """A message on `day`; ids grow with the day as Discord's do."""
        msg = Msg(day.toordinal() * 10**6 + next(self._ids), day, text)
        room.messages.append(msg)
        room.messages.sort(key=lambda m: m.id)
        room.head = str(room.messages[-1].id)
        return msg

    def edit(self, room: Room, day: date, text: str) -> None:
        """The first message of `day` says `text` now."""
        next(m for m in room.messages if m.day == day).text = text

    def delete_day(self, room: Room, day: date) -> None:
        room.messages = [m for m in room.messages if m.day != day]

    def readable(self, room: Room) -> bool:
        parent = self.rooms.get(room.parent) if room.parent else None
        return not room.gone and not room.refused and (parent is None or self.readable(parent))

    def expected(
        self, excluded: frozenset[str] = frozenset()
    ) -> dict[tuple[RoomKey, date], list[str]]:
        """Every day of every room the copy may read, as the copy must hold it."""
        out: dict[tuple[RoomKey, date], list[str]] = {}
        for room in self.rooms.values():
            top = self.rooms.get(room.parent) if room.parent else room
            if top is None or top.name in excluded or not self.readable(room):
                continue
            for day, lines in room.days().items():
                out[(room.key, day)] = lines
        return out

    def server(self) -> None:
        """A server-wide question: the channel list, or the bot's own member."""
        if self.server_refused is not None:
            raise Refused("", self.server_refused)

    def page(self, room: Room, after: int) -> list[Msg]:
        self.server()
        if room.gone:
            raise Gone(room.channel_id)
        if not self.readable(room):
            raise Refused(room.channel_id, "missing_access")
        msgs = [Msg(m.id, m.day, m.text) for m in room.messages if m.id > after][: self.page_size]
        if msgs and (room.channel_id, msgs[0].day) in self.refused_days:
            raise Refused(room.channel_id, self.refused_days[(room.channel_id, msgs[0].day)])
        return msgs

    def archived(self, parent: Room, since: datetime | None) -> list[Room]:
        self.server()
        if parent.gone:
            raise Gone(parent.channel_id)
        if not self.readable(parent):
            raise Refused(parent.channel_id, "missing_access")
        if parent.channel_id in self.stuck:
            raise NotAdvancing(parent.channel_id)
        return [
            r
            for r in self.rooms.values()
            if r.parent == parent.channel_id
            and r.archived_at is not None
            and (since is None or r.archived_at >= since)
        ]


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
class Listed:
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
    scanned: set[RoomKey] = field(default_factory=set[RoomKey])
    """Rooms a scan started in this run: none is scanned twice in a run."""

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
        work = await self.store.work(self.deps.lease)
        try:
            inv, channels = await self.inventory(work)
        except Refused as refused:
            return await self.server_lost(refused)
        await self.deps.pause("inventory", {})
        parents = {r.channel_id: r.name for r in inv.values() if r.holds_threads}
        await self.store.parent_rows(self.deps.lease, parents)
        listed = [r for r in inv.values() if r.has_days]
        self.heads = {r.key: r.head for r in listed}
        rooms = {r.key: r.channel_id for r in listed}
        await self.store.inventory(self.deps.lease, rooms, channels)
        did_new = False
        while True:
            work = await self.store.work(self.deps.lease)
            now = await self.store.clock()
            step = self.next_step(work, inv, now, did_new)
            if step == "new_done":
                did_new = True
                await self.store.finish(self.deps.lease, WorkUpdate(new_due_at=now + NEW_EVERY))
            elif step == "first_copy_end" and not await self.end_first_copy(now):
                return "held"
            elif step in ("first_copy_end", "end"):
                refused = bool(self.skip or self.held_parents)
                return "held" if refused and await self.store.owed(self.deps.lease) else "done"
            elif not isinstance(step, str):
                await step

    def next_step(
        self, work: Work, inv: Mapping[str, Listed], now: datetime, did_new: bool
    ) -> Step | Literal["new_done", "first_copy_end", "end"]:
        """The order of work: the first that holds."""
        marks = [m for m in work.marks if m.channel_id not in self.skip]
        by = {
            k: [m for m in marks if m.kind == k]
            for k in ("thread_gone", "room_delete", "room_edit")
        }
        days = [m for m in marks if m.kind in ("edit", "delete")]
        owing = [
            p for p in work.parents.values() if p.owes() and p.parent_id not in self.held_parents
        ]
        to_list = [p for p in owing if p.parent_id in inv]
        to_check = [p for p in owing if p.parent_id not in inv]
        pending = [p for p in work.pending if p.thread_id not in self.skip]
        threads = {p.thread_id for p in work.pending}
        src = work.source
        if by["thread_gone"]:
            return self.unit(self.thread_gone(by["thread_gone"][0], work))
        if by["room_delete"]:
            return self.walk(by["room_delete"][0], work)
        if days:
            return self.unit(self.reread(days[0], work, inv))
        if by["room_edit"]:
            return self.walk(by["room_edit"][0], work)
        first = [
            p
            for _, p in sorted(work.positions.items())
            if p.state != "cannot_read"
            and self.short(p)
            and p.room_key not in self.scanned
            and p.channel_id not in self.skip | threads
        ]
        if src.first_copy and first:
            return self.scan(self.world.rooms[first[0].channel_id], work)
        if to_list:
            parent = self.world.rooms[to_list[0].parent_id]
            return self.unit(self.list_parent(parent, to_list[0], work))
        if to_check:
            return self.unit(self.check_parent(to_check[0], work))
        found = sorted(pending, key=lambda p: p.cannot_read)
        if found:
            return self.scan_pending(found[0], work)
        if src.first_copy:
            return "first_copy_end"
        if src.new_due_at is not None and src.new_due_at <= now and not did_new:
            changed = [
                r
                for r in sorted(inv.values(), key=lambda r: r.key)
                if r.has_days
                and r.channel_id not in self.skip
                and r.key not in self.scanned
                and ((pos := work.positions.get(r.key)) is None or self.short(pos))
            ]
            if not changed:
                return "new_done"
            return self.scan(self.world.rooms[changed[0].channel_id], work)
        if src.rewalk_room is not None:
            nxt = rewalk_next(work)
            if nxt is None:
                update = WorkUpdate(
                    rewalk_due_at=now + REWALK_EVERY,
                    rewalk_room=None,
                    rewalk_day=None,
                    rewalk_since=None,
                )
                return self.store.finish(self.deps.lease, update)
            return self.unit(self.rewalk_day(nxt[0], nxt[1], work))
        if src.rewalk_due_at is not None and src.rewalk_due_at <= now:
            return self.store.start_daily(self.deps.lease, now.date() - timedelta(days=REWALK_DAYS))
        return "end"

    def short(self, pos: Position) -> bool:
        """Whether the room is not scanned to the newest message this run's inventory lists
        for it (`CopyDebt.tla`, RScanNow)."""
        if pos.state != "scanned":
            return True
        head = self.heads.get(pos.room_key)
        return head is not None and (pos.scanned_head is None or int(pos.scanned_head) < int(head))

    async def end_first_copy(self, now: datetime) -> bool:
        """Just before the first copy ends the run asks a server-wide question, the bot's own
        member. Refused for want of access, the source stops (False). Answered, the first copy
        ends unless a room keeps it owed, and the run ends either way (`CopyDebt.tla`,
        EndRun)."""
        try:
            await self.get("member", "")
            self.world.server()
        except Refused as refused:
            await self.server_lost(refused)
            return False
        update = WorkUpdate(new_due_at=now + NEW_EVERY, rewalk_due_at=now + REWALK_EVERY)
        await self.store.end_first_copy(self.deps.lease, self.heads, update)
        return True

    async def server_lost(self, refused: Refused) -> Literal["held"]:
        assert refused.reason is not None
        await self.store.cannot_read_server(self.deps.lease, refused.reason)
        return "held"

    async def unit(self, step: Step) -> None:
        try:
            self.deps.deadline.at_boundary()
        except BaseException:
            step.close()
            raise
        await step
        self.deps.deadline.unit_done()

    async def inventory(self, work: Work) -> tuple[dict[str, Listed], int]:
        """The channel list's rooms the bot may read, and active threads, as snapshots; and
        how many channels that hold messages the whole list has, readable or not."""
        await self.get("inventory", "")
        self.world.server()
        chosen = [
            r
            for r in self.world.rooms.values()
            if r.parent is None
            and not r.gone
            and r.name not in work.excluded
            and r.channel_id not in work.excluded
        ]
        top = {r.channel_id: r for r in chosen if self.world.readable(r)}
        threads = [
            r
            for r in self.world.rooms.values()
            if r.parent in top and r.archived_at is None and self.world.readable(r)
        ]
        inv = {
            r.channel_id: Listed(r.channel_id, r.key, r.name, r.holds_threads, r.has_days, r.head)
            for r in [*top.values(), *threads]
        }
        return inv, sum(r.has_days for r in chosen)

    def scan_pending(self, p: PendingThread, work: Work) -> Step:
        """A found thread, read to the newest message its listing saw at least."""
        room = self.world.rooms[p.thread_id]
        return self.scan(room, work, thread=p.thread_id, listed=p.head)

    async def read_days(
        self, room: Room, start: date, *, stop_after: date | None = None
    ) -> AsyncIterator[tuple[date, list[str], int, bool, int]]:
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
        self, room: Room, work: Work, *, thread: str | None = None, listed: str | None = None
    ) -> None:
        """A room in order from its last committed day; with its last day the newest message
        it proves copied: the greater of the newest listed before the scan began (the run's
        inventory, or a found thread's listing) and the newest read (`DayWrite.head`)."""
        self.deps.deadline.at_boundary()
        self.scanned.add(room.key)
        listed = self.heads.get(room.key, listed)
        pos = work.positions.get(room.key)
        resume = pos.committed_day if pos is not None else None
        start = resume or room.created
        prev: date | None = None
        last = False
        try:
            async for day, lines, seq, closed, top in self.read_days(room, start):
                last = not closed
                empty_from = prev + timedelta(days=1) if prev else (resume or day)
                await self.commit(
                    replace(
                        self.day("scan", room, day, lines, seq),
                        empty_between=(empty_from, day),
                        head=None if closed else newest(listed, str(top)),
                        thread_done=None if closed else thread,
                        last=last,
                    )
                )
                prev = day
                if day != resume:
                    self.deps.deadline.unit_done()
                    self.deps.deadline.at_boundary()
            if not last:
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
            await self.store.delete_room(self.deps.lease, room.channel_id, room.key)
        except Refused as refused:
            if await self.cannot_read(room, refused):
                return
            if thread is None:
                at = prev + timedelta(days=1) if prev else start
                await self.store.refused_mark(self.deps.lease, room.channel_id, at)
            self.skip.add(room.channel_id)

    async def cannot_read(self, room: Room, refused: Refused) -> bool:
        """Discord said the bot has no access to the room: it ends as cannot-read and is
        skipped for the rest of the run (True). Any other refusal: False."""
        if refused.reason is None:
            return False
        await self.store.cannot_read(self.deps.lease, room.channel_id, room.key, refused.reason)
        self.skip.add(room.channel_id)
        return True

    async def reread(self, mark: Mark, work: Work, inv: Mapping[str, Listed]) -> None:
        room = self.world.rooms.get(mark.channel_id)
        seq = await self.store.next_seq()
        known = room is not None and (room.key in work.positions or room.channel_id in inv)
        if room is None or not known:
            await self.store.consume(
                self.deps.lease, mark.channel_id, mark.day, seq, frozenset({"edit", "delete"})
            )
            return
        try:
            got = [x async for x in self.read_days(room, mark.day, stop_after=mark.day)]
        except Gone:
            await self.store.delete_room(self.deps.lease, room.channel_id, room.key)
            return
        except Refused as refused:
            if not await self.cannot_read(room, refused):
                await self.store.refused_mark(self.deps.lease, mark.channel_id, mark.day, mark.kind)
                self.skip.add(mark.channel_id)
            return
        lines = got[0][1] if got and got[0][0] == mark.day else []
        await self.commit(self.day("mark", room, mark.day, lines, seq))

    async def walk(self, mark: Mark, work: Work) -> None:
        """A whole room's mark: every stored day after `walked_through`, one a unit."""
        if mark.walk_seq is None:
            await self.store.walk_restart(self.deps.lease, mark)
            return
        room = self.world.rooms.get(mark.channel_id)
        day = await self.store.next_stored_day(
            self.deps.lease, mark.channel_id, mark.walked_through
        )
        if room is None or day is None:
            await self.store.walk_end(self.deps.lease, mark)
            return
        await self.unit(self.walk_day(room, day, mark))

    async def walk_day(self, room: Room, day: date, mark: Mark) -> None:
        seq = await self.store.next_seq()
        try:
            got = [x async for x in self.read_days(room, day, stop_after=day)]
        except Gone:
            await self.store.delete_room(self.deps.lease, room.channel_id, room.key)
            return
        except Refused as refused:
            if not await self.cannot_read(room, refused):
                await self.store.refused_mark(self.deps.lease, room.channel_id, mark.day, mark.kind)
                self.skip.add(room.channel_id)
            return
        lines = got[0][1] if got and got[0][0] == day else []
        await self.commit(replace(self.day("walk", room, day, lines, seq), walk=mark.kind))

    async def rewalk_day(self, key: RoomKey, day: date, work: Work) -> None:
        pos = work.positions[key]
        room = self.world.rooms[pos.channel_id]
        seq = await self.store.next_seq()
        try:
            got = [x async for x in self.read_days(room, day, stop_after=day)]
        except Gone:
            await self.store.delete_room(self.deps.lease, room.channel_id, room.key)
            return
        except Refused as refused:
            if await self.cannot_read(room, refused):
                return
            got = None
        lines = got[0][1] if got and got[0][0] == day else []
        write = self.day("rewalk", room, day, lines, seq)
        await self.commit(replace(write, rewalk=(key, day), refused=got is None))
        if got is None:
            self.skip.add(room.channel_id)

    async def thread_gone(self, mark: Mark, work: Work) -> None:
        seq = await self.store.next_seq()
        room = self.world.rooms.get(mark.channel_id)
        await self.get("channel", mark.channel_id)
        if room is None or room.gone:
            key = next(
                (k for k, p in work.positions.items() if p.channel_id == mark.channel_id), None
            )
            await self.store.delete_room(
                self.deps.lease, mark.channel_id, key or RoomKey(mark.channel_id), seq=seq
            )
        elif not self.world.readable(room):
            await self.store.refused_mark(self.deps.lease, mark.channel_id, mark.day, "thread_gone")
            self.skip.add(mark.channel_id)
        else:
            await self.store.consume(
                self.deps.lease, mark.channel_id, None, seq, frozenset({"thread_gone"})
            )

    async def list_parent(self, parent: Room, row: ParentListing, work: Work) -> None:
        """Every archived thread since the parent's last complete listing (less the margin),
        found threads before the parent's row. A thread the bot could not read is found
        again."""
        started = await self.store.db_now()
        since = (
            row.listed_through - LISTING_MARGIN if row.full_listed and row.listed_through else None
        )
        try:
            await self.get("archived", parent.channel_id)
            found = self.world.archived(parent, since)
        except Gone:
            await self.store.delete_room(self.deps.lease, parent.channel_id, parent.key)
            return
        except Refused:
            await self.store.hold_parent(self.deps.lease, parent.channel_id, "refused")
            self.held_parents.add(parent.channel_id)
            return
        except NotAdvancing:
            await self.store.hold_parent(self.deps.lease, parent.channel_id, "paging_stuck")
            self.held_parents.add(parent.channel_id)
            return
        new = [
            PendingThread(
                thread_id=t.channel_id,
                parent_id=parent.channel_id,
                name=t.name,
                archived_at=t.archived_at,
                head=t.head,
            )
            for t in found
            if (pos := work.positions.get(t.key)) is None
            or pos.state == "cannot_read"
            or pos.scanned_head != t.head
        ]
        await self.store.add_pending(self.deps.lease, new)
        await self.store.listed(self.deps.lease, parent.channel_id, started)
        await self.deps.pause("listing_done", {"parent": parent.channel_id})

    async def check_parent(self, row: ParentListing, work: Work) -> None:
        del work
        room = self.world.rooms.get(row.parent_id)
        await self.get("channel", row.parent_id)
        if room is None or room.gone:
            key = discord_room(GUILD, row.parent_id)
            await self.store.delete_room(self.deps.lease, row.parent_id, key)
            return
        await self.store.hold_parent(self.deps.lease, row.parent_id, "not_readable")
        self.held_parents.add(row.parent_id)


def runner_for(world: Provider) -> Mapping[ProviderKind, Runner]:
    """`Worker.runners` for a world: every source runs over it."""
    return {"discord": lambda deps: WorldRun(deps, world)}
