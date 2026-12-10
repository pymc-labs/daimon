"""One run of a Discord source: the order of work every runner keeps, done through
`DiscordClient`, every write through the copy's `Store`, each fenced.

Only Discord's "channel gone" (10003) removes a room, and its days are held for review, never
deleted at once (`daimon.data.copy.review`): on a room's messages, on the check of a deleted
thread, on an owing parent missing from the inventory. An approved held day is read again
before it goes: found, it is written back; gone, its approval is confirmed.

Discord's no access (50001 or 50013) to a server-wide question stops the whole source
(`Store.cannot_read_server`); to a room, the room is `cannot_read` (`Store.cannot_read`) and
nothing else is written for it. Any other refusal leaves a debt for exactly what was refused (a
day's mark with when, a found thread still pending, a mark kept, a parent's listing still owed).
Either way the room is skipped for the rest of the run, which ends `held`. Absence from a
listing is never evidence (`formal/data_copy/CopyLease.tla`, `NoDeleteWithoutEvidence`,
`ThreadNeverLost`, `DeletedThreadHidden`).

Each step is one unit the order of work chooses (`choose`), written with its stamp. A scan
reads a room the store records `scanning`, listed or not, one day on at a time; its last write
carries the newest message id it read, the only head a room is `scanned` to.

Each readable parent that owes a listing of archived threads is listed on its own, newest
first, `LIST_PAGES` pages a unit: in full while it has no complete listing, else back to its
own mark less `LISTING_MARGIN`. Found threads are written page by page before the parent's row
moves, and only that parent's complete listing moves its mark, to the database's clock read
just before its first request (`CopyDebt.tla`). More than a page archived at one instant cannot
be paged past: the listing stops there, owing, with its own reason.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import aclosing
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from functools import partial
from typing import Final, Literal

from daimon.core.ids import BotId, RoomKey, discord_room
from daimon.core.limits.discord_budget import DrawClass
from daimon.data.connectors.discord.client import (
    DiscordClient,
    Gone,
    Malformed,
    NoAccess,
    NonAdvancing,
    Refused,
)
from daimon.data.connectors.discord.days import DayOf, day_record
from daimon.data.connectors.discord.rooms import (
    KEPT_MESSAGES,
    PUBLIC_THREADS,
    Inventory,
    Room,
    bot_member,
    holder_of,
    inventory,
)
from daimon.data.connectors.discord.wire import (
    ActiveThreads,
    ArchivedThreads,
    Channel,
    Guild,
    Member,
    Message,
    Thread,
    day_of,
    snowflake_at,
)
from daimon.data.copy import (
    LIST_PAGES,
    LISTING_MARGIN,
    NEW_EVERY,
    REWALK_DAYS,
    CannotReadReason,
    ContinueAt,
    DayWrite,
    Deadlocked,
    HeldReason,
    Mark,
    ParentListing,
    PendingThread,
    Position,
    ReviewDay,
    RunDeps,
    RunView,
    Step,
    Store,
    UnitKind,
    Unstamped,
    Work,
    choose,
    held_end,
    scan_gap,
    write_pass,
)
from pydantic import SecretStr

#: Messages and threads a page holds: a shorter page is the last.
PAGE: Final = 100
#: No room is read from before this day.
FIRST_DAY: Final = date(2015, 1, 1)
_LIMIT: Final = {"limit": str(PAGE)}


#: How a path records a refused read (a mark, or the re-check's refused day).
type Record = Callable[[], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class _Day:
    """A day read: its kept messages, the change number taken before the page that held its
    first message, whether a later message closed it, and the newest message id read so far
    (any type; None before the first). With no `day`, the read found no message at all; `seq`
    is the number taken before the page that showed it."""

    day: date | None
    messages: tuple[Message, ...]
    seq: int
    closed: bool
    head: str | None


def _newest(*ids: str | None) -> str | None:
    """The newest of message ids (they grow with time); None when there is none."""
    return max((i for i in ids if i is not None), key=int, default=None)


@dataclass
class BotIds:
    """The bot's id per token, asked once per process: matched by the token object, never by
    its value."""

    known: list[tuple[SecretStr, BotId]] = field(default_factory=list[tuple[SecretStr, BotId]])

    def get(self, token: SecretStr) -> BotId | None:
        return next((b for t, b in self.known if t is token), None)

    def put(self, token: SecretStr, bot: BotId) -> None:
        if self.get(token) is None:
            self.known.append((token, bot))


@dataclass
class DiscordRun:
    """One run of one Discord source (`RUNNERS["discord"]`)."""

    deps: RunDeps
    client: DiscordClient
    guild: str
    bots: BotIds | None = None
    skip: set[str] = field(default_factory=set[str])
    held_parents: set[str] = field(default_factory=set[str])

    @property
    def store(self) -> Store:
        return self.deps.store

    async def run(self) -> Literal["done", "held"]:
        """Work in the order of work until nothing is due or the deadline."""
        try:
            return await self._run()
        finally:
            if self.bots is not None and self.client.bot is not None:
                self.bots.put(self.deps.token, self.client.bot)
            await self.client.aclose()

    async def _run(self) -> Literal["done", "held"]:
        lease = self.deps.lease
        inv = await self._server(partial(self.inventory, self.deps.work))
        if inv is None:
            return "held"
        await self.deps.pause("inventory", {})
        parents = {cid: r.name for cid, r in inv.readable_parents.items()}
        await self.store.parent_rows(lease, parents)
        rooms = {k: r.channel_id for k, r in inv.rooms.items()}
        heads = {k: r.head for k, r in inv.rooms.items()}
        await self.store.inventory(
            lease, rooms, inv.server_rooms, heads, all_excluded=inv.all_excluded
        )
        while True:
            now = await self.store.clock()
            view = self._view(inv)
            step = await choose(self.store, lease, view, now)
            if step.kind == "end":
                owed = held_end(view) and await self.store.owed(lease)
                return "held" if owed else "done"
            if step.kind == "confirm" and not await self._confirm():
                return "held"
            self.deps.deadline.at_boundary()  # a unit past the deadline is never started
            await self._unit(step, inv, now)

    def _view(self, inv: Inventory) -> RunView:
        return RunView(
            parents=frozenset(inv.readable_parents),
            skip=frozenset(self.skip | self.store.held_this_run),
            held=frozenset(self.held_parents),
        )

    async def _unit(self, step: Step, inv: Inventory, now: datetime) -> None:
        """One unit: done, its outcome stamped in its own transaction. A unit that ends with no
        outcome written is a mistake of this runner's (`Unstamped`), caught here after the
        store's own check."""
        self.store.serving = step.serving
        try:
            await self._do(step, inv, now)
        except Deadlocked:  # its refusal and stamp are written, the channel skipped
            pass
        finally:
            self.store.serving = None
        if not step.serving.stamped:
            raise Unstamped(f"a {step.kind} step ended with no outcome written")
        self.deps.deadline.unit_done()

    async def _confirm(self) -> bool:
        """The bot's own member is asked again: refused for want of access, the source stops
        and nothing is confirmed (False). Answered, every no-access answer of this run is the
        room's own, written as a unit of `copy` (`CopyDebt.tla`, EndRun)."""
        bot = await self.client.bot_user_id()
        path = f"/guilds/{self.guild}/members/{bot}"
        return await self._server(partial(self.client.fetch, path, Member)) is not None

    async def _do(self, step: Step, inv: Inventory, now: datetime) -> None:
        lease = self.deps.lease
        if await write_pass(self.store, lease, step, now, self.skip | self.store.held_this_run):
            return
        match step:
            case Step(kind="thread_gone", mark=Mark() as mark):
                await self._thread_gone(mark)
            case Step(kind="walk", mark=Mark() as mark):
                await self._walk(mark, inv)
            case Step(kind="reread", mark=Mark() as mark):
                await self._reread(mark, inv)
            case Step(kind="scan", position=Position() as pos):
                room = await self._scanned_room(pos, inv)
                listed = inv.rooms.get(pos.room_key)
                if room is not None:
                    head = None if listed is None else listed.head
                    await self._scan(room, pos, listed=head, backfill=step.copying)
            case Step(kind="list", parent=ParentListing() as row):
                await self._list_parent(inv.readable_parents[row.parent_id], row)
            case Step(kind="check", parent=ParentListing() as row):
                await self._check_parent(row)
            case Step(kind="pending", thread=PendingThread() as thread):
                room = self._pending_room(thread, inv)
                active = inv.rooms.get(room.key)
                listed = thread.head if active is None else active.head
                pos = await self.store.position(lease, room.key)
                found = thread.thread_id
                await self._scan(room, pos, thread=found, listed=listed, backfill=step.copying)
            case Step(kind="rewalk", position=Position() as pos, day=date() as day):
                await self._rewalk_day(pos, day, step.through or day, inv)
            case Step(kind="review_read", held=ReviewDay() as held):
                await self._read_held(held)
            case _:
                raise ValueError(f"a step the order of work does not make: {step.kind}")

    # --- the server --------------------------------------------------------------------

    async def _server[T](self, ask: Callable[[], Awaitable[T]]) -> T | None:
        """A server-wide question (the server and its roles, the bot's own member, the
        channel list). No access stops the source, with nothing discharged, and None; any
        other refusal holds the run until later."""
        try:
            return await ask()
        except NoAccess as err:
            await self.store.cannot_read_server(self.deps.lease, err.reason)
            return None
        except Refused as err:
            raise ContinueAt(self.deps.deadline.wall() + NEW_EVERY, "held") from err

    async def inventory(self, work: Work) -> Inventory:
        """The server's rooms as the bot reads them now, with their heads."""
        g = self.guild
        bot = await self.client.bot_user_id()
        guild = await self.client.fetch(f"/guilds/{g}", Guild)
        me = await self.client.fetch(f"/guilds/{g}/members/{bot}", Member)
        channels = await self.client.fetch_all(f"/guilds/{g}/channels", Channel)
        active = await self.client.fetch(f"/guilds/{g}/threads/active", ActiveThreads)
        threads = [
            Room(
                discord_room(g, t.parent_id, t.id),
                discord_room(g, t.parent_id),
                t.id,
                t.name,
                t.last_message_id,
            )
            for t in active.threads
            if t.type in PUBLIC_THREADS and t.parent_id is not None
        ]
        member = bot_member(bot, guild, me.roles)
        return inventory(guild, member, channels, threads, work.excluded)

    def _pending_room(self, p: PendingThread, inv: Inventory) -> Room:
        parent = inv.readable_parents.get(p.parent_id)
        holder = parent.key if parent is not None else discord_room(self.guild, p.parent_id)
        key = discord_room(self.guild, p.parent_id, p.thread_id)
        return Room(key, holder, p.thread_id, p.name, p.head)

    async def _scanned_room(self, pos: Position, inv: Inventory) -> Room | None:
        """The room a scan reads: as this run listed it, else (a room the store records that
        this listing lacks) as Discord answers for its id. 10003 deletes it, no access makes it
        `cannot_read`, any other refusal skips it this run, the room still owed; then None."""
        key, channel = pos.room_key, pos.channel_id
        listed = inv.rooms.get(key)
        if listed is not None:
            return listed
        seq = await self.store.next_seq()
        try:
            got = await self.client.fetch(f"/channels/{channel}", Channel)
        except Gone:
            await self.store.delete_room(self.deps.lease, channel, key, before=seq)
            return None
        except NoAccess as err:
            await self._cannot_read(channel, key, err.reason)
            return None
        except Refused:
            self.skip.add(channel)
            await self.store.ended_unit(self.deps.lease)
            return None
        return Room(key, holder_of(key), channel, got.name, got.last_message_id)

    async def _room_of(self, channel: str, inv: Inventory) -> Room | None:
        """A channel's room: as this run listed it, else as the store copied it (an archived
        thread), else None (never copied)."""
        listed = next((r for r in inv.rooms.values() if r.channel_id == channel), None)
        if listed is not None:
            return listed
        pos = (await self.store.positions_of(self.deps.lease, [channel])).get(channel)
        return (
            None
            if pos is None
            else Room(pos.room_key, holder_of(pos.room_key), channel, pos.room_key, None)
        )

    # --- days --------------------------------------------------------------------------

    async def _read_days(
        self, room: Room, start: date, *, stop_after: date | None = None, backfill: bool = False
    ) -> AsyncGenerator[_Day]:
        """Pages oldest first from `start`, each sorted by id whatever order it came in; one
        `_Day` per day, its number taken before the page that held its first message. A page
        that does not move past the last one is refused. With `backfill`, a page from before
        the daily re-check's window draws from the first copy's share."""
        after = snowflake_at(datetime.combine(start, datetime.min.time(), UTC)) - 1
        recent = self.deps.run_day - timedelta(days=REWALK_DAYS)
        newest: str | None = None
        day: date | None = None
        kept: list[Message] = []
        day_seq = 0
        while True:
            seq = await self.store.next_seq()
            info = {"room": room.key, "channel": room.channel_id}
            await self.deps.pause("request", info)
            draw: DrawClass = "backfill" if backfill and day_of(after + 1) < recent else "sync"
            page = await self.client.fetch_all(
                f"/channels/{room.channel_id}/messages",
                Message,
                {"after": str(after), **_LIMIT},
                draw=draw,
            )
            await self.deps.pause("response", info)
            msgs = sorted(page, key=lambda m: int(m.id))
            if msgs and int(msgs[0].id) <= after:
                raise NonAdvancing(f"{room.key}: a page at or before {after}")
            for m in msgs:
                d = day_of(m.id)
                if stop_after is not None and d > stop_after:
                    if day is not None:
                        yield _Day(day, tuple(kept), day_seq, True, newest)
                    return
                if day is not None and d != day:
                    yield _Day(day, tuple(kept), day_seq, True, newest)
                    kept = []
                if day is None or d != day:
                    day, day_seq = d, seq
                newest = m.id
                if m.type in KEPT_MESSAGES:
                    kept.append(m)
            if msgs:
                after = int(msgs[-1].id)
            if len(msgs) < PAGE:
                yield _Day(day, tuple(kept), day_seq if day is not None else seq, False, newest)
                return
            await self.store.renew(self.deps.lease)
            self.deps.deadline.at_boundary()

    def _write(
        self, unit: UnitKind, room: Room, day: date, messages: tuple[Message, ...], seq: int
    ) -> DayWrite:
        """The day's write, its record rendered in the write's transaction under the scrub
        gate; none when it keeps no message."""
        lease = self.deps.lease
        at = DayOf(lease.tenant, lease.source, room, day)
        render = partial(day_record, at, messages) if messages else None
        return DayWrite(unit, room.key, room.channel_id, day, seq, render)

    async def _commit(self, write: DayWrite) -> None:
        info = {"room": write.room, "day": write.day, "unit": write.unit}
        await self.deps.pause("commit", info)
        await self.store.commit_day(self.deps.lease, write)
        await self.deps.pause("committed", info)

    async def _scan(
        self,
        room: Room,
        pos: Position | None,
        *,
        thread: str | None = None,
        listed: str | None = None,
        backfill: bool = False,
    ) -> None:
        """A room in order from its last committed day (or the day it was made), one day on: the
        day it resumes at is read again first, and the unit ends at the next day, at the room's
        end, or at a refusal. The days between that hold nothing now are deleted. The last day
        writes the newest message the scan proves it read through: it began after this run's
        inventory answered and read to the room's end, so the later of the newest id read and
        `listed` (the room's newest message in that inventory, None when it did not list the
        room). Discord keeps a deleted newest message's id as the channel's newest."""
        resume = pos.committed_day if pos is not None else None
        start = resume or max(FIRST_DAY, day_of(room.channel_id))
        seq = await self.store.next_seq()  # before every request this unit makes
        prev: date | None = None
        try:
            async with aclosing(self._read_days(room, start, backfill=backfill)) as days:
                async for got in days:
                    if got.day is None:
                        await self._commit(
                            replace(
                                self._write("scan", room, start, (), got.seq),
                                empty_between=(start, start),
                                head=_newest(got.head, listed),
                                thread_done=thread,
                                last=True,
                                position_only=resume is None,
                            )
                        )
                        return
                    write = replace(
                        self._write("scan", room, got.day, got.messages, got.seq),
                        empty_between=scan_gap(prev, start, got.day),
                        head=None if got.closed else _newest(got.head, listed),
                        thread_done=None if got.closed else thread,
                        last=not got.closed,
                        intermediate=got.day == resume and got.closed,
                    )
                    await self._commit(write)
                    if not write.intermediate:
                        return
                    prev = got.day
        except Gone:
            await self.store.delete_room(self.deps.lease, room.channel_id, room.key, before=seq)
        except Refused as error:
            at = prev + timedelta(days=1) if prev else start

            async def record() -> None:
                lease = self.deps.lease
                if thread is None:
                    await self.store.refused_mark(lease, room.channel_id, at, "edit", before=seq)
                else:  # a found thread stays pending, and its row says it was refused
                    await self.store.refused_pending(lease, thread)

            await self._refusal(error, room, record)

    async def _refusal(
        self, error: Refused, room: Room, record: Record, *, again: PendingThread | None = None
    ) -> None:
        """A read Discord refused, in a scan, a reread, a walk or the re-check: no access
        makes the room `cannot_read` (`again`: a thread to read again); any other refusal, the
        path's own record of it. Either way the room is skipped for the rest of the run."""
        if isinstance(error, NoAccess):
            await self._cannot_read(room.channel_id, room.key, error.reason, again=again)
            return
        await record()
        self.skip.add(room.channel_id)

    async def _cannot_read(
        self,
        channel: str,
        key: RoomKey,
        reason: CannotReadReason,
        *,
        again: PendingThread | None = None,
    ) -> None:
        """Discord said the bot has no access to the room: it is `cannot_read`, nothing else
        is written for it, and it is skipped for the rest of the run."""
        await self.store.cannot_read(self.deps.lease, channel, key, reason, again=again)
        self.skip.add(channel)

    async def _one_day(self, room: Room, day: date) -> tuple[Message, ...]:
        """One day read again: its kept messages now (none when it holds nothing)."""
        return (await self._days_through(room, day, day)).get(day, ())

    async def _days_through(
        self, room: Room, day: date, through: date
    ) -> dict[date, tuple[Message, ...]]:
        """The days from `day` to `through` read again: each that keeps a message, with them."""
        days = self._read_days(room, day, stop_after=through)
        return {d.day: d.messages async for d in days if d.day is not None}

    async def _reread(self, mark: Mark, inv: Inventory) -> None:
        """A day mark: the day read again, or the mark consumed when nothing of it is kept."""
        room = await self._room_of(mark.channel_id, inv)
        seq = await self.store.next_seq()
        lease = self.deps.lease
        if room is None:
            await self.store.consume(
                lease, mark.channel_id, mark.day, seq, frozenset({"edit", "delete"})
            )
            return
        try:
            messages = await self._one_day(room, mark.day)
        except Gone:
            await self.store.delete_room(lease, room.channel_id, room.key, before=seq)
            return
        except Refused as error:
            refuse = self.store.refused_mark
            mark_it = partial(refuse, lease, mark.channel_id, mark.day, mark.kind, before=seq)
            await self._refusal(error, room, mark_it)
            return
        await self._commit(self._write("mark", room, mark.day, messages, seq))

    async def _walk(self, mark: Mark, inv: Inventory) -> None:
        """A whole room's mark: every stored day after `walked_through`, one a unit."""
        lease = self.deps.lease
        if mark.walk_seq is None:
            await self.store.walk_restart(lease, mark)
            return
        room = await self._room_of(mark.channel_id, inv)
        day = await self.store.next_stored_day(lease, mark.channel_id, mark.walked_through)
        if room is None or day is None:
            if await self.store.walk_end(lease, mark) == "ask":
                await self._walk_asks(mark, room)
            return
        seq = await self.store.next_seq()
        try:
            messages = await self._one_day(room, day)
        except Gone:
            await self.store.delete_room(lease, room.channel_id, room.key, before=seq)
            return
        except Refused as error:
            refuse = self.store.refused_mark
            mark_it = partial(refuse, lease, room.channel_id, mark.day, mark.kind, before=seq)
            await self._refusal(error, room, mark_it)
            return
        await self._commit(replace(self._write("walk", room, day, messages, seq), walk=mark.kind))

    async def _walk_asks(self, mark: Mark, room: Room | None) -> None:
        """A whole-room delete walked to its end while rooms under it (a forum's posts) still
        hold days (`Store.walk_end`): the room asked for by its id. 10003 deletes it with
        them; any other refusal, a malformed answer too, keeps the mark, refused, its days
        hidden, and the room is asked nothing more this run; the room's own answer ends the
        walk."""
        lease = self.deps.lease
        key = discord_room(self.guild, mark.channel_id) if room is None else room.key
        seq = await self.store.next_seq()
        try:
            _ = await self.client.fetch(f"/channels/{mark.channel_id}", Channel)
        except Gone:
            await self.store.delete_room(lease, mark.channel_id, key, before=seq)
            return
        except Refused:
            await self.store.refused_mark(lease, mark.channel_id, mark.day, mark.kind, before=seq)
            self.store.held_this_run.add(mark.channel_id)
            return
        await self.store.walk_end(lease, mark, there=True)

    async def _rewalk_day(self, pos: Position, day: date, through: date, inv: Inventory) -> None:
        """One day of the daily re-check or the sweep, read on to `through`: a day after it
        that keeps a message, which the copy lacks, is written first, with no outcome of its
        own. Refused, the
        day's mark is written in the transaction that stamps the re-check past it
        (`CopyDebt.tla`, RefusedDay). A thread the bot cannot read gets its pending row, so a
        run reads it again once it can."""
        key = pos.room_key
        room = inv.rooms.get(key) or Room(key, holder_of(key), pos.channel_id, key, None)
        again = None
        if room.holder != key:
            parent = room.holder.rsplit(":", 1)[-1]
            again = PendingThread(
                thread_id=room.channel_id,
                parent_id=parent,
                name=room.name,
                archived_at=None,
                head=None,
            )
        seq = await self.store.next_seq()
        try:
            found = await self._days_through(room, day, through)
        except Gone:
            await self.store.delete_room(self.deps.lease, room.channel_id, room.key, before=seq)
            return
        except Refused as error:
            refused = replace(self._write("rewalk", room, day, (), seq), refused=True)
            await self._refusal(error, room, partial(self._commit, refused), again=again)
            return
        for other, messages in found.items():
            if other != day and messages:
                write = self._write("rewalk", room, other, messages, seq)
                await self._commit(replace(write, intermediate=True))
        await self._commit(self._write("rewalk", room, day, found.get(day, ()), seq))

    async def _read_held(self, held: ReviewDay) -> None:
        """An approved held day read again: found, it is written back by the one day writer,
        which ends its hold; empty or gone (10003), its approval is confirmed; refused, it stays
        held and approved, its hold counts the refusal (`Store.review_refused`) and its room
        is skipped for the rest of the run."""
        lease = self.deps.lease
        room = Room(held.room, holder_of(held.room), held.channel_id, held.room, None)
        seq = await self.store.next_seq()
        try:
            messages = await self._one_day(room, held.day)
        except Gone:
            messages = ()
        except Refused:
            self.skip.add(held.channel_id)
            await self.store.review_refused(lease, held)
            return
        if messages:
            await self._commit(self._write("mark", room, held.day, messages, seq))
        else:
            await self.store.review_gone(lease, held)

    # --- threads -----------------------------------------------------------------------

    async def _thread_gone(self, mark: Mark) -> None:
        """A thread the chat process saw deleted: 10003 deletes it and its days; a 200 queues
        it to be read again (pending), then consumes the mark; no access makes it
        `cannot_read`; any other refusal is no answer, so the mark stays, its days hidden,
        and the run holds."""
        seq = await self.store.next_seq()
        lease = self.deps.lease
        channel = mark.channel_id
        pos = (await self.store.positions_of(lease, [channel])).get(channel)
        room = discord_room(self.guild, channel) if pos is None else pos.room_key
        try:
            thread = await self.client.fetch(f"/channels/{channel}", Thread)
        except Gone:
            await self.store.delete_room(lease, channel, room, before=seq, seq=seq)
            return
        except NoAccess as err:
            await self._cannot_read(channel, room, err.reason)
            return
        except Refused:
            await self.store.refused_mark(lease, channel, mark.day, "thread_gone", before=seq)
            self.skip.add(channel)
            return
        if thread.type in PUBLIC_THREADS and thread.parent_id is not None:
            again = PendingThread(
                thread_id=thread.id,
                parent_id=thread.parent_id,
                name=thread.name,
                archived_at=thread.thread_metadata.archive_timestamp,
                head=thread.last_message_id,
            )
            await self.store.add_pending(lease, [again])
        await self.store.consume(lease, channel, None, seq, frozenset({"thread_gone"}))

    async def _list_parent(self, parent: Room, row: ParentListing) -> None:
        """One slice of a parent's archived public threads, newest first, each page's found
        threads written before the next request; then the parent's row: where the next slice
        goes on from, or, once complete, its mark, moved only by its own complete listing to
        the database's clock read before the listing's first request."""
        lease = self.deps.lease
        seq = await self.store.next_seq()
        started = row.list_started or await self.store.db_now()
        since = None if not row.full_listed or row.listed_through is None else row.listed_through
        reason: HeldReason = "paging_stuck"
        no_access: CannotReadReason | None = None
        more: datetime | None = None
        try:
            complete, more = await self._pages(parent, since, row.list_before)
        except NoAccess as err:  # the listing stays owed, and the parent's own fact is kept
            complete, reason, no_access = False, "refused", err.reason
        except Refused:
            complete, reason = False, "refused"
        except Gone:
            await self.store.delete_room(lease, parent.channel_id, parent.key, before=seq)
            return
        info = {"parent": parent.channel_id, "complete": complete, "started": started}
        await self.deps.pause("listing_done", info)
        if complete:
            await self.store.listed(lease, parent.channel_id, started)
        elif more is not None:
            await self.store.list_slice(lease, parent.channel_id, more, started)
        else:
            await self.store.hold_parent(lease, parent.channel_id, reason, no_access=no_access)
            self.held_parents.add(parent.channel_id)

    async def _pages(
        self, parent: Room, since: datetime | None, before: datetime | None
    ) -> tuple[bool, datetime | None]:
        """Up to `LIST_PAGES` pages of the listing from `before` (None: its newest): True when
        it is complete; else where the next slice goes on from, or None when paging cannot get
        past one archive instant. `since`: stop at a thread archived before it less the margin
        (None: list it all)."""
        for _ in range(LIST_PAGES):
            params = {**_LIMIT, **({"before": before.isoformat()} if before else {})}
            page = await self.client.fetch(
                f"/channels/{parent.channel_id}/threads/archived/public", ArchivedThreads, params
            )
            found: list[Thread] = []
            stop = False
            for t in page.threads:
                at = t.thread_metadata.archive_timestamp
                if since is not None and at is not None and at < since - LISTING_MARGIN:
                    stop = True
                    break
                found.append(t)
            await self._add_pending(parent, found)
            if stop or not page.has_more:
                return True, None
            last = page.threads[-1].thread_metadata.archive_timestamp if page.threads else None
            if last is None:  # more to come, and no time to ask for it from
                raise Malformed(f"/channels/{parent.channel_id}/threads/archived/public")
            # Ask from just after the last thread's instant, so threads archived at that
            # instant past this page are not skipped; a page all of that instant again
            # cannot be paged past.
            after_last = last + timedelta(milliseconds=1)
            if before is not None and after_last >= before:
                return False, None
            before = after_last
        return False, before

    async def _add_pending(self, parent: Room, found: list[Thread]) -> None:
        """Found threads, each with the head the listing saw: one never scanned is pending;
        one already copied only when its head moved since its scan, or the bot could not read
        it."""
        known = await self.store.positions_of(self.deps.lease, [t.id for t in found])
        rows = [
            PendingThread(
                thread_id=t.id,
                parent_id=parent.channel_id,
                name=t.name,
                archived_at=t.thread_metadata.archive_timestamp,
                head=t.last_message_id,
            )
            for t in found
            if t.type in PUBLIC_THREADS
            and (
                (p := known.get(t.id)) is None
                or p.state == "cannot_read"
                or p.scanned_head != t.last_message_id
            )
        ]
        await self.store.add_pending(self.deps.lease, rows)

    async def _check_parent(self, row: ParentListing) -> None:
        """An owing parent missing from the readable rooms, asked for by its id: hidden and
        deleted look the same in a list. 10003 deletes it; any other answer keeps its debt,
        and no access is also kept as the parent's own fact, which hides its threads."""
        lease = self.deps.lease
        room = discord_room(self.guild, row.parent_id)
        no_access: CannotReadReason | None = None
        seq = await self.store.next_seq()
        try:
            _ = await self.client.get(f"/channels/{row.parent_id}")
        except Gone:
            await self.store.delete_room(lease, row.parent_id, room, before=seq)
            return
        except NoAccess as err:
            no_access = err.reason
        except Refused:
            pass
        await self.store.hold_parent(lease, row.parent_id, "not_readable", no_access=no_access)
        self.held_parents.add(row.parent_id)


@dataclass
class DiscordRunner:
    """`RUNNERS["discord"]`: each run's `DiscordRun`, with the bot's id asked once per
    process. `sleep` waits out a budget wait or a 429; tests give a short one."""

    bots: BotIds = field(default_factory=BotIds)
    sleep: Callable[[float], Awaitable[None]] | None = None

    def __call__(self, deps: RunDeps) -> DiscordRun:
        client = DiscordClient(
            deps.store,
            deps.lease.tenant,
            deps.token,
            deps.deadline,
            bot=self.bots.get(deps.token),
            transport=deps.transport,
        )
        if self.sleep is not None:
            client.sleep = self.sleep
        return DiscordRun(deps, client, deps.work.connection, self.bots)
