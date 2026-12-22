"""Publishes each server's room facts from our own REST read of Discord, and keeps them honest.

Facts (`daimon.core.audience_facts`) are written to the database so the scheduler and MCP
processes read them. Their only source is a reconcile: one full REST read of the server
(`audience_rest.DiscordRestReader`) turned into the room rule's inputs. The gateway cache
never decides a fact.

Each server has one owned reconcile task. Startup, the periodic pass, events and a resume
all ask the same scheduler, and asks that arrive while a read runs share one more read
after it. The reader's work is ours, so a disconnect can cancel it, and the server's slot
frees only once the task has ended. discord.py's HTTP client is never used or cancelled.

Facts fail closed. A member, role, channel, overwrite or owner change is taken from the
gateway's raw events (`watch_gateway`), before discord.py parses them, so a member missing
from its cache still counts and no handler's await can come first. Each event is folded
(`audience_fold`) into the server's basis: the inputs of the newest published read, with
the events since, and the bot's own id from the cached server. An event that leaves the
basis as it was (a nickname, a role's colour) changes nothing, even while nothing is
published: the basis is kept across a withdrawal, so harmless events cannot keep a server
unknown. An event that moves it closes at once, in place, the rooms it closes, by a write
that may only close (`tighten`), made off the gateway's path. When the read that follows
would open any room instead (`opens`: a fact of a stored row, or a room with no row), the
whole server is made unknown and a fresh read is asked for, so a reader waits for that read
rather than taking the old closed answer. An early reconcile always follows. Every room of
the server is made unknown at once instead when the event cannot be folded with certainty
(among them every event that may change which rooms the bot itself sees), when there is no
basis or no set this process published and still stands behind, when the server is not
cached or not tracked, when the close fails, and for every event of a server the shadow
stopped (below). The
server becoming unavailable and a disconnect also make every room unknown, and drop the
basis. Each change also advances the server's change count (and a disconnect the epoch).
A reconcile whose read was crossed by a change publishes nothing, unless every event that
came during the read states what the read itself saw. Every update event of a read is
recorded (the last per entity), also one that changes nothing against the basis: the read
may have fetched older data. Any other change blocks the read. The check is made again
inside the publishing transaction, after its last await before the commit, and once more
after the commit, which withdraws facts that an event during the commit contradicts.
Between a disconnect and the next ready or resume nothing is read or published. Thread
events only ask for a reconcile, since a thread's facts come from its parent's.

The process that holds the gateway renews `fresh_until` so a crashed bot cannot leave
facts that look current. Renewal runs on its own, never waits for a reconcile, and treats
each server apart with a bounded database wait. It stops at every change until the next
publish, so facts a change touched lapse within `FRESH_FOR_S` when no read publishes. It
never pushes validity past the start of the read the facts came from plus
`RECONCILE_LIMIT_S`; a reconcile every `RECONCILE_EVERY_S` keeps that limit ahead, so one
failed read does not expire facts.

A server with no internal roles gets no facts.

Where Spaces is Report only or On, each publish also writes the raw
facts the read states (`audience_raw`), in the same transaction and for the same
generation, and each audience event since is applied to them as a single change, in order,
by the server's one raw-facts writer. The switches are read before the publishing
transaction, in their own bounded one: a switch not read in time counts as Off for that
publish. A publish drops the changes that came before its read began, which the read already
states, and applies on top of its set every update event that came during the read: the
read may have fetched older values than the event (a time-out's end, which the room rule
does not compare), and the writer may have applied it already. A lost single change makes
the stored set stale (`stale_raw_facts`) until the read it asks for writes a whole set. With
both Off nothing of this runs.

A shadow (`audience_shadow`) measures, writing nothing, whether folding every audience
event into the last read agrees with the next one. The tap only hands it the event. A read
that disagrees with the folded events in any room, in either direction, proves a lost
event or a wrong fold: that server then takes the whole-server withdrawal for every later
event until the process restarts (`discord.audience.in_place_stopped`). A read that could
not be compared (the measurement failed, was skipped, or did not keep every event) stops
the server in the same way. Without the shadow no event is applied in place.
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections import defaultdict
from collections.abc import AsyncIterator, Callable, Iterable, Mapping, MutableMapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import structlog
from daimon.adapters.discord._guild_identity import tenant_of
from daimon.adapters.discord.audience_fold import (
    AudienceBasis,
    RoomRow,
    Unfoldable,
    fold,
    opens,
    rows_of,
    tighten,
)
from daimon.adapters.discord.audience_raw import (
    RawChange,
    raw_change,
    raw_facts_of,
    raw_facts_wanted,
)
from daimon.adapters.discord.audience_rest import (
    DiscordRestReader,
    GuildSnapshot,
    ParsedScan,
    ReadFailed,
    rooms_from_snapshot,
)
from daimon.adapters.discord.audience_shadow import ShadowFold, ShadowReport
from daimon.adapters.discord.signed_events import (
    ScanTicket,
    SignedObservationHandle,
    WriterState,
    guard_observation,
    observed_write,
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.session_fence_retry import FenceUnavailable
from daimon.core.stores import audience_facts as facts_store
from daimon.core.stores import discord_raw_facts as raw_store
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    load_access_policy,
    lock_policy_writes_shared,
)
from daimon.core.stores.tenants import get_tenant
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

import discord

log = structlog.get_logger(__name__)

#: How long published facts stay fresh without a renewal.
FRESH_FOR_S = 180.0
#: How often the gateway owner renews them. Well inside `FRESH_FOR_S`.
RENEW_EVERY_S = 60.0
#: An event's reconcile waits this long, so a burst of events shares one read.
DEBOUNCE_S = 1.0
#: How often each server is reconciled with Discord: half the limit, so one failure is safe.
RECONCILE_EVERY_S = 300.0
#: Facts stay trusted at most this long after the start of the read they came from.
RECONCILE_LIMIT_S = 600.0
#: The longest one database step (a publish, a renewal, an unknown mark) may wait.
DB_WAIT_S = 10.0
#: Servers read at once.
MAX_READS = 4
#: The longest the switch read before a publish waits; past it, that publish writes no raw
#: facts and the room facts go ahead.
SWITCH_WAIT_S = 2.0

#: Gateway events that may change who sees a room. Thread events are not here: they only
#: ask for a reconcile (the bot's thread handlers), since a thread's facts are its parent's.
AUDIENCE_EVENTS = frozenset(
    {
        "GUILD_UPDATE",
        "GUILD_MEMBER_ADD",
        "GUILD_MEMBER_UPDATE",
        "GUILD_MEMBER_REMOVE",
        "GUILD_ROLE_CREATE",
        "GUILD_ROLE_UPDATE",
        "GUILD_ROLE_DELETE",
        "CHANNEL_CREATE",
        "CHANNEL_UPDATE",
        "CHANNEL_DELETE",
    }
)

_Roles = tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]]
"""The policy inputs of a server's facts: its internal roles, its team roles and the rooms
marked as team rooms. A change to any of them makes published facts stale."""
_Event = tuple[str, Mapping[str, Any]]
_Key = tuple[str, str]
#: The events that state an entity's whole audience input, and so can be compared with a read.
UPDATE_EVENTS = frozenset(
    {"GUILD_UPDATE", "GUILD_MEMBER_UPDATE", "GUILD_ROLE_UPDATE", "CHANNEL_UPDATE"}
)
#: Entities one read may record; past this the read is crossed (a safety bound only).
MAX_SEEN_KEYS = 10_000


@dataclass
class _Seen:
    """What the raw events said while one read ran."""

    events: dict[_Key, _Event] = field(default_factory=dict[_Key, _Event])
    """The last payload of each update event per (kind, entity)."""
    blocked: bool = False
    """Something that cannot be compared came: this read never publishes."""


def _key(event: str, data: Mapping[str, Any]) -> _Key | None:
    """The entity an update event is about, or None if its payload does not say."""
    raw: object
    if event == "GUILD_MEMBER_UPDATE":
        user: object = data.get("user")
        raw = cast("dict[str, object]", user).get("id") if isinstance(user, dict) else None
    elif event == "GUILD_ROLE_UPDATE":
        role: object = data.get("role")
        raw = cast("dict[str, object]", role).get("id") if isinstance(role, dict) else None
    else:  # GUILD_UPDATE, CHANNEL_UPDATE
        raw = data.get("id")
    return None if raw is None else (event, str(raw))


def _utcnow() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class _Published:
    """The facts this process last published for a server, and what they depend on."""

    generation: int
    epoch: int
    changes: int
    read_started: datetime
    roles: _Roles


@dataclass
class _Stored:
    """The set this process published for a server and still stands behind: the rows it
    wrote, kept up to date by its own closing writes, and the policy lists they came from.
    Only these rows may be closed in place."""

    guild_id: int
    generation: int
    rows: dict[str, RoomRow]
    roles: _Roles


def _own_id(guild: discord.Guild) -> str | None:
    """The bot's own user id, from the cached server. None while its own member is not
    cached: the fold then folds no change, so no room is closed in place."""
    me = guild.me
    if me is None:  # pyright: ignore[reportUnnecessaryComparison]  # the stub says Member; the cache may lack it
        return None
    return str(me.id)


def _rows(basis: AudienceBasis, roles: _Roles) -> dict[str, RoomRow]:
    """The rows a read with the basis's inputs would publish. The room rule: about 0.2 s on
    a large server, so it runs in a worker thread."""
    return rows_of(
        basis.rooms(internal_role_ids=roles[0], team_role_ids=roles[1], team_room_ids=roles[2])
    )


#: Why the shadow gave an interval up when the sync itself lost events there, and has
#: already dropped the server's basis and stored set (`mark_unknown`, `disconnected`).
_SYNC_LOST = frozenset({"unavailable", "disconnect"})


def _stop_reason(report: ShadowReport) -> str | None:
    """Why this report stops a server's in-place updates, or None."""
    if report.status == "compared":
        return "read_disagrees" if report.more_open or report.more_closed else None
    if report.status in ("failed", "skipped"):
        return f"measurement_{report.status}"
    if report.status == "lost" and report.lost not in _SYNC_LOST:
        return "events_not_kept"
    return None


class _Crossed(Exception):
    """A change came during the publishing transaction: roll it back."""


def watch_gateway(
    parsers: MutableMapping[str, Callable[[Any], None]],
    on_event: Callable[[str, int, Mapping[str, Any]], None],
) -> None:
    """Call `on_event(event, guild_id, data)` for each `AUDIENCE_EVENTS` payload, before
    discord.py parses it.

    `parsers` is discord.py's `ConnectionState.parsers`, which every gateway connection
    reads. Raw, so the cache cannot hide a change: discord.py dispatches no member update
    for a member it has not cached. First, so no handler's await delays the withdrawal.
    A failure here is logged and never stops the parser. A channel event with no guild
    (a direct message) is no room's."""
    for event in AUDIENCE_EVENTS:
        parse = parsers.get(event)
        if parse is None:
            continue

        def watched(
            data: Mapping[str, Any], *, event: str = event, parse: Callable[[Any], None] = parse
        ) -> None:
            try:
                raw = data.get("id") if event == "GUILD_UPDATE" else data.get("guild_id")
                if raw is not None:
                    on_event(event, int(raw), data)
            except Exception as err:
                log.exception(
                    "discord.audience.event_failed",
                    gateway_event=event,
                    err_type=type(err).__name__,
                )
            parse(data)

        parsers[event] = watched


@dataclass
class _Slot:
    """A server's one reconcile task."""

    guild: discord.Guild
    task: asyncio.Task[None] | None = None
    reading: bool = False
    """The task has captured the epoch and change count below and started its read."""
    read_epoch: int = 0
    read_changes: int = 0
    again: bool = False
    """A change came after the read started: read once more when it ends."""
    published: bool = False
    """Whether the last run published."""


class AudienceSync:
    """Writes what one REST read of each server says about its rooms."""

    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        *,
        reader: DiscordRestReader | None = None,
        clock: Callable[[], datetime] = _utcnow,
        fresh_for_s: float = FRESH_FOR_S,
        renew_every_s: float = RENEW_EVERY_S,
        debounce_s: float = DEBOUNCE_S,
        reconcile_every_s: float = RECONCILE_EVERY_S,
        reconcile_limit_s: float = RECONCILE_LIMIT_S,
        db_wait_s: float = DB_WAIT_S,
        max_reads: int = MAX_READS,
        switch_wait_s: float = SWITCH_WAIT_S,
        shadow: bool = True,
        in_place: bool = True,
        signed_observer: SignedObservationHandle | None = None,
    ) -> None:
        self._sessionmaker = sessionmaker
        self._reader = reader
        self._signed_observer = signed_observer
        self._clock = clock
        self._fresh_for = timedelta(seconds=fresh_for_s)
        self._renew_every_s = renew_every_s
        self._debounce_s = debounce_s
        self._reconcile_every = timedelta(seconds=reconcile_every_s)
        self._reconcile_limit = timedelta(seconds=reconcile_limit_s)
        self._db_wait_s = db_wait_s
        self._reads = asyncio.Semaphore(max_reads)
        self._switch_wait_s = switch_wait_s
        # Bumped at each disconnect, so a read that began before it never lands after.
        self._epoch = 0
        # False from a disconnect to the next ready or resume: events are being lost, so
        # nothing is read or published.
        self._connected = True
        # Per server, bumped by every change that may alter who sees a room.
        self._changes: defaultdict[uuid.UUID, int] = defaultdict(int)
        # Servers whose facts this process published and still renews.
        self._published: dict[uuid.UUID, _Published] = {}
        # What each server's newest published read said, with the events since folded in;
        # kept after a withdrawal. Dropped when events may have been lost or one cannot be
        # folded with certainty.
        self._basis: dict[uuid.UUID, AudienceBasis] = {}
        # Whether an event may close rooms in place (it needs the shadow's guard), the sets
        # it may close, and the servers whose reads once disagreed with their folded events:
        # every event of theirs withdraws the whole server until the process restarts.
        self._in_place = in_place and shadow
        self._stored: dict[uuid.UUID, _Stored] = {}
        self._stopped: set[uuid.UUID] = set()
        # Servers with rooms to close in place, and the one closing task each.
        self._closing_due: set[uuid.UUID] = set()
        self._closers: dict[uuid.UUID, asyncio.Task[None]] = {}
        # Per server, what the raw events said since its current read began.
        self._seen: dict[uuid.UUID, _Seen] = {}
        # Servers with internal roles at the last pass: events reconcile only these.
        self._tracked: set[uuid.UUID] = set()
        self._slots: dict[uuid.UUID, _Slot] = {}
        self._locks: dict[uuid.UUID, asyncio.Lock] = {}
        # Servers whose rooms must be written unknown, and the one writer each.
        self._unknown_due: set[uuid.UUID] = set()
        self._unknown_failed: set[uuid.UUID] = set()
        self._writers: dict[uuid.UUID, asyncio.Task[None]] = {}
        # Measures whether folding events agrees with each read (`audience_shadow`). It
        # only reads what it is handed here and writes nothing; its reports stop in-place
        # updates of a server whose read disagreed.
        self._shadow = (
            ShadowFold(on_report=self._measured if self._in_place else None) if shadow else None
        )
        # Per server, the guild id and the cause of the first change since its last
        # unknown write: logged once when that write withdraws a published set.
        self._withdraw_cause: dict[uuid.UUID, tuple[int, str]] = {}
        # Servers whose last publish wrote raw facts (`audience_raw`), with its generation:
        # only these take single changes. Each one's changes waiting, in order, with the
        # count when each came, and the one writer each.
        self._raw: dict[uuid.UUID, int] = {}
        self._raw_due: dict[uuid.UUID, list[tuple[int, RawChange]]] = {}
        self._raw_count = 0
        self._raw_writers: dict[uuid.UUID, asyncio.Task[None]] = {}

    # --- what the bot calls ---------------------------------------------------------

    def schedule(self, guild: discord.Guild) -> None:
        """A change may have altered who sees a room: every room of the server is unknown
        now, and a reconcile follows shortly."""
        self._changed(tenant_of(guild.id), guild, guild_id=guild.id, cause="change")

    def gateway_event(
        self, event: str, guild_id: int, data: Mapping[str, Any], guild: discord.Guild | None
    ) -> None:
        """One raw `AUDIENCE_EVENTS` payload (see `watch_gateway`). Nothing happens when it
        leaves the basis as it was. Otherwise it is folded in, the rooms it closes are closed
        in place and a read follows, or, when that is not safe or the read would open a
        room, the server's facts are withdrawn. `guild` is the cached server, if any;
        without it the facts are still withdrawn, and the next tick reads."""
        tenant_id = tenant_of(guild_id)
        if tenant_id in self._raw:
            self._queue_raw(tenant_id, event, data)  # never raises
        if self._shadow is not None:
            self._shadow.event(tenant_id, event, data, self._clock)  # appends only; never raises
        benign = self._note(tenant_id, event, data)
        basis = self._basis.get(tenant_id)
        if basis is not None:
            after = fold(basis, event, data, now=self._clock())
            if after is basis:
                return
            if isinstance(after, Unfoldable):
                del self._basis[tenant_id]
            else:
                self._basis[tenant_id] = after
                if guild is not None and self._closes_in_place(tenant_id):
                    self._changed_in_place(tenant_id, guild, benign=benign)
                    return
        self._changed(tenant_id, guild, guild_id=guild_id, cause=event, benign=benign)

    def _closes_in_place(self, tenant_id: uuid.UUID) -> bool:
        """Whether an event the basis took may close this server's rooms in place: a set this
        process published still stands, the server is tracked, the gateway is connected and
        the shadow has not stopped the server. Else the whole server is withdrawn."""
        return (
            self._in_place
            and self._connected
            and tenant_id in self._tracked
            and tenant_id in self._stored
            and tenant_id not in self._stopped
        )

    def _measured(self, tenant_id: uuid.UUID, report: ShadowReport) -> None:
        """The shadow compared a published read with the events folded since the last one.
        Any room where they disagree, in either direction, proves a lost event or a wrong
        fold: the server stops in-place updates until the process restarts. So does a read
        that was not compared (the measurement failed, was skipped, or did not keep every
        event): nothing then vouches for the fold. A disconnect and an unavailable server
        are not that: the sync dropped its own basis and set with them."""
        why = _stop_reason(report)
        if why is None:
            return
        if tenant_id in self._stopped:
            return
        self._stopped.add(tenant_id)
        slot = self._slots.get(tenant_id)
        log.warning(
            "discord.audience.in_place_stopped",
            guild_id=None if slot is None else str(slot.guild.id),
            why=why,
            more_open=report.more_open,
            more_closed=report.more_closed,
        )

    def _note(self, tenant_id: uuid.UUID, event: str, data: Mapping[str, Any]) -> bool:
        """Record an event for the read that is running, even one that changes nothing
        against the basis: the read may have seen older data. Whether the event can be
        compared with a read; if not, that read is blocked."""
        key = _key(event, data) if event in UPDATE_EVENTS else None
        slot = self._slots.get(tenant_id)
        if slot is None or not slot.reading:
            return key is not None
        seen = self._seen.setdefault(tenant_id, _Seen())
        if key is None or (key not in seen.events and len(seen.events) >= MAX_SEEN_KEYS):
            seen.blocked = True
            return False
        seen.events[key] = (event, data)
        return True

    def refresh(self, guild: discord.Guild) -> None:
        """A thread was created or changed: reconcile soon, without withdrawing the facts.
        A thread's facts are its parent's, so no room's audience moved."""
        self._request(guild, fresh=True, delay=self._debounce_s)

    def request_reconcile(self, guild: discord.Guild) -> None:
        """Reconcile now unless a read that can still publish is under way: the server was
        joined or came back, or its member list reloads."""
        self._request(guild, fresh=False)

    async def mark_unknown(self, guild: discord.Guild) -> None:
        """The server is unavailable: every room is unknown until a reconcile after it
        returns."""
        tenant_id = tenant_of(guild.id)
        self._basis.pop(tenant_id, None)  # events may have been lost
        if self._shadow is not None:
            self._shadow.lose(tenant_id, "unavailable")
        self._invalidate(tenant_id, guild_id=guild.id, cause="guild_unavailable")
        await self._wait_writers([tenant_id])

    def connected(self) -> None:
        """A ready or a resume: events arrive again, so reads may start and publish."""
        self._connected = True

    async def disconnected(self, guilds: Iterable[discord.Guild]) -> None:
        """The gateway closed: events are lost until it resumes, so every room is unknown.
        Our own reads are cancelled, and each slot frees once its task has ended. Until
        `connected`, no read starts and none publishes."""
        self._connected = False
        self._epoch += 1
        self._published.clear()
        self._basis.clear()
        self._stored.clear()
        self._raw.clear()  # events are lost: only a whole set may follow
        raw_due = tuple(self._raw_due) if self._signed_observer is not None else ()
        self._raw_due.clear()
        for tenant_id in raw_due:
            self._signed_writer(tenant_id, raw=0)
        if self._shadow is not None:
            self._shadow.lose_all("disconnect")
        running = [slot.task for slot in self._slots.values() if slot.task is not None]
        for slot in self._slots.values():
            slot.again = False
        for task in running:
            task.cancel()
        await asyncio.gather(*running, return_exceptions=True)
        tenants: list[uuid.UUID] = []
        for guild in guilds:
            tenants.append(tenant_id := tenant_of(guild.id))
            self._invalidate(tenant_id, guild_id=guild.id, cause="gateway_disconnected")
        await self._wait_writers(tenants)

    async def resumed(self, guilds: Iterable[discord.Guild]) -> None:
        """The gateway resumed, and events missed meanwhile may be lost: reconcile each
        server. Returns at once; the reads run in their own tasks."""
        self.connected()
        for guild in guilds:
            self._request(guild, fresh=True)

    async def reconcile(self, guild: discord.Guild) -> bool:
        """Ask for a fresh read of the server and wait for it. Whether it published."""
        if not self._connected:
            return False
        tenant_id = tenant_of(guild.id)
        self._request(guild, fresh=True)
        slot = self._slots[tenant_id]
        while slot.task is not None:
            await asyncio.wait({slot.task})
        return slot.published

    async def settle(self) -> None:
        """Wait for every reconcile, closing write and unknown mark. For tests and shutdown."""
        while True:
            tasks = [s.task for s in self._slots.values() if s.task is not None]
            tasks += self._writers.values()
            tasks += self._closers.values()
            tasks += self._raw_writers.values()
            if not tasks:
                return
            # Not gather: on finished tasks it never yields, so a slot is never freed.
            done, _ = await asyncio.wait(tasks)
            for task in done:
                if not task.cancelled():
                    task.exception()  # retrieved: settling does not report failures

    async def run(self, guilds: Callable[[], Iterable[discord.Guild]]) -> None:
        """Tick at once, then every `RENEW_EVERY_S`, until cancelled. Started by the
        process that holds the gateway, at ready and at resume."""
        while True:
            try:
                await self.tick(guilds())
            except asyncio.CancelledError:
                raise
            except Exception as err:  # one bad tick must not end renewal: facts would lapse
                log.exception("discord.audience.tick_failed", err_type=type(err).__name__)
            await asyncio.sleep(self._renew_every_s)

    async def tick(self, guilds: Iterable[discord.Guild]) -> None:
        """One maintenance pass: renew first, then ask for the reconciles that are due.

        Due: a server with internal roles that has no published facts, whose facts were
        read a full interval ago, or whose policy roles changed. Asking never waits for
        the read."""
        by_tenant = {tenant_of(guild.id): guild for guild in guilds}
        await self._renew(by_tenant)
        for tenant_id in list(self._unknown_failed):
            self._signed_invalidate(tenant_id, "retirement")
            self._unknown_due.add(tenant_id)
            self._start_writer(tenant_id)
        read = await asyncio.gather(*(self._read_roles(t) for t in by_tenant))
        now = self._clock()
        for (tenant_id, guild), roles in zip(by_tenant.items(), read, strict=True):
            if roles is None:
                continue  # unreadable: its facts stand to their limit; the next tick retries
            if not roles[0]:
                if tenant_id in self._tracked or tenant_id in self._published:
                    self._invalidate(tenant_id, guild_id=guild.id, cause="no_internal_roles")
                self._tracked.discard(tenant_id)
                continue
            self._tracked.add(tenant_id)
            if guild.unavailable:
                continue
            published = self._published.get(tenant_id)
            if (
                published is None
                or published.roles != roles
                or now - published.read_started >= self._reconcile_every
            ):
                self._request(guild, fresh=False)

    async def _read_roles(self, tenant_id: uuid.UUID) -> _Roles | None:
        """One server's policy role lists, in its own bounded transaction; None if it
        cannot be read, which holds back no other server."""
        try:
            async with asyncio.timeout(self._db_wait_s), self._sessionmaker.begin() as session:
                return await _policy_roles(session, tenant_id)
        except (SQLAlchemyError, AccessPolicyUnreadable, TimeoutError) as err:
            log.warning(
                "discord.audience.policy_read_failed",
                tenant_id=str(tenant_id),
                err_type=type(err).__name__,
            )
            return None

    # --- the scheduler ----------------------------------------------------------------

    def _changed(
        self,
        tenant_id: uuid.UUID,
        guild: discord.Guild | None,
        *,
        guild_id: int,
        cause: str,
        benign: bool = False,
    ) -> None:
        self._invalidate(tenant_id, guild_id=guild_id, cause=cause, benign=benign)
        if guild is not None and tenant_id in self._tracked:
            self._request(guild, fresh=True, delay=self._debounce_s)

    def _changed_in_place(
        self, tenant_id: uuid.UUID, guild: discord.Guild, *, benign: bool
    ) -> None:
        """A change the basis took with certainty, with the same crossing and renewal rules
        as `_invalidate`: the rooms it closes are closed in place, or, when the read asked
        for here would open a room, the whole server is withdrawn (`_close_once`)."""
        self._changes[tenant_id] += 1
        slot = self._slots.get(tenant_id)
        if slot is not None and slot.reading and not benign:
            self._seen.setdefault(tenant_id, _Seen()).blocked = True
        self._published.pop(tenant_id, None)  # no renewal: with no read, the facts lapse
        self._closing_due.add(tenant_id)
        self._start_closer(tenant_id)
        self._request(guild, fresh=True, delay=self._debounce_s)

    def _request(self, guild: discord.Guild, *, fresh: bool, delay: float = 0.0) -> None:
        """Start the server's reconcile, or, when `fresh` and a read is already under way,
        read once more after it. Nothing while disconnected."""
        if not self._connected:
            return
        tenant_id = tenant_of(guild.id)
        slot = self._slots.get(tenant_id)
        if slot is None:
            slot = self._slots[tenant_id] = _Slot(guild)
        slot.guild = guild
        if slot.task is not None:
            crossed = (slot.read_epoch, slot.read_changes) != (
                self._epoch,
                self._changes[tenant_id],
            )
            if slot.reading and (fresh or crossed):
                slot.again = True
            return
        self._start(tenant_id, slot, delay)

    def _start(self, tenant_id: uuid.UUID, slot: _Slot, delay: float) -> None:
        slot.reading = False
        slot.task = task = asyncio.create_task(
            self._run_slot(slot, delay), name="discord.audience_reconcile"
        )
        task.add_done_callback(lambda done: self._slot_done(tenant_id, slot, done))

    def _slot_done(self, tenant_id: uuid.UUID, slot: _Slot, done: asyncio.Task[None]) -> None:
        if slot.task is not done:
            return
        slot.task = None
        slot.reading = False
        if not done.cancelled() and (err := done.exception()) is not None:
            log.error("discord.audience.reconcile_crashed", err_type=type(err).__name__)
        if slot.again:
            slot.again = False
            self._start(tenant_id, slot, 0.0)

    async def _run_slot(self, slot: _Slot, delay: float) -> None:
        slot.published = False
        if delay:
            await asyncio.sleep(delay)
        async with self._reads:
            tenant_id = tenant_of(slot.guild.id)
            slot.read_epoch, slot.read_changes = self._epoch, self._changes[tenant_id]
            self._seen[tenant_id] = _Seen()
            slot.reading = True
            slot.published = await self._reconcile_once(
                slot.guild, epoch=slot.read_epoch, changes=slot.read_changes
            )

    async def _reconcile_once(self, guild: discord.Guild, *, epoch: int, changes: int) -> bool:
        tenant_id = tenant_of(guild.id)
        if guild.unavailable:
            return False
        if self._reader is None:
            log.warning(
                "discord.audience.reconcile_failed", guild_id=str(guild.id), why="no_reader"
            )
            return False
        started = self._clock()
        raw_since = self._raw_count  # changes up to here are in what the read states
        observer = self._signed_observer
        ticket = None
        try:
            if observer is not None:
                ticket = guard_observation(
                    observer, lambda: observer.take_ready_allocation(guild.id, tenant_id)
                )
            try:
                if observer is not None and ticket is not None:
                    h, q = observer, ticket

                    def on_parsed(parsed_scan: ParsedScan) -> None:
                        guard_observation(h, lambda: h.parsed(q, parsed_scan))

                    snapshot = await self._reader.read(guild.id, now=started, on_parsed=on_parsed)
                else:
                    snapshot = await self._reader.read(guild.id, now=started)
            except ReadFailed as err:
                log.warning(
                    "discord.audience.reconcile_failed", guild_id=str(guild.id), why=err.reason
                )
                return False
            accepted = await self._publish(
                guild,
                tenant_id,
                snapshot,
                epoch=epoch,
                changes=changes,
                started=started,
                raw_since=raw_since,
                ticket=ticket,
            )
            if accepted:
                ticket = None
            return accepted
        finally:
            if observer is not None and ticket is not None:
                outstanding = ticket
                guard_observation(observer, lambda: observer.abandon(outstanding))

    # --- the database -----------------------------------------------------------------

    def _lock(self, tenant_id: uuid.UUID) -> asyncio.Lock:
        return self._locks.setdefault(tenant_id, asyncio.Lock())

    @contextlib.asynccontextmanager
    async def _step(self, tenant_id: uuid.UUID) -> AsyncIterator[AsyncSession]:
        """One server's database step under its lock, bounded by `DB_WAIT_S` from the
        moment it starts to wait. No Discord call runs inside one."""
        async with (
            asyncio.timeout(self._db_wait_s),
            self._lock(tenant_id),
            observed_write(self._sessionmaker, self._signed_observer) as session,
        ):
            await session.execute(
                text(f"SET LOCAL lock_timeout = {max(1, int(self._db_wait_s * 500))}")
            )
            yield session

    def _current(
        self, tenant_id: uuid.UUID, epoch: int, changes: int, fresh: AudienceBasis | None = None
    ) -> bool:
        """No disconnect and no change since the read began. With `fresh` (the read's own
        inputs) the count does not decide: the read stands if nothing it cannot compare
        came and every update event it saw (the last per entity, changing anything or not)
        states what the read saw: folding it into `fresh` changes nothing."""
        if not self._connected or epoch != self._epoch:
            return False
        if fresh is None:
            return changes == self._changes[tenant_id]
        seen = self._seen.get(tenant_id)
        if seen is None or seen.blocked:
            return False
        now = self._clock()
        return all(fold(fresh, e, d, now=now) is fresh for e, d in seen.events.values())

    async def _publish(
        self,
        guild: discord.Guild,
        tenant_id: uuid.UUID,
        snapshot: GuildSnapshot,
        *,
        epoch: int,
        changes: int,
        started: datetime,
        raw_since: int = 0,
        ticket: ScanTicket | None = None,
    ) -> bool:
        """Write the read's facts, unless a change crossed it, it is too old or the
        policy moved. Whether a full set was written.

        A change can come during any await of the transaction. So the count is checked
        again after the last one, just before the commit, and a crossed write is rolled
        back: no reader ever sees it. A change during the commit itself comes after the
        facts were decided; when the read cannot vouch for it, the facts are withdrawn
        right after the commit, and that unknown mark waits on this server's lock and lands
        next (a window of one commit plus one withdrawal write, not closed by a lock across
        processes)."""
        raw_entered = False
        retirement_entered = False
        uncertainty_reported = False
        try:
            try:
                fresh = AudienceBasis.of(snapshot, own_id=_own_id(guild))
                raw = await self._raw_wanted(tenant_id)
                try:
                    async with self._step(tenant_id) as session:
                        if not self._current(tenant_id, epoch, changes, fresh) or guild.unavailable:
                            raise _Crossed
                        now = self._clock()
                        limit = started + self._reconcile_limit
                        if now >= limit:
                            log.warning("discord.audience.read_too_old", guild_id=str(guild.id))
                            return False
                        tenant = await get_tenant(session, tenant_id)
                        if tenant is None or tenant.archived_at is not None:
                            return False
                        policy = await load_access_policy(session, tenant_id=tenant_id)
                        roles = _roles_of(policy)
                        if not policy.internal_role_ids:
                            retirement_entered = True
                            self._signed_invalidate(tenant_id, "retirement")
                            self._signed_writer(tenant_id, retirement=1)
                            self._published.pop(tenant_id, None)
                            self._stored.pop(tenant_id, None)
                            await facts_store.retire_facts(session, tenant_id=tenant_id, now=now)
                            return False
                        rooms = rooms_from_snapshot(
                            snapshot,
                            internal_role_ids=roles[0],
                            team_role_ids=roles[1],
                            team_room_ids=roles[2],
                        )
                        # The only place the policy fence is held, and only to the end of this
                        # transaction: a policy write cannot commit between the role lists and
                        # marked rooms checked here and the facts written from them. A busy fence
                        # or a change to either retires the facts.
                        try:
                            await lock_policy_writes_shared(session, tenant_id=tenant_id)
                        except FenceUnavailable:
                            retirement_entered = True
                            self._signed_invalidate(tenant_id, "retirement")
                            self._signed_writer(tenant_id, retirement=1)
                            return await self._retire_stale(
                                session, tenant_id, now, why="policy_busy"
                            )
                        if await _policy_roles(session, tenant_id) != roles:
                            retirement_entered = True
                            self._signed_invalidate(tenant_id, "retirement")
                            self._signed_writer(tenant_id, retirement=1)
                            return await self._retire_stale(
                                session, tenant_id, now, why="roles_changed"
                            )
                        generation = await facts_store.publish_facts(
                            session,
                            tenant_id=tenant_id,
                            rooms=rooms,
                            now=now,
                            fresh_until=min(now + self._fresh_for, limit),
                        )
                        replay = self._raw_replay(tenant_id) if raw else None
                        raw = replay is not None
                        if replay is not None:
                            raw_entered = True
                            self._signed_writer(tenant_id, raw=1)
                            await raw_store.replace_raw_facts(
                                session,
                                tenant_id=tenant_id,
                                facts=raw_facts_of(snapshot),
                                generation=generation,
                                now=now,
                            )
                            if replay:
                                self._signed_writer(tenant_id, raw=0)
                            for change in replay:
                                await change(session, tenant_id)
                        if not self._current(tenant_id, epoch, changes, fresh) or guild.unavailable:
                            raise _Crossed  # rolls the write back
                except _Crossed:
                    log.info("discord.audience.read_crossed", guild_id=str(guild.id))
                    return False
                except (SQLAlchemyError, AccessPolicyUnreadable, TimeoutError) as err:
                    self._signed_invalidate(tenant_id, "commit_uncertain")
                    uncertainty_reported = True
                    self._published.pop(tenant_id, None)
                    self._stored.pop(tenant_id, None)
                    log.warning(
                        "discord.audience.publish_failed",
                        guild_id=str(guild.id),
                        err_type=type(err).__name__,
                    )
                    self._unknown_due.add(tenant_id)
                    self._start_writer(tenant_id)
                    return False
            except BaseException:
                if not uncertainty_reported:
                    self._signed_invalidate(tenant_id, "commit_uncertain")
                raise
        finally:
            if raw_entered:
                self._signed_writer(tenant_id, raw=-1)
            if retirement_entered:
                self._signed_writer(tenant_id, retirement=-1)

        try:
            self._raw_published(tenant_id, wrote=raw, generation=generation, since=raw_since)
            # A change during the commit comes after the last check. When the read cannot
            # vouch for it, the facts just committed are older than the change: withdraw them
            # here. An event folded in place withdrew nothing, and one that changed nothing
            # against the basis neither. The withdrawal waits for this transaction's lock and
            # runs the moment it is released, with no debounce. Nothing renews facts a change
            # has crossed, so they are visible for at most one commit plus one withdrawal
            # write. Otherwise the read's inputs become the basis and its rows the set that
            # events may close in place.
            if not self._current(tenant_id, epoch, changes, fresh):
                self._signed_invalidate(tenant_id, "commit_uncertain")
                uncertainty_reported = True
                self._invalidate(tenant_id, guild_id=guild.id, cause="read_crossed")
                log.info("discord.audience.read_crossed", guild_id=str(guild.id))
                return False
            self._basis[tenant_id] = fresh
            self._stored[tenant_id] = _Stored(guild.id, generation, rows_of(rooms), roles)
            if self._current(tenant_id, epoch, changes):  # else crossed during the commit
                self._published[tenant_id] = _Published(generation, epoch, changes, started, roles)
            log.info(
                "discord.audience.published",
                guild_id=str(guild.id),
                rooms=len(rooms),
                members=len(snapshot.members),
                member_pages=snapshot.member_pages,
                generation=generation,
            )
            if self._shadow is not None:  # never raises or waits: it measures in its own task
                self._shadow.published(
                    tenant_id, guild.id, snapshot, rooms, roles, own_id=fresh.own_id
                )
            observer = self._signed_observer
            if observer is not None:
                guard_observation(
                    observer,
                    lambda: observer.published(
                        tenant_id, ticket, generation, raw, roles, rooms, snapshot
                    ),
                )
            return True
        except BaseException:
            if not uncertainty_reported:
                self._signed_invalidate(tenant_id, "commit_uncertain")
            raise

    async def _raw_wanted(self, tenant_id: uuid.UUID) -> bool:
        """Whether a publish writes raw facts: Spaces is Report only or On. Read in its own
        transaction before the publishing one and bounded by
        `switch_wait_s`, so a slow or failed read never stops or delays the room facts past
        that bound; it counts as Off for this publish, and the facts already written then
        read as stale."""
        try:
            async with asyncio.timeout(self._switch_wait_s), self._sessionmaker() as session:
                tenant = await get_tenant(session, tenant_id)
                return tenant is not None and await raw_facts_wanted(
                    session, tenant_id, tenant.platform
                )
        except Exception as err:
            log.warning(
                "discord.audience.switch_unread",
                tenant_id=str(tenant_id),
                err_type=type(err).__name__,
            )
            return False

    def _raw_replay(self, tenant_id: uuid.UUID) -> list[RawChange] | None:
        """The single changes of the update events that came during the read being
        published, to apply on top of its set. They state what the read saw for every input
        of the room rule (or the publish is crossed), but not for the rest (a time-out's
        end), and the writer may already have applied them: applied again, the newest stays.
        None when one cannot be read: then the publish writes no raw facts."""
        seen = self._seen.get(tenant_id)
        changes: list[RawChange] = []
        for event, data in () if seen is None else seen.events.values():
            try:
                change = raw_change(event, data)
            except ReadFailed:
                return None
            if change is not None:
                changes.append(change)
        return changes

    def _raw_published(
        self, tenant_id: uuid.UUID, *, wrote: bool, generation: int, since: int
    ) -> None:
        """A publish committed. With raw facts, the changes that came before its read began
        are in them and are dropped, and later ones still apply. Without, no single change
        is written until a publish writes them again."""
        if not wrote:
            self._raw.pop(tenant_id, None)
            self._raw_due.pop(tenant_id, None)
            self._signed_writer(tenant_id, raw=0)
            return
        self._raw[tenant_id] = generation
        due = [c for c in self._raw_due.get(tenant_id, ()) if c[0] > since]
        if due:
            self._raw_due[tenant_id] = due
        else:
            self._raw_due.pop(tenant_id, None)
        self._signed_writer(tenant_id, raw=0)

    def _signed_invalidate(self, t: uuid.UUID, reason: str) -> None:
        observer = self._signed_observer
        if observer is not None:
            guard_observation(observer, lambda: observer.invalidate(t, reason))

    def _signed_writer(
        self,
        t: uuid.UUID,
        *,
        raw: int | None = None,
        retirement: int | None = None,
        closure: int | None = None,
    ) -> None:
        observer = self._signed_observer
        if observer is None:
            return

        def observe() -> None:
            old = observer.writers.get(t, WriterState(0, 0, 0, False, 0, 0, False, 0, False, 0))
            if raw is not None:
                state = replace(
                    old,
                    raw_version=old.raw_version + 1,
                    raw_active=old.raw_active + raw,
                    raw_due=bool(self._raw_due.get(t)),
                )
            elif retirement is not None:
                state = replace(
                    old,
                    ordinary_version=old.ordinary_version + 1,
                    retirement_active=old.retirement_active + retirement,
                    retirement_due=(
                        t in self._unknown_due
                        or t in self._unknown_failed
                        or t in self._withdraw_cause
                    ),
                )
            else:
                assert closure is not None
                state = replace(
                    old,
                    ordinary_version=old.ordinary_version + 1,
                    closure_active=old.closure_active + closure,
                    closure_due=t in self._closing_due,
                )
            if min(state.raw_active, state.retirement_active, state.closure_active) < 0:
                raise ValueError("Invalid active audience writer count")
            observer.writers_changed(t, state)

        guard_observation(observer, observe)

    def _signed_loss(self) -> None:
        observer = self._signed_observer
        if isinstance(observer, SignedObservationHandle) and not observer.lost_through:
            guard_observation(observer, lambda: observer._record_loss())  # pyright: ignore[reportPrivateUsage]

    def _queue_raw(self, tenant_id: uuid.UUID, event: str, data: Mapping[str, Any]) -> None:
        """Queue the single change an event states for the server's raw facts. A payload
        that lacks what the change needs is skipped: the fold cannot take it either, so the
        server is withdrawn and the read that follows replaces the whole set."""
        try:
            change = raw_change(event, data)
        except ReadFailed as err:
            self._signed_invalidate(tenant_id, "raw_failed")
            log.warning(
                "discord.audience.raw_change_unreadable", gateway_event=event, why=err.reason
            )
            return
        except Exception as err:  # the withdrawal after this must still run
            self._signed_invalidate(tenant_id, "raw_failed")
            log.exception("discord.audience.raw_change_failed", err_type=type(err).__name__)
            return
        if change is None:
            return
        self._raw_count += 1
        self._raw_due.setdefault(tenant_id, []).append((self._raw_count, change))
        self._signed_writer(tenant_id, raw=0)
        if tenant_id not in self._raw_writers:
            self._raw_writers[tenant_id] = asyncio.create_task(
                self._write_raw(tenant_id), name="discord.audience_raw_facts"
            )

    async def _write_raw(self, tenant_id: uuid.UUID) -> None:
        """The server's one raw-facts writer: every change waiting, in order, in one step,
        once more for the changes that came while it wrote. It takes them inside the step, so
        a publish that held the step first has already dropped those its read states. A
        failure loses them (`_raw_lost`). It leaves `_raw_writers` before it ends, with no
        await after its last check."""
        try:
            while self._raw_due.get(tenant_id):
                entered = False
                try:
                    try:
                        async with self._step(tenant_id) as session:
                            due = self._raw_due.pop(tenant_id, [])
                            if due:
                                entered = True
                                self._signed_writer(tenant_id, raw=1)
                            if tenant_id not in self._raw:
                                return
                            for _, change in due:
                                await change(session, tenant_id)
                    except (SQLAlchemyError, TimeoutError) as err:
                        self._signed_invalidate(tenant_id, "raw_failed")
                        self._signed_writer(tenant_id, raw=0)
                        log.warning(
                            "discord.audience.raw_facts_failed",
                            tenant_id=str(tenant_id),
                            err_type=type(err).__name__,
                        )
                        await self._raw_lost(tenant_id)
                        return
                except BaseException:
                    self._signed_invalidate(tenant_id, "raw_failed")
                    if entered:
                        self._signed_loss()
                    raise
                finally:
                    if entered:
                        self._signed_writer(tenant_id, raw=-1)
        finally:
            if self._raw_writers.get(tenant_id) is asyncio.current_task():
                del self._raw_writers[tenant_id]
                self._signed_writer(tenant_id, raw=0)

    async def _raw_lost(self, tenant_id: uuid.UUID) -> None:
        """Single changes were lost, so the stored raw facts are behind Discord. They are
        marked stale in the store, where no renewal of the room facts can make them trusted
        again; single changes stop; and a fresh read is asked for, whose whole set is the
        next trusted one. When even the mark fails, the server is withdrawn: nothing renews
        it then, so its facts lapse within `FRESH_FOR_S`."""
        generation = self._raw.pop(tenant_id, None)
        self._raw_due.pop(tenant_id, None)
        self._signed_writer(tenant_id, raw=0)
        slot = self._slots.get(tenant_id)
        if generation is not None:
            self._signed_writer(tenant_id, raw=1)
            try:
                try:
                    async with self._step(tenant_id) as session:
                        await raw_store.stale_raw_facts(
                            session, tenant_id=tenant_id, generation=generation
                        )
                except (SQLAlchemyError, TimeoutError) as err:
                    self._signed_invalidate(tenant_id, "raw_failed")
                    log.warning(
                        "discord.audience.raw_facts_stale_failed",
                        tenant_id=str(tenant_id),
                        err_type=type(err).__name__,
                    )
                    stored = self._stored.get(tenant_id)
                    guild_id = (
                        slot.guild.id if slot is not None else stored.guild_id if stored else 0
                    )
                    self._invalidate(tenant_id, guild_id=guild_id, cause="raw_facts_lost")
            except BaseException:
                self._signed_invalidate(tenant_id, "raw_failed")
                self._signed_loss()
                raise
            finally:
                self._signed_writer(tenant_id, raw=-1)
        if slot is not None:
            self._request(slot.guild, fresh=True)

    async def _retire_stale(
        self, session: AsyncSession, tenant_id: uuid.UUID, now: datetime, *, why: str
    ) -> bool:
        """Facts computed from role lists that may be out of date must not stand: make every
        room unknown now (this needs no policy fence). The next tick reads again."""
        self._published.pop(tenant_id, None)
        self._stored.pop(tenant_id, None)
        await facts_store.mark_unknown(session, tenant_id=tenant_id, now=now)
        log.warning("discord.audience.publish_stale", tenant_id=str(tenant_id), why=why)
        return False

    def _invalidate(
        self, tenant_id: uuid.UUID, *, guild_id: int, cause: str, benign: bool = False
    ) -> None:
        """A change: no renewal and every room unknown. A running read is blocked, unless
        the change is an update event (`benign`), which `_note` has recorded to compare
        with what the read saw. `cause` (a gateway event's kind, or what else withdrew the
        facts) is logged with `guild_id` when the write withdraws a published set."""
        self._signed_invalidate(tenant_id, "retirement")
        self._changes[tenant_id] += 1
        slot = self._slots.get(tenant_id)
        if slot is not None and slot.reading and not benign:
            self._seen.setdefault(tenant_id, _Seen()).blocked = True
        self._published.pop(tenant_id, None)
        self._stored.pop(tenant_id, None)
        self._unknown_due.add(tenant_id)
        self._withdraw_cause.setdefault(tenant_id, (guild_id, cause))
        self._start_writer(tenant_id)

    def _start_writer(self, tenant_id: uuid.UUID) -> None:
        self._signed_writer(tenant_id, retirement=0)
        if tenant_id in self._writers:
            return
        self._writers[tenant_id] = asyncio.create_task(
            self._run_writer(tenant_id), name="discord.audience_unknown"
        )

    async def _run_writer(self, tenant_id: uuid.UUID) -> None:
        """The server's one unknown writer. It leaves `_writers` before it ends, with no
        await after its last check, so a change that comes then starts a new writer. (A
        done callback runs later: a change in between found the old writer, started none,
        and its unknown mark was never written.)"""
        try:
            await self._write_unknown(tenant_id)
        finally:
            if self._writers.get(tenant_id) is asyncio.current_task():
                del self._writers[tenant_id]

    async def _write_unknown(self, tenant_id: uuid.UUID) -> None:
        """Write the server's rooms unknown, once more for each change that came while
        writing. A failure is retried at the next tick; until then nothing renews the
        facts, so they lapse within `FRESH_FOR_S`. A write that withdraws a published set
        logs `discord.audience.withdrawn` once, with the first change's cause."""
        while tenant_id in self._unknown_due:
            self._unknown_due.discard(tenant_id)
            cause = self._withdraw_cause.pop(tenant_id, None)
            self._signed_writer(tenant_id, retirement=1)
            try:
                try:
                    async with self._step(tenant_id) as session:
                        self._signed_invalidate(tenant_id, "retirement")
                        retired = await facts_store.retire_facts(
                            session, tenant_id=tenant_id, now=self._clock()
                        )
                except (SQLAlchemyError, TimeoutError) as err:
                    if cause is not None:
                        self._withdraw_cause.setdefault(tenant_id, cause)
                    self._unknown_failed.add(tenant_id)
                    self._signed_invalidate(tenant_id, "retirement")
                    log.warning(
                        "discord.audience.unknown_failed",
                        tenant_id=str(tenant_id),
                        err_type=type(err).__name__,
                    )
                    return
                self._unknown_failed.discard(tenant_id)
                if retired and cause is not None:
                    log.info("discord.audience.withdrawn", guild_id=str(cause[0]), cause=cause[1])
            except BaseException:
                self._signed_invalidate(tenant_id, "retirement")
                self._signed_loss()
                raise
            finally:
                self._signed_writer(tenant_id, retirement=-1)

    async def _wait_writers(self, tenants: Iterable[uuid.UUID]) -> None:
        writers = [w for t in tenants if (w := self._writers.get(t)) is not None]
        await asyncio.gather(*writers, return_exceptions=True)

    def _start_closer(self, tenant_id: uuid.UUID) -> None:
        self._signed_writer(tenant_id, closure=0)
        if tenant_id in self._closers:
            return
        self._closers[tenant_id] = asyncio.create_task(
            self._close_in_place(tenant_id), name="discord.audience_close"
        )

    async def _close_in_place(self, tenant_id: uuid.UUID) -> None:
        """Close the rooms the folded events close, once more for each event that came
        meanwhile, so a burst shares one write. The task leaves `_closers` before it ends,
        so an event that comes after its last check starts a new one."""
        try:
            while tenant_id in self._closing_due:
                self._closing_due.discard(tenant_id)
                self._signed_writer(tenant_id, closure=1)
                try:
                    await self._close_once(tenant_id)
                except BaseException:
                    self._signed_invalidate(tenant_id, "closure")
                    self._signed_loss()
                    raise
                finally:
                    self._signed_writer(tenant_id, closure=-1)
        finally:
            if self._closers.get(tenant_id) is asyncio.current_task():
                del self._closers[tenant_id]

    async def _close_once(self, tenant_id: uuid.UUID) -> None:
        """One write that may only close (`tighten`) the stored set from the basis as it is
        now. Nothing when the set was withdrawn or replaced meanwhile. When the read that
        follows would open any room, the whole server is withdrawn instead. A write the
        store refuses (a policy save retired the set) drops the set, so the next event
        withdraws the server; a failed write withdraws it at once and asks for a fresh read."""
        stored, basis = self._stored.get(tenant_id), self._basis.get(tenant_id)
        if stored is None or basis is None:
            return  # withdrawn meanwhile: the withdrawal covers the event
        loop = asyncio.get_running_loop()
        started = loop.time()
        applied = False
        try:
            computed = await asyncio.to_thread(_rows, basis, stored.roles)
            if self._stored.get(tenant_id) is not stored:
                return  # a publish or a withdrawal came meanwhile
            if opens(stored.rows, computed):
                self._withdraw_to_open(tenant_id, stored)
                return
            merged = tighten(stored.rows, computed)
            closed = {k: row for k, row in merged.items() if stored.rows.get(k) != row}
            removed = [k for k in stored.rows if k not in merged]
            if not closed and not removed:
                return  # nothing closes and nothing opens
            async with self._step(tenant_id) as session:
                if self._stored.get(tenant_id) is not stored:
                    return
                self._signed_invalidate(tenant_id, "closure")
                applied = await facts_store.close_rooms(
                    session,
                    tenant_id=tenant_id,
                    generation=stored.generation,
                    rows=closed,
                    removed=removed,
                    now=self._clock(),
                )
        except (SQLAlchemyError, TimeoutError) as err:
            self._signed_invalidate(tenant_id, "closure")
            log.warning(
                "discord.audience.close_failed",
                guild_id=str(stored.guild_id),
                err_type=type(err).__name__,
            )
            self._withdraw_and_read(tenant_id, stored, cause="close_failed")
            return
        except Exception as err:  # a fault here must not leave a room open: withdraw
            self._signed_invalidate(tenant_id, "closure")
            log.exception(
                "discord.audience.close_failed",
                guild_id=str(stored.guild_id),
                err_type=type(err).__name__,
            )
            self._withdraw_and_read(tenant_id, stored, cause="close_failed")
            return
        if not applied:  # retired by a policy save, or replaced
            if self._stored.get(tenant_id) is stored:
                del self._stored[tenant_id]
            return
        stored.rows = merged
        log.info(
            "discord.audience.closed",
            guild_id=str(stored.guild_id),
            closed=len(closed),
            removed=len(removed),
            ms=round((loop.time() - started) * 1000),
        )

    def _withdraw_to_open(self, tenant_id: uuid.UUID, stored: _Stored) -> None:
        """The read that follows would open a room, which only a read may do. Until it
        publishes, the stored row of that room still gives the old, more closed answer, and
        a reader takes a known answer without waiting. So every room of the server is made
        unknown, and a reader waits for the read (`settle_facts`); the rooms the same events
        close are covered too."""
        self._withdraw_and_read(tenant_id, stored, cause="opens_a_room")

    def _withdraw_and_read(self, tenant_id: uuid.UUID, stored: _Stored, *, cause: str) -> None:
        """Make every room of the server unknown from the closing task, and ask for a fresh
        read. The withdrawal blocks a read that is already running (the one the event asked
        for may have started while the rows were computed or written), and nothing else
        would ask for another before the next tick. With no slot there is no cached server:
        the next tick reads."""
        self._invalidate(tenant_id, guild_id=stored.guild_id, cause=cause)
        slot = self._slots.get(tenant_id)
        if slot is not None:
            self._request(slot.guild, fresh=True, delay=self._debounce_s)

    async def _renew(self, by_tenant: Mapping[uuid.UUID, discord.Guild]) -> None:
        """Push each published server's `fresh_until` out, each in its own bounded step,
        so one blocked server delays no other."""
        due: list[tuple[uuid.UUID, _Published]] = []
        for tenant_id, published in list(self._published.items()):
            guild = by_tenant.get(tenant_id)
            if (
                guild is None
                or guild.unavailable
                or not self._current(tenant_id, published.epoch, published.changes)
            ):
                self._published.pop(tenant_id, None)
                continue
            due.append((tenant_id, published))
        await asyncio.gather(*(self._renew_one(t, p) for t, p in due))

    async def _renew_one(self, tenant_id: uuid.UUID, published: _Published) -> None:
        try:
            async with self._step(tenant_id) as session:
                if self._published.get(tenant_id) is not published:
                    return  # replaced or withdrawn while this waited
                now = self._clock()
                limit = min(now + self._fresh_for, published.read_started + self._reconcile_limit)
                renewed = limit > now and await facts_store.renew_fresh_until(
                    session,
                    tenant_id=tenant_id,
                    generation=published.generation,
                    fresh_until=limit,
                    now=now,
                )
        except (SQLAlchemyError, TimeoutError) as err:
            # The facts stand to their current `fresh_until`; the next tick tries again.
            log.warning(
                "discord.audience.renew_failed",
                tenant_id=str(tenant_id),
                err_type=type(err).__name__,
            )
            return
        if not renewed and self._published.get(tenant_id) is published:
            self._signed_invalidate(tenant_id, "retirement")
            del self._published[tenant_id]  # lapsed or retired: the next tick reads again
            self._stored.pop(tenant_id, None)


async def _policy_roles(session: AsyncSession, tenant_id: uuid.UUID) -> _Roles:
    policy: TenantAccessPolicy = await load_access_policy(session, tenant_id=tenant_id)
    return _roles_of(policy)


def _roles_of(policy: TenantAccessPolicy) -> _Roles:
    return policy.internal_role_ids, policy.team_role_ids, policy.team_room_ids
