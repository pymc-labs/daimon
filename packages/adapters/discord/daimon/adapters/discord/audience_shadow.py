"""Measures, on real traffic, whether folding the gateway's events agrees with Discord.
It writes no fact and changes nothing the sync does.

The sync hands it each raw audience event, each published read, and each moment events
may have been lost (a disconnect, an unavailable server). Between two published reads it
keeps the first read and the events after it. When a later read is published it folds
those events into the first read (`audience_fold`), runs the room rule, and logs one
`discord.audience.shadow_fold` line: the events by kind, what it could not fold, and per
room whether the fold is more open than the read (the direction that would leak), more
closed or equal. A read publishes only if every event that came during it states what the
read saw (`AudienceSync._current`), so the read holds every event before its publish, and
a difference means a lost event or a wrong fold. Threads that are in only one of the two
are counted apart: thread events are not folded. When the fold is more open, a warning
names the rooms, by id only.

The same line sizes the next step, where an event may only make a stored room more
closed at once (`tighten`, a reference that no write uses yet): how many rooms such writes
would have closed, how many they would have left for the read to open, how many would
have stayed more open than the read, and whether the whole server would still have been
withdrawn.

Nothing here can break the sync or hold it for long. The raw tap only appends the event;
the fold and the room rule (up to a few hundred milliseconds on a large server) run once
per published read, in a worker thread, one per server at a time. A read published while
its server's measurement still runs is counted (`skipped`) and left for the next read's
comparison, which then covers the events of both, so no interval goes unmeasured. Giving
an interval up (a disconnect, too many events) drops the events kept so far, about 3 ms
for 10,000 of them. Each entry point catches its own failures, which are counted and
logged once per kind. No member id, name or payload is logged.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, NamedTuple

import structlog
from daimon.adapters.discord.audience_fold import AudienceBasis, Unfoldable, fold
from daimon.adapters.discord.audience_rest import GuildSnapshot
from daimon.core.audience_facts import AudienceChannel
from daimon.core.stores.audience_facts import StoredRoom

log = structlog.get_logger(__name__)

#: Events kept between two reads, as many as a read may record (`MAX_SEEN_KEYS`); past
#: this the measurement of that interval is given up.
MAX_EVENTS = 10_000
#: Room-rule runs one measurement may make to size the next step (each about 150 to 250 ms
#: on a server of 1,290 rooms and 500 members); past this they are spread over the events
#: and the sizing is marked inexact.
MAX_COMPUTES = 8
#: Rooms named in one warning.
MAX_NAMED_ROOMS = 20

Policy = tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]]
"""A server's internal roles, team roles and marked team rooms, as the sync reads them."""


class RoomRow(NamedTuple):
    """A known room as the store keeps it. A room with no row is unknown."""

    contained: bool
    narrow: bool
    team_by_mark: bool


_UNKNOWN = RoomRow(contained=True, narrow=True, team_by_mark=False)


def rows_of(rooms: Mapping[str, StoredRoom]) -> dict[str, RoomRow]:
    """The rows `publish_facts` writes for these rooms: an unknown room gets none."""
    return {
        room_id: RoomRow(room.facts.contained, room.facts.narrow, room.facts.team_by_mark)
        for room_id, room in rooms.items()
        if room.facts.known
    }


def more_open_facts(a: RoomRow | None, b: RoomRow | None) -> tuple[str, ...]:
    """The facts in which room state `a` lets more people in than `b`. No row is unknown:
    contained, narrow, never team by mark. A row is more open than none even when its
    facts match (`known`)."""
    if a is None:
        return ()
    other = _UNKNOWN if b is None else b
    opened = tuple(
        name
        for name, wider in (
            ("contained", other.contained and not a.contained),
            ("narrow", other.narrow and not a.narrow),
            ("team_by_mark", a.team_by_mark and not other.team_by_mark),
        )
        if wider
    )
    return opened or (("known",) if b is None else ())


def tighten(stored: Mapping[str, RoomRow], computed: Mapping[str, RoomRow]) -> dict[str, RoomRow]:
    """REFERENCE FOR THE NEXT STEP, NOT WIRED INTO ANY WRITE: the rows after a write that
    may only close. Per room: contained = old or new, narrow = old or new, team by mark =
    old and new. A room the new facts leave unknown loses its row; a room with no row keeps
    none, since only a read may open it. Used here only to size that step."""
    merged: dict[str, RoomRow] = {}
    for room_id, old in stored.items():
        new = computed.get(room_id)
        if new is not None:
            merged[room_id] = RoomRow(
                old.contained or new.contained,
                old.narrow or new.narrow,
                old.team_by_mark and new.team_by_mark,
            )
    return merged


@dataclass(frozen=True)
class ShadowEvent:
    """One raw audience event as the tap saw it, with when it came."""

    kind: str
    data: Mapping[str, Any]
    at: datetime


@dataclass(frozen=True)
class ShadowReport:
    """What one measurement found. Counts and room ids only."""

    status: str
    """`compared`; `unfoldable` (an event could not be folded); `lost` (events may have
    been lost since the last read); `no_read` (no read of this process before)."""
    lost: str | None = None
    folded: dict[str, int] = field(default_factory=dict[str, int])
    unfoldable: dict[str, int] = field(default_factory=dict[str, int])
    not_folded: int = 0
    """Events after the first that could not be folded."""
    policy_changed: bool = False
    rooms_compared: int = 0
    more_open: int = 0
    more_open_no_row: int = 0
    """Of `more_open`, the rooms the read has no row for (a room the bot cannot view, which
    a read omits, or one it could not decide): no fact of theirs was contradicted."""
    more_closed: int = 0
    equal: int = 0
    threads_unmatched: int = 0
    open_rooms: tuple[tuple[str, tuple[str, ...]], ...] = ()
    step2_fallback: bool = True
    """The next step would still have withdrawn the whole server."""
    step2_closed: int | None = None
    step2_left_to_read: int | None = None
    step2_unsafe: int | None = None
    """Rooms the next step would have left more open than the read."""
    step2_exact: bool | None = None
    computes: int = 0

    def log_fields(self) -> dict[str, object]:
        return {
            "status": self.status,
            "lost": self.lost,
            "folded": self.folded,
            "unfoldable": self.unfoldable,
            "not_folded": self.not_folded,
            "policy_changed": self.policy_changed,
            "rooms_compared": self.rooms_compared,
            "more_open": self.more_open,
            "more_open_no_row": self.more_open_no_row,
            "more_closed": self.more_closed,
            "equal": self.equal,
            "threads_unmatched": self.threads_unmatched,
            "step2_fallback": self.step2_fallback,
            "step2_closed": self.step2_closed,
            "step2_left_to_read": self.step2_left_to_read,
            "step2_unsafe": self.step2_unsafe,
            "step2_exact": self.step2_exact,
            "computes": self.computes,
        }


def measure(
    *,
    base: GuildSnapshot | None,
    base_rooms: Mapping[str, StoredRoom] | None,
    base_policy: Policy | None,
    events: Sequence[ShadowEvent],
    lost: str | None,
    read: GuildSnapshot,
    read_rooms: Mapping[str, StoredRoom],
    policy: Policy,
    max_computes: int = MAX_COMPUTES,
) -> ShadowReport:
    """Fold `events` into the read `base` and compare the facts with the read just
    published (`read`, `read_rooms`, under `policy`). Pure; no I/O."""
    if base is None or base_rooms is None or base_policy is None or lost is not None:
        return ShadowReport(status="no_read" if lost is None else "lost", lost=lost)
    start = AudienceBasis.of(base)
    folded = Counter[str]()
    moves: list[int] = []
    basis = start
    for at, event in enumerate(events):
        after = fold(basis, event.kind, event.data, now=event.at)
        if isinstance(after, Unfoldable):
            return ShadowReport(
                status="unfoldable",
                folded=dict(folded),
                unfoldable={after.reason: 1},
                not_folded=len(events) - at - 1,
            )
        folded[event.kind] += 1
        if after is not basis:
            moves.append(at)
        basis = after
    final = basis

    def rows(of: AudienceBasis) -> dict[str, RoomRow]:
        return rows_of(
            of.rooms(internal_role_ids=policy[0], team_role_ids=policy[1], team_room_ids=policy[2])
        )

    policy_changed = base_policy != policy
    stored = rows_of(base_rooms)
    step2 = None if policy_changed else stored
    # With nothing moved and the same policy, the fold's facts are the base read's.
    shadow = None if policy_changed else stored
    computes = 0
    chosen = set(_spread(moves, max_computes))
    if chosen:
        basis = start
        for at, event in enumerate(events[: max(chosen) + 1]):
            after = fold(basis, event.kind, event.data, now=event.at)
            if isinstance(after, Unfoldable):  # pure, so as in the first pass
                raise RuntimeError("fold gave a different answer the second time")
            basis = after
            if at in chosen:
                shadow = rows(basis)
                computes += 1
                if step2 is not None:
                    step2 = tighten(step2, shadow)
    if shadow is None:
        shadow = rows(final)
        computes += 1

    truth = rows_of(read_rooms)
    unmatched = _thread_ids(final.channels.values()) ^ _thread_ids(read.channels)
    compared = sorted((shadow.keys() | truth.keys()) - unmatched)
    opened: list[tuple[str, tuple[str, ...]]] = []
    more_closed = 0
    for room_id in compared:
        facts = more_open_facts(shadow.get(room_id), truth.get(room_id))
        if facts:
            opened.append((room_id, facts))
        elif more_open_facts(truth.get(room_id), shadow.get(room_id)):
            more_closed += 1
    sized: dict[str, Any] = {}
    if step2 is not None:
        sized = {
            "step2_fallback": False,
            "step2_closed": sum(1 for k, row in stored.items() if step2.get(k) != row),
            "step2_left_to_read": sum(
                1 for k in compared if more_open_facts(truth.get(k), step2.get(k))
            ),
            "step2_unsafe": sum(1 for k in compared if more_open_facts(step2.get(k), truth.get(k))),
            "step2_exact": len(moves) <= max_computes,
        }
    return ShadowReport(
        status="compared",
        folded=dict(folded),
        policy_changed=policy_changed,
        rooms_compared=len(compared),
        more_open=len(opened),
        more_open_no_row=sum(1 for room_id, _ in opened if room_id not in truth),
        more_closed=more_closed,
        equal=len(compared) - len(opened) - more_closed,
        threads_unmatched=len(unmatched),
        open_rooms=tuple(opened[:MAX_NAMED_ROOMS]),
        computes=computes,
        **sized,
    )


def _spread(moves: Sequence[int], most: int) -> list[int]:
    """At most `most` of `moves`, spread evenly, always with the last."""
    if len(moves) <= most:
        return list(moves)
    if most <= 1:
        return [moves[-1]]
    step = (len(moves) - 1) / (most - 1)
    return [moves[round(n * step)] for n in range(most)]


def _thread_ids(channels: Iterable[AudienceChannel]) -> set[str]:
    return {c.id for c in channels if c.parent_id is not None}


Job = Callable[[], ShadowReport]


async def _in_thread(job: Job) -> ShadowReport:
    return await asyncio.to_thread(job)


@dataclass
class _Interval:
    """One server since its last published read."""

    read: GuildSnapshot | None = None
    rooms: Mapping[str, StoredRoom] | None = None
    policy: Policy | None = None
    events: list[ShadowEvent] = field(default_factory=list[ShadowEvent])
    kinds: Counter[str] = field(default_factory=Counter[str])
    """Every event that came, by kind, kept or not."""
    lost: str | None = None


class ShadowFold:
    """The sync's shadow: keeps events between reads and measures each read against them."""

    def __init__(
        self,
        *,
        run: Callable[[Job], Awaitable[ShadowReport]] = _in_thread,
        max_events: int = MAX_EVENTS,
        max_computes: int = MAX_COMPUTES,
    ) -> None:
        self._run = run
        self._max_events = max_events
        self._max_computes = max_computes
        self._intervals: dict[uuid.UUID, _Interval] = {}
        self._running: dict[uuid.UUID, asyncio.Task[None]] = {}
        self._skipped = Counter[uuid.UUID]()
        self._failures = Counter[str]()
        self._logged: set[tuple[str, str]] = set()

    def event(
        self,
        tenant_id: uuid.UUID,
        kind: str,
        data: Mapping[str, Any],
        clock: Callable[[], datetime],
    ) -> None:
        """Keep one raw audience event for the next measurement. Called from the gateway's
        tap, so it only appends: no fold, no room rule. Never raises."""
        try:
            interval = self._intervals.setdefault(tenant_id, _Interval())
            interval.kinds[kind] += 1
            if interval.read is None or interval.lost is not None:
                return
            if len(interval.events) >= self._max_events:
                _lose(interval, "too_many_events")
                return
            interval.events.append(ShadowEvent(kind, data, clock()))
        except Exception as err:
            self._failed("event", err)
            self.lose(tenant_id, "shadow_failed")

    def lose(self, tenant_id: uuid.UUID, why: str) -> None:
        """Events of this server may have been lost: nothing to compare until a read."""
        try:
            _lose(self._intervals.setdefault(tenant_id, _Interval()), why)
        except Exception as err:
            self._failed("lose", err)

    def lose_all(self, why: str) -> None:
        try:
            for interval in self._intervals.values():
                _lose(interval, why)
        except Exception as err:
            self._failed("lose", err)

    def published(
        self,
        tenant_id: uuid.UUID,
        guild_id: int,
        read: GuildSnapshot,
        rooms: Mapping[str, StoredRoom],
        policy: Policy,
    ) -> None:
        """A read was published: it starts the next interval, and the one it ends is
        measured in a worker thread. While a measurement of this server still runs, the
        read is not compared by itself: the interval stays open, so the next read is
        compared with the events of both. Never raises and never waits."""
        try:
            if tenant_id in self._running:
                self._skipped[tenant_id] += 1  # one measurement per server at a time
                return
            done = self._intervals.get(tenant_id, _Interval())
            self._intervals[tenant_id] = _Interval(read=read, rooms=rooms, policy=policy)
            job = functools.partial(
                measure,
                base=done.read,
                base_rooms=done.rooms,
                base_policy=done.policy,
                events=done.events,
                lost=done.lost,
                read=read,
                read_rooms=rooms,
                policy=policy,
                max_computes=self._max_computes,
            )
            task = asyncio.create_task(
                self._measure(tenant_id, guild_id, dict(done.kinds), job),
                name="discord.audience_shadow",
            )
            self._running[tenant_id] = task
            task.add_done_callback(lambda _: self._running.pop(tenant_id, None))
        except Exception as err:
            self._failed("published", err)

    async def settle(self) -> None:
        """Wait for every measurement. For tests."""
        while self._running:
            await asyncio.gather(*self._running.values(), return_exceptions=True)

    async def _measure(
        self, tenant_id: uuid.UUID, guild_id: int, events: dict[str, int], job: Job
    ) -> None:
        loop = asyncio.get_running_loop()
        started = loop.time()
        try:
            report = await self._run(job)
        except Exception as err:
            self._failed("measure", err)
            return
        try:
            log.info(
                "discord.audience.shadow_fold",
                guild_id=str(guild_id),
                events=events,
                ms=round((loop.time() - started) * 1000),
                skipped=self._skipped.pop(tenant_id, 0),
                failures=dict(self._failures),
                **report.log_fields(),
            )
            if report.more_open:
                log.warning(
                    "discord.audience.shadow_more_open",
                    guild_id=str(guild_id),
                    more_open=report.more_open,
                    rooms=[{"room": r, "facts": list(facts)} for r, facts in report.open_rooms],
                )
        except Exception as err:
            self._failed("log", err)

    def _failed(self, stage: str, err: Exception) -> None:
        """Count a failure of the shadow; log the first of each kind only."""
        with contextlib.suppress(Exception):
            self._failures[stage] += 1
            kind = (stage, type(err).__name__)
            if kind not in self._logged:
                self._logged.add(kind)
                log.warning(
                    "discord.audience.shadow_failed", stage=stage, err_type=type(err).__name__
                )


def _lose(interval: _Interval, why: str) -> None:
    interval.events = []
    interval.lost = interval.lost or why
