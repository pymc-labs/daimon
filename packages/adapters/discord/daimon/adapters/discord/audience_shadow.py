"""Measures, on real traffic, whether folding the gateway's events agrees with Discord.
It writes no fact. Its one effect on the sync is the report it hands back (`on_report`),
with which the sync stops updating a server's facts in place.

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

The same line sizes the sync's in-place updates, where an event may only make a stored
room more closed at once (`tighten`): how many rooms such writes would have closed over
the interval, how many they would have left for the read to open, how many would have
stayed more open than the read, and whether the whole server would have been withdrawn
instead (the `step2_*` fields).

Nothing here can break the sync or hold it for long. The raw tap only appends the event;
the fold and the room rule (up to a few hundred milliseconds on a large server) run once
per published read, in a worker thread, one per server at a time. A read published while
its server's measurement still runs waits its turn, up to `MAX_PENDING` of them, so each
read is compared with exactly the events before it. Giving an interval up (a disconnect,
too many events) drops the events kept so far, about 3 ms for 10,000 of them. Each entry
point catches its own failures, which are counted and logged once per kind. No member id,
name or payload is logged.

Whatever keeps a read from being compared is reported too, so the sync never rests on a
comparison that was not made: a measurement that raised (`failed`), a read that found the
queue full (`skipped`), and an interval whose events were not all kept (`lost`, with why).
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import uuid
from collections import Counter, deque
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import structlog
from daimon.adapters.discord.audience_fold import (
    AudienceBasis,
    RoomRow,
    Unfoldable,
    fold,
    more_open_facts,
    rows_of,
    tighten,
)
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
#: Published reads of one server that may wait for its running measurement; past this a
#: read is not compared, and says so.
MAX_PENDING = 4
#: Rooms named in one warning.
MAX_NAMED_ROOMS = 20

Policy = tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]]
"""A server's internal roles, team roles and marked team rooms, as the sync reads them."""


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
    been lost since the last read, or were not all kept: `lost` says which); `no_read` (no
    read of this process before); `failed` (the measurement itself raised) and `skipped`
    (the read found the server's queue full): both reported, never logged as a comparison."""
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
    """In-place updates would have withdrawn the whole server instead."""
    step2_closed: int | None = None
    step2_left_to_read: int | None = None
    step2_unsafe: int | None = None
    """Rooms in-place updates would have left more open than the read."""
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
    base_own_id: str | None,
    events: Sequence[ShadowEvent],
    lost: str | None,
    read: GuildSnapshot,
    read_rooms: Mapping[str, StoredRoom],
    policy: Policy,
    max_computes: int = MAX_COMPUTES,
) -> ShadowReport:
    """Fold `events` into the read `base` and compare the facts with the read just
    published (`read`, `read_rooms`, under `policy`). `base_own_id` is the bot's id the
    sync folded the same events with, so both folds agree. Pure; no I/O."""
    if base is None or base_rooms is None or base_policy is None or lost is not None:
        return ShadowReport(status="no_read" if lost is None else "lost", lost=lost)
    start = AudienceBasis.of(base, own_id=base_own_id)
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
    own_id: str | None = None
    """The bot's id the sync folds this read's events with."""
    events: list[ShadowEvent] = field(default_factory=list[ShadowEvent])
    kinds: Counter[str] = field(default_factory=Counter[str])
    """Every event that came, by kind, kept or not."""
    lost: str | None = None


class ShadowFold:
    """The sync's shadow: keeps events between reads and measures each read against them.
    `on_report` is called on the loop with each measurement's report, after its log lines."""

    def __init__(
        self,
        *,
        run: Callable[[Job], Awaitable[ShadowReport]] = _in_thread,
        max_events: int = MAX_EVENTS,
        max_computes: int = MAX_COMPUTES,
        max_pending: int = MAX_PENDING,
        on_report: Callable[[uuid.UUID, ShadowReport], None] | None = None,
    ) -> None:
        self._run = run
        self._max_events = max_events
        self._max_computes = max_computes
        self._max_pending = max_pending
        self._on_report = on_report
        self._intervals: dict[uuid.UUID, _Interval] = {}
        # Per server, the reads waiting to be compared, in order, and the one task that
        # compares them.
        self._pending: dict[uuid.UUID, deque[tuple[int, dict[str, int], Job]]] = {}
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
        *,
        own_id: str | None,
    ) -> None:
        """A read was published: it starts the next interval, and the one it ends is
        measured in a worker thread, after the measurements of this server that still wait.
        `own_id` is the bot's id the sync folds the events after this read with. A read that
        finds `max_pending` waiting is not compared: counted, and reported as `skipped`.
        Never raises and never waits."""
        try:
            done = self._intervals.get(tenant_id, _Interval())
            self._intervals[tenant_id] = _Interval(
                read=read, rooms=rooms, policy=policy, own_id=own_id
            )
            pending = self._pending.setdefault(tenant_id, deque())
            if len(pending) >= self._max_pending:
                self._skipped[tenant_id] += 1
                self._tell(tenant_id, ShadowReport(status="skipped"))
                return
            job = functools.partial(
                measure,
                base=done.read,
                base_rooms=done.rooms,
                base_policy=done.policy,
                base_own_id=done.own_id,
                events=done.events,
                lost=done.lost,
                read=read,
                read_rooms=rooms,
                policy=policy,
                max_computes=self._max_computes,
            )
            pending.append((guild_id, dict(done.kinds), job))
            if tenant_id not in self._running:
                self._running[tenant_id] = asyncio.create_task(
                    self._drain(tenant_id), name="discord.audience_shadow"
                )
        except Exception as err:
            self._failed("published", err)
            self._tell(tenant_id, ShadowReport(status="failed"))

    async def settle(self) -> None:
        """Wait for every measurement. For tests."""
        # A task cancelled before it first ran never leaves `_running`: skip finished ones.
        while running := [task for task in self._running.values() if not task.done()]:
            await asyncio.wait(running)

    async def _drain(self, tenant_id: uuid.UUID) -> None:
        """Measure the server's waiting reads in order. The task leaves `_running` before
        it ends, with no await after its last check, so a read published then starts a new
        one."""
        try:
            while pending := self._pending.get(tenant_id):
                guild_id, events, job = pending.popleft()
                await self._measure(tenant_id, guild_id, events, job)
        finally:
            if self._running.get(tenant_id) is asyncio.current_task():
                del self._running[tenant_id]

    async def _measure(
        self, tenant_id: uuid.UUID, guild_id: int, events: dict[str, int], job: Job
    ) -> None:
        loop = asyncio.get_running_loop()
        started = loop.time()
        try:
            report = await self._run(job)
        except Exception as err:
            self._failed("measure", err)
            self._tell(tenant_id, ShadowReport(status="failed"))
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
        self._tell(tenant_id, report)

    def _tell(self, tenant_id: uuid.UUID, report: ShadowReport) -> None:
        if self._on_report is not None:
            try:
                self._on_report(tenant_id, report)
            except Exception as err:
                self._failed("report", err)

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
