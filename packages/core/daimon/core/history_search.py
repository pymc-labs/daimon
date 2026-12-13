"""Search and open the copied Discord chat for a verified place: the history tools' one path.

Every read starts from the call's verified place (`daimon.core.call_place.CallPlace`) and
the one place decision (`daimon.core.place_audience.place_decision`), and runs through the
history store's read functions as the `reader` login (`history.search`, `history.release`
and their siblings), which check each row against the decision's rooms and thread rule
inside the database. Nothing here reads a table, and nothing here judges a room.

A search ranks windows (a room's messages in a two-hour bucket) by their words, best first.
What a person sees is released in a second step: each window and message is checked as it
is now, the receipt is written, and the text shown is the text just checked. A copied
message shows as it is only while the copy worker has read it again from Discord within a
bound (`HistorySearchSettings`); an older one is first confirmed with Discord
(`DiscordCheck`, a few reads and a few seconds per call) and left out if it is gone,
changed, or could not be checked. A room Discord refuses during those checks shows nothing
in that answer. The place is decided again after the checks, and once more just before the
release commits, under the access policy's write fence (`_released`, which says what that
fences and what it does not). An opened window comes in parts (`OPEN_PAGE`), each confirmed
on its own, so a long one is read to its end over several calls.

Where the place may not show everything the person could read in their own place (a DM
with Daimon), the answer says that something was held back (`Found.held_back`), never what
or how much.
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import Callable, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import Any, Final, Literal, Protocol

from daimon.core.call_place import CallPlace
from daimon.core.place_audience import PlaceDecision, place_decision
from daimon.core.session_fence_retry import FenceUnavailable
from daimon.core.spaces import Audience
from daimon.core.stores.access_policy import lock_policy_writes_shared
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

SCHEMA: Final = "history"
CHECK_PAGE: Final = 100
"""The messages one Discord read returns at most."""
OPEN_PAGE: Final = 200
"""The messages one part of an opened window holds at most."""

Connect = Callable[[], AbstractAsyncContextManager[AsyncConnection]]
"""A connection of the `reader` login inside a transaction of its own."""


CheckFailed = Literal["denied", "limited", "failed"]
"""Why a read of Discord returned no messages: Daimon may not read the channel (or it is
gone), Discord asks Daimon to wait, or anything else."""


class DiscordCheck(Protocol):
    """Discord as it is now, for the release's check of older messages."""

    async def __call__(
        self, channel_id: str, after: str, /
    ) -> Sequence[tuple[str, datetime | None]] | CheckFailed:
        """Up to `CHECK_PAGE` messages of the channel with ids after `after`, each as its id
        and its edit time, or why there are none."""
        ...


class PlaceUnknown(Exception):
    """Daimon cannot tell now who can read the place, so it shows nothing there."""


@dataclass(frozen=True)
class Filters:
    """The search's own narrowing, within what the place may show."""

    room: tuple[str, ...] = ()
    """One room, by its Discord id: of these, the first a place reads (rooms may share a
    name). Empty for every room."""
    author: str | None = None
    """Only windows holding a message by this Discord user id."""
    since: datetime | None = None
    until: datetime | None = None


@dataclass(frozen=True)
class Message:
    """One released message, as the store holds it now."""

    window: uuid.UUID
    id: str
    unit: str
    """The room whose readers decide who may read it, by its history key: the room itself,
    or a thread's room."""
    room: str
    """Where it was said, by its history key: the room, or a thread under it."""
    thread: str | None
    sent_at: datetime
    author: str
    bot: bool
    text: str
    edited_at: datetime | None
    files: tuple[str, ...]
    matched: bool
    """It holds one of the query's words."""

    @property
    def server(self) -> str:
        return self.room.split(":")[1]

    @property
    def channel(self) -> str:
        return self.room.rsplit(":", 1)[1]


@dataclass(frozen=True)
class Found:
    """What may be shown, window by window in rank order, and what the answer must say."""

    windows: tuple[tuple[Message, ...], ...] = ()
    held_back: bool = False
    """The person's own place would show a match this place may not."""
    waiting: bool = False
    """A room this place may read is still being copied or refreshed."""
    unconfirmed: bool = False
    """Some older messages were left out: Discord did not confirm them as they are."""
    lost: bool = False
    """A room was left out whole: Discord refused Daimon its messages just now."""
    more_after: str | None = None
    """An opened window goes on past this part: the next part starts after this id."""


@dataclass(frozen=True)
class Asking:
    """Who asks where, and how the release checks what it shows."""

    sessions: async_sessionmaker[AsyncSession]
    """Daimon's own database, for the place decision."""
    connect: Connect
    place: CallPlace
    tool: str
    check: DiscordCheck | None
    within: timedelta
    checks: int
    """Most Discord reads for one call."""
    schema: str = SCHEMA
    budget: timedelta = timedelta(seconds=5)
    """Most time the checks with Discord take in one call; what is unchecked then is left
    out."""


async def search(ask: Asking, query: str, filters: Filters, *, limit: int) -> Found:
    """The windows matching `query` that the place may show, best first, released."""
    decision = await _decided(ask.sessions, ask.place)
    audience = decision.audience
    own = await _own_audience(ask)
    tenant = ask.place.tenant_id
    room = _room_key(filters.room, audience, own)
    if filters.room and room is None:
        return Found()  # a room neither place reads
    words = {
        "q": query,
        "room": room,
        "author": filters.author,
        "since": filters.since,
        "until": filters.until,
    }
    async with ask.connect() as conn:
        await _scope(conn, tenant)
        rows = await conn.execute(
            text(
                f"SELECT part_id FROM {ask.schema}.search(CAST(:t AS uuid), CAST(:rooms AS text[]),"
                " CAST(:threads AS text[]), :q, :room, :author, :since, :until, :n)"
                " ORDER BY rank"
            ),
            {**_where(tenant, audience), **words, "n": limit},
        )
        windows = [row[0] for row in rows]
        waiting = await _scalar(
            conn,
            f"SELECT {ask.schema}.waiting(CAST(:t AS uuid), CAST(:rooms AS text[]))",
            _where(tenant, audience),
        )
        held_back = own is not None and await _scalar(
            conn,
            f"SELECT {ask.schema}.withheld(CAST(:t AS uuid), CAST(:rooms AS text[]),"
            " CAST(:threads AS text[]), CAST(:wide_rooms AS text[]),"
            " CAST(:wide_threads AS text[]), :q, :room, :author, :since, :until)",
            {
                **_where(tenant, audience),
                "wide_rooms": list(own.chat_rooms),
                "wide_threads": own.threads_arg(),
                **words,
            },
        )
    found = await _release(ask, decision, windows, query)
    return replace(found, held_back=bool(held_back), waiting=bool(waiting))


async def open_window(ask: Asking, window: uuid.UUID, *, after: str | None = None) -> Found:
    """One part of a window: its messages the place may show now with ids after `after`, at
    most `OPEN_PAGE`, and where the next part starts (`Found.more_after`)."""
    first = await _decided(ask.sessions, ask.place)
    return await _release(ask, first, [window], "", after=after or "0", page=OPEN_PAGE)


async def _decided(sessions: async_sessionmaker[AsyncSession], place: CallPlace) -> PlaceDecision:
    decision = await place_decision(sessions, place)
    if decision.audience.place == "unknown":
        raise PlaceUnknown
    return decision


async def _own_audience(ask: Asking) -> Audience | None:
    """What the person could read in their own place, where it is not this one: the same
    decision, asked for a DM with Daimon on Discord in the same workspace (the place a
    private answer runs in). None in their own place, or when it decides nothing."""
    place = ask.place
    if not place.hide_personal:
        return None
    own = CallPlace(
        place.tenant_id,
        "turn",
        "discord",
        "dm",
        place.person,
        place.asker_user_id if place.platform == "discord" else None,
        None,
    )
    audience = (await place_decision(ask.sessions, own)).audience
    return audience if audience.place == "private" else None


async def _release(
    ask: Asking,
    first: PlaceDecision,
    windows: list[uuid.UUID],
    query: str,
    *,
    after: str | None = None,
    page: int | None = None,
) -> Found:
    """Confirm older messages with Discord, decide the place again, and release.

    `first` lists the candidates: every message of the windows, or for a part of one
    window (`page`) those after `after`, at most `page`. A part ends before the first
    older message this call could not ask Discord about, so the next part starts there.
    Once Discord was asked, which takes time, the place is decided again, and the release
    takes that decision's rooms and thread rule (`_released`)."""
    tenant = ask.place.tenant_id
    limit = None if page is None else page + 1
    async with ask.connect() as conn:
        await _scope(conn, tenant)
        candidates = [
            _Stale(str(unit), str(room), str(msg_id), int(stamp), edited_at, bool(seen))
            for unit, room, msg_id, stamp, edited_at, seen in await conn.execute(
                text(
                    f"SELECT unit, room, id, stamp, edited_at, seen FROM {ask.schema}.candidates("
                    "CAST(:t AS uuid), CAST(:parts AS uuid[]), CAST(:rooms AS text[]),"
                    " CAST(:threads AS text[]), :within, :after, :n)"
                ),
                {
                    **_where(tenant, first.audience),
                    "parts": windows,
                    "within": ask.within,
                    "after": after,
                    "n": limit,
                },
            )
        ]
    more = page is not None and len(candidates) > page
    candidates = candidates[:page]
    checked = await _confirm(ask, [c for c in candidates if not c.seen])
    cut = min(
        (i for room, i in checked.frontier.items() if room not in checked.denied), default=None
    )
    kept = [c for c in candidates if cut is not None and int(c.id) < cut]
    if page is not None and cut is not None and kept:
        # The part ends where the checks stopped; the next starts there. With nothing
        # before that point, what is unchecked is left out so the reading moves on.
        candidates, more = kept, True
    through = None if page is None else (candidates[-1].id if candidates else after)
    decision = await place_decision(ask.sessions, ask.place) if checked.asked else first
    busy = False
    for _ in range(_ATTEMPTS):
        try:
            found = await _released(
                ask, decision, windows, query, candidates, checked, after, through
            )
        except _MovedOn as moved:
            decision, busy = moved.decision, False
            continue
        except _Busy:
            busy = True
            await _pause()
            decision = await place_decision(ask.sessions, ask.place)
            continue
        return replace(found, more_after=through if more else None)
    raise Busy if busy else PlaceUnknown


_ATTEMPTS: Final = 3
"""Releases a call tries while the place's decision keeps moving on, or a writer holds what
the release must lock."""
_PAUSE_S: Final = 0.05
"""How long a release waits before trying again after meeting a writer's lock: a copy
worker's write holds its rows for one short transaction."""


async def _pause() -> None:
    await asyncio.sleep(_PAUSE_S)


class Busy(Exception):
    """The copy is being written where the release must read, or the access policy is being
    changed, every time this call tried; nothing is shown this time."""


class _MovedOn(Exception):
    def __init__(self, decision: PlaceDecision) -> None:
        self.decision = decision


class _Busy(Exception):
    pass


async def _released(
    ask: Asking,
    decision: PlaceDecision,
    windows: list[uuid.UUID],
    query: str,
    candidates: Sequence[_Stale],
    checked: _Checked,
    after: str | None,
    through: str | None,
) -> Found:
    """One release on `decision`. Its boundary is the commit of the reader transaction.

    After `release` ran, and holding its locks, the call takes the access policy's write
    fence shared (`lock_policy_writes_shared`, a try that never waits) in a session of
    Daimon's own database, decides the place last, compares, and commits the reader
    transaction, awaiting nothing else between the compare and that commit; the fence goes
    when its session closes, after the commit. Every policy write takes that fence
    exclusive first, so none lands between the last decision and the commit; while one is
    under way the release is undone and tried again (`_Busy`). A last decision that differs
    from `decision` in its rooms, thread rule, policy revision or facts generation undoes
    the release, receipt and all (`_MovedOn`).

    Not fenced: a change to Daimon's stored Discord facts (or a policy write that does not
    take the fence) that lands between the last decision and the commit. That is the same
    as an answer given just before the change; the next call sees it."""
    audience = decision.audience
    if audience.place == "unknown":
        raise PlaceUnknown
    rooms = set(audience.chat_rooms)
    # What the last decision no longer reads, and what Discord refused, is not confirmed.
    shown = {c.id for c in candidates}
    due = [c for c in candidates if not c.seen and c.unit in rooms and c.room not in checked.denied]
    confirmed = [
        c
        for c in checked.confirmed
        if c.id in shown and c.unit in rooms and c.room not in checked.denied
    ]
    tenant = ask.place.tenant_id
    async with ask.connect() as conn:
        await _scope(conn, tenant)
        try:
            rows = (
                await conn.execute(
                    text(
                        f"SELECT * FROM {ask.schema}.release(CAST(:t AS uuid),"
                        " CAST(:account AS uuid), :place, :tool, CAST(:parts AS uuid[]),"
                        " CAST(:rooms AS text[]), CAST(:threads AS text[]), :q, :within,"
                        " CAST(:checked AS text[]), CAST(:stamps AS bigint[]),"
                        " CAST(:denied AS text[]), :after, :through)"
                    ),
                    {
                        **_where(tenant, audience),
                        "parts": windows,
                        "within": ask.within,
                        "account": ask.place.person,
                        "place": _receipt_place(ask.place),
                        "tool": ask.tool,
                        "q": query,
                        "checked": [c.id for c in confirmed],
                        "stamps": [c.stamp for c in confirmed],
                        "denied": sorted(checked.denied),
                        "after": after,
                        "through": through,
                    },
                )
            ).all()
        except DBAPIError as error:
            if getattr(error.orig, "sqlstate", None) == _LOCKED:
                raise _Busy from None
            raise
        async with ask.sessions() as fence:
            try:
                await lock_policy_writes_shared(fence, tenant_id=tenant)
            except FenceUnavailable:
                raise _Busy from None
            last = await place_decision(ask.sessions, ask.place)
            if _basis(last) != _basis(decision):
                raise _MovedOn(last)  # leaving the transaction undoes the release and receipt
            await conn.commit()  # the release's boundary: nothing awaited since the compare
    grouped: dict[uuid.UUID, list[Message]] = {}
    for row in rows:
        grouped.setdefault(row.part_id, []).append(_message(row))
    return Found(
        tuple(tuple(messages) for messages in grouped.values()),
        unconfirmed=len(confirmed) < len(due),
        lost=bool(checked.denied & {c.room for c in candidates if c.unit in rooms}),
    )


_LOCKED: Final = "55P03"
"""Postgres's lock_not_available: a writer holds a row the release locks NOWAIT."""


def _basis(decision: PlaceDecision) -> tuple[object, ...]:
    """What a release was decided on: a change to any of it decides again."""
    audience = decision.audience
    return (
        audience.place,
        tuple(audience.chat_rooms),
        tuple(audience.threads_arg()),
        decision.policy_rev,
        decision.facts_generation,
    )


@dataclass(frozen=True)
class _Stale:
    """A candidate message, at the stamp a confirmation binds to."""

    unit: str
    room: str
    id: str
    stamp: int
    edited_at: datetime | None
    seen: bool = False
    """The worker read it again within the bound: shown without asking Discord."""


@dataclass
class _Checked:
    """What the checks with Discord found in one call."""

    confirmed: list[_Stale] = field(default_factory=list[_Stale])
    """Messages Discord returned with the same edit time."""
    denied: set[str] = field(default_factory=set[str])
    """Rooms and threads Discord refused: none of it shows in this call."""
    asked: bool = False
    """Discord was asked at all."""
    frontier: dict[str, int] = field(default_factory=dict[str, int])
    """Per room with older messages not yet asked about when the checks ended (the cap,
    the time budget, a rate limit, a failed read), the first of them."""


async def _confirm(ask: Asking, stale: Sequence[_Stale]) -> _Checked:
    """The older messages Discord returns now with the same edit time, read room by room
    from the oldest: at most `ask.checks` reads and `ask.budget` in all for the call. A
    room Discord refuses is left out whole; a rate limit ends the checks."""
    found = _Checked()
    if ask.check is None or not stale:
        return found
    with contextlib.suppress(TimeoutError):
        async with asyncio.timeout(ask.budget.total_seconds()):
            await _check_rooms(ask, ask.check, stale, found)
    return found


async def _check_rooms(
    ask: Asking, check: DiscordCheck, stale: Sequence[_Stale], found: _Checked
) -> None:
    by_room: dict[str, list[_Stale]] = {}
    for row in stale:
        by_room.setdefault(row.room, []).append(row)
    for room, rows in by_room.items():
        found.frontier[room] = min(int(r.id) for r in rows)
    calls = 0
    for room, rows in by_room.items():
        pending: list[_Stale] = sorted(rows, key=lambda r: int(r.id))
        while pending and calls < ask.checks:
            calls += 1
            found.asked = True
            got = await check(room.rsplit(":", 1)[1], str(int(pending[0].id) - 1))
            if got == "denied":
                found.denied.add(room)
                found.confirmed = [c for c in found.confirmed if c.room != room]
                found.frontier.pop(room, None)
                break
            if got == "limited":
                return  # Discord asks to wait: no more checks in this call
            if got == "failed":
                break  # this room is not confirmed this time
            live = dict(got)
            top = max(int(i) for i in live) if len(got) >= CHECK_PAGE else None
            reached = [r for r in pending if top is None or int(r.id) <= top]
            found.confirmed += [r for r in reached if r.id in live and live[r.id] == r.edited_at]
            pending = pending[len(reached) :]
            if pending:
                found.frontier[room] = int(pending[0].id)
            else:
                found.frontier.pop(room, None)


def _room_key(channels: tuple[str, ...], *audiences: Audience | None) -> str | None:
    """The history key of the first of the rooms, by their Discord ids, a place reads."""
    keys = [k for a in audiences if a is not None for k in a.chat_rooms]
    return next((k for k in keys if k.rsplit(":", 1)[1] in channels), None)


def _where(tenant: uuid.UUID, audience: Audience) -> dict[str, Any]:
    return {"t": tenant, "rooms": list(audience.chat_rooms), "threads": audience.threads_arg()}


def _receipt_place(place: CallPlace) -> str:
    """The place a receipt names: how the call came, the chat app, the kind and the room."""
    return ":".join(part or "" for part in (*place.path, place.speaks_in))


async def _scope(conn: AsyncConnection, tenant: uuid.UUID) -> None:
    await conn.execute(text("SELECT set_config('daimon.tenant_id', :t, true)"), {"t": str(tenant)})


async def _scalar(conn: AsyncConnection, sql: str, params: dict[str, Any]) -> Any:  # noqa: ANN401
    return (await conn.execute(text(sql), params)).scalar_one()


def _message(row: Any) -> Message:  # noqa: ANN401
    return Message(
        window=row.part_id,
        id=row.id,
        unit=row.unit,
        room=row.room,
        thread=row.thread,
        sent_at=row.sent_at,
        author=row.author,
        bot=row.author_is_bot,
        text=row.text,
        edited_at=row.edited_at,
        files=tuple(row.attachments or ()),
        matched=row.matched,
    )


__all__ = [
    "CHECK_PAGE",
    "OPEN_PAGE",
    "Asking",
    "Busy",
    "CheckFailed",
    "DiscordCheck",
    "Filters",
    "Found",
    "Message",
    "PlaceUnknown",
    "open_window",
    "search",
]
