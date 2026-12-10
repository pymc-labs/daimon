"""The demo chat's one read: where the read rule is applied to stored records.

The caller builds the audience (who asks, from where, which rooms they read) from its own
call; this function applies it through the store's read entry (``read_for``), in one
transaction under one read context, so everything it returns was allowed under one decision.
With no audience it reads nothing. An audience that the directory, main's room facts or the
content moved past raises ``StaleRead`` (``MainMoved`` for main's facts) and returns nothing:
the caller builds it again. Main's facts are checked again after the last query
(`read_for`), so nothing is returned once they moved or lapsed before that check.

With words to look for it searches instead, by their words alone, in the same transaction
under the same read context. A period (``since``, ``until``) bounds either read by the days'
time, and a room (``room``) keeps either to that room's days and its threads', or a thread's
own id to that thread's. A read that
found nothing also says where the copy of the asker's own server stands (``copy_state``), so
an answer of nothing is never silent about a copy that is not readable at all; no other source
of the workspace is ever spoken of (``asker_server``).
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Literal

from daimon.core.audience import AudienceContext, scope
from daimon.core.data_store.query import all_rows
from daimon.core.ids import RecordId, RoomKey, SourceId, TenantId, room_platform, room_workspace
from daimon.data.connectors.discord import day_link
from daimon.data.store import (
    CHUNKS_VIEW,
    MAX_QUERY,
    RECORDS_VIEW,
    Coverage,
    Publication,
    SourceKind,
    coverage,
    rank_text,
    read_for,
    stale_reads,
)
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

__all__ = [
    "ANY_TIME",
    "COPYING",
    "HIDDEN",
    "MAX_QUERY",
    "MAX_RECORDS",
    "NOT_COPIED_YET",
    "TIMES_IN_UTC",
    "UNAVAILABLE",
    "UNREADABLE",
    "CopyState",
    "DemoRead",
    "DemoRecord",
    "Period",
    "copy_state",
    "notice_lines",
    "read_demo",
    "read_demo_records",
]

MAX_RECORDS = 20
"""The most records one read returns."""

#: The newest readable records in the period, then each one's readable chunks, both through
#: the views, so the records and the chunks policies each still decide. A record with no
#: readable chunk is passed over; an open end of the period bounds nothing. The records are
#: sorted on their own and their chunks fetched one record at a time in that order, so the
#: LIMIT stops the read after the first `n` records with a chunk, instead of joining and
#: grouping every readable chunk first. The inner sort is by time alone, a cheap key (a day is
#: stamped with its midnight, so every room's record of a day shares one); the outer one by
#: title and id within each time, which the LIMIT stops after the first few times. A subquery
#: with ORDER BY is not pulled up, so both sorts stay below the join and the final ORDER BY
#: adds none. A room (``:room``, None for every room) keeps the read to its days and its
#: threads' (a key that continues with `/`), and a thread named by its own id to that thread's
#: (the key of the same platform and workspace that ends with `/` and the id), beside the
#: period, before both sorts and the LIMIT.
NEWEST = (
    "SELECT r.id, r.title, c.text FROM (SELECT id, title, occurred_at FROM ("
    f"SELECT id, title, occurred_at FROM {RECORDS_VIEW} "
    "WHERE occurred_at >= coalesce(:since, '-infinity'::timestamptz) "
    "AND occurred_at < coalesce(:until, 'infinity'::timestamptz) "
    "AND (CAST(:room AS text) IS NULL OR payload->>'room' = CAST(:room AS text) "
    "OR starts_with(payload->>'room', CAST(:room AS text) || '/') "
    "OR (right(payload->>'room', length('/' || split_part(CAST(:room AS text), ':', 3))) "
    "= '/' || split_part(CAST(:room AS text), ':', 3) "
    "AND starts_with(payload->>'room', regexp_replace(CAST(:room AS text), '[^:]*$', '')))) "
    "ORDER BY occurred_at DESC) t "
    "ORDER BY occurred_at DESC, title, id) r CROSS JOIN LATERAL ("
    f"SELECT string_agg(text, '' ORDER BY ord) AS text FROM {CHUNKS_VIEW} "
    "WHERE record_id = r.id HAVING count(*) > 0) c "
    "ORDER BY r.occurred_at DESC, r.title, r.id LIMIT :n"
)


#: What the copy still owes the rooms the conversation's audience may read, one sentence each,
#: without a room's name or a number: a reader there knows these rooms, nobody else is named.
#: Each says only what its cause establishes.
COPYING = (
    "Part of this history is still being copied, which can take hours, so results may be missing."
)
UNREADABLE = "Some history here could not be copied because Daimon cannot access it."
HIDDEN = "Some history here is hidden for now."
UNAVAILABLE = "Some history here is not available in this copy."
NOT_COPIED_YET = "No copied history is available to search here yet."
#: Said once above the days a read returns: every time in them is in UTC, whether the day was
#: stored before its lines said so beside each time or after (`connectors.chat.day_line`).
TIMES_IN_UTC = "Times are in UTC."


def notice_lines(found: Coverage) -> tuple[str, ...]:
    """The sentences that apply to this coverage, in a fixed order."""
    return tuple(
        line
        for owed, line in (
            (found.copying, COPYING),
            (found.cannot, UNREADABLE),
            (found.hidden, HIDDEN),
            (found.absent, UNAVAILABLE),
        )
        if owed
    )


type CopyState = Literal["kept", "setting_up", "not_kept"]
"""Where the copy of the asker's server stands: published (``kept``), not set up or not yet
published (``setting_up``), or retired, being purged or purged (``not_kept``)."""


def copy_state(publications: Iterable[Publication]) -> CopyState:
    """Where the copy stands, from the publication of each source of the asker's server: none
    at all is a copy not set up."""
    found = set(publications)
    if "published" in found:
        return "kept"
    if not found or found & {"started", "shadow"}:
        return "setting_up"
    return "not_kept"


def asker_server(audience: AudienceContext) -> str | None:
    """The Discord server whose copy the asker may hear of: the one they ask in, a direct
    message included, when the directory says they read a room of it. None otherwise: then
    no source is theirs to hear of."""
    if room_platform(audience.place) != "discord":
        return None
    server = room_workspace(audience.place)
    rooms = audience.held_rooms
    mine = any(room_platform(r) == "discord" and room_workspace(r) == server for r in rooms)
    return server if mine else None


_PUBLICATIONS = (
    "SELECT publication FROM data.sources WHERE kind = 'discord' AND connection = :g "
    "AND status = 'active'"
)


class _Publication(BaseModel):
    publication: Publication


@dataclass(frozen=True, slots=True)
class Period:
    """The days a read keeps to, by their time: from ``since`` (included) to ``until`` (not
    included); either may be open. Both carry a time zone, and ``since`` comes first."""

    since: datetime | None = None
    until: datetime | None = None


ANY_TIME = Period()
"""Every day, whatever its time."""


@dataclass(frozen=True, slots=True)
class DemoRead:
    """What one read returned: the records, what the copy still owes the audience, and,
    when nothing was returned, where the workspace's copy stands."""

    records: list[DemoRecord]
    coverage: Coverage
    copy: CopyState = "kept"

    def notice(self) -> tuple[str, ...]:
        """The lines to say with the result."""
        return notice_lines(self.coverage)


@dataclass(frozen=True, slots=True)
class DemoRecord:
    """One stored record as the reader sees it: its id, title and text, and Discord's link to
    it (`day_links`): to its first message where the day names it, else to its room; None for
    a day of a source that is not Discord's."""

    id: RecordId
    title: str
    text: str
    link: str | None = None


class _Row(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: RecordId
    title: str
    text: str


#: Where each of the days read is, through the records view, so the policies decide this read
#: too: its source, its room and, where the day names it, its first message.
_PLACES = (
    "SELECT id, source_id, payload->>'room' AS room, payload->>'first_message' AS first_message "
    f"FROM {RECORDS_VIEW} WHERE id = ANY(:ids)"
)
#: The kind of each source the days read come from, read after the read context's release.
_KINDS = "SELECT id, kind FROM data.sources WHERE id = ANY(CAST(:s AS uuid[]))"


class _Place(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: RecordId
    source_id: SourceId
    room: str | None
    first_message: str | None


class _Kind(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: SourceId
    kind: SourceKind


async def _places(conn: AsyncConnection, records: list[DemoRecord]) -> dict[RecordId, _Place]:
    """Where each of ``records`` is, under the read's context."""
    if not records:
        return {}
    rows = await all_rows(conn, _Place, _PLACES, {"ids": [r.id for r in records]})
    return {row.id: row for row in rows}


async def day_links(
    conn: AsyncConnection, tenant: TenantId, read: DemoRead, places: dict[RecordId, _Place]
) -> DemoRead:
    """``read`` with each day's link in Discord, by its source's kind, read after the context's
    release in the read's transaction: a Discord source's day links to its first message where
    the day names it, else to its room, into the thread for a thread's day; a day of any other
    kind of source has none (`connectors.discord.day_link`). The one place a read's days get
    their links."""
    if not places:
        return read
    await scope(conn, tenant)
    sources = sorted({p.source_id for p in places.values()})
    rows = await all_rows(conn, _Kind, _KINDS, {"s": sources})
    kinds: dict[SourceId, SourceKind] = {k.id: k.kind for k in rows}

    def link(record: DemoRecord) -> str | None:
        place = places.get(record.id)
        kind = None if place is None else kinds.get(place.source_id)
        if place is None or kind is None:
            return None
        return day_link(kind, place.room, place.first_message)

    return replace(read, records=[replace(r, link=link(r)) for r in read.records])


async def read_demo(
    engine: AsyncEngine,
    audience: AudienceContext | None,
    *,
    limit: int = MAX_RECORDS,
    query: str | None = None,
    period: Period = ANY_TIME,
    room: RoomKey | None = None,
) -> DemoRead:
    """The records the asker may read from where they ask, at most ``limit`` (1 to
    ``MAX_RECORDS``), and what the copy still owes the rooms the conversation's audience may
    read, in one transaction under one read context, on every branch. With no ``query`` (or a
    blank one), the newest, with their text. With one (its first ``MAX_QUERY`` characters), the
    days whose words match it best, each with the part that matched. Either read keeps to the
    days in ``period`` and, with a ``room``, to the days of that room and of its threads (a key
    that continues with `/`), or, for a thread's own id, of that thread (a key of the same
    platform and workspace that ends with `/` and the id), inside the protected read, before
    sorting, ranking and the limit. Main's facts are checked at the audience's own time
    (``use_time``). Nothing returned, where the copy of the asker's server stands
    (``asker_server``) is read after the release, in the same transaction. With no audience
    nothing is read and nothing is said about the copy.

    A ``room`` only narrows: each day still passes the same permission check, and what the
    copy still owes is the audience's, whatever the room. A room that does not exist, is not
    copied, or that the asker or the place's audience may not read reads as one with nothing
    in it. Known limit: those answers are the same in content, but their timing is not made
    constant; a room's id is not guessable by someone who cannot see the room."""
    if audience is None:
        return DemoRead([], Coverage())
    limit = max(1, min(limit, MAX_RECORDS))
    words = (query or "").strip()[:MAX_QUERY]
    async with stale_reads(), engine.begin() as conn:
        async with read_for(conn, audience, clock=audience.use_time):
            found, places = await _read(conn, limit, words, period, room)
        found = await day_links(conn, audience.tenant_id, found, places)
        server = asker_server(audience)
        if found.records or server is None:
            return found
        await scope(conn, audience.tenant_id)
        rows = await all_rows(conn, _Publication, _PUBLICATIONS, {"g": server})
        return replace(found, copy=copy_state(row.publication for row in rows))


async def _read(
    conn: AsyncConnection, limit: int, words: str, period: Period, room: RoomKey | None
) -> tuple[DemoRead, dict[RecordId, _Place]]:
    """The read itself, under the open context: the newest days, or the matches of ``words``,
    then what the copy still owes, asked before and after the content; and where each day
    is (`day_links`)."""
    before = await coverage(conn)  # kept: a room may open between the queries below
    if not words:
        # As the searches run (`data.search_words`): at a few hundred thousand days the
        # planner prices this read past jit_above_cost, and compiling it costs more than it
        # saves. For this transaction only; the pooled connection keeps its default.
        await conn.execute(text("SET LOCAL jit = off"))
        bounds = {"since": period.since, "until": period.until, "room": room}
        result = await conn.execute(text(NEWEST), {"n": limit, **bounds})
        rows = [_Row.model_validate(row, from_attributes=True) for row in result]
        records = [DemoRecord(row.id, row.title, row.text) for row in rows]
        places = await _places(conn, records)
        return DemoRead(records, before.with_(await coverage(conn))), places
    # By words alone: a search by meaning may join these only behind a check that the database
    # is as the migrate step (`install_optional`) leaves it, built with it.
    hits = await rank_text(
        conn, words, limit=limit, since=period.since, until=period.until, room=room
    )
    records = [DemoRecord(hit.id, hit.title, hit.text) for hit in hits]
    places = await _places(conn, records)
    return DemoRead(records, before.with_(await coverage(conn))), places


async def read_demo_records(
    engine: AsyncEngine,
    audience: AudienceContext | None,
    *,
    limit: int = MAX_RECORDS,
    query: str | None = None,
    period: Period = ANY_TIME,
    room: RoomKey | None = None,
) -> list[DemoRecord]:
    """The records of `read_demo`, without what the copy still owes."""
    read = await read_demo(engine, audience, limit=limit, query=query, period=period, room=room)
    return read.records
