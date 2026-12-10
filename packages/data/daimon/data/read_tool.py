"""Server history's one read: where the read rule is applied to stored records.

The caller builds the audience (who asks, from where, which rooms they read) from its own
call; this function applies it through the store's read entry (``read_for``), in one
transaction under one read context, so everything it returns was allowed under one decision.
With no audience it reads nothing. An audience that the directory, main's room facts or the
content moved past raises ``StaleRead`` (``MainMoved`` for main's facts) and returns nothing:
the caller builds it again. Main's facts are checked again after the last query
(`read_for`), so nothing is returned once they moved or lapsed before that check.

With words to look for it searches instead, by their words alone, in the same transaction
under the same read context. A period (``since``, ``until``) bounds either read by the days'
time. A read that found nothing also says where the copy of the asker's own server stands
(``copy_state``), so an answer of nothing is never silent about a copy that is not readable at
all; no other source of the workspace is ever spoken of (``asker_server``).

The call's read receipt is written in that transaction once the read's last check passed,
before the commit: each record it returns, with the access expression that let it be read.
Nothing is returned unless the receipt commits with the read (``ReceiptNotWritten``).
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Literal

from daimon.core.audience import AudienceContext, scope
from daimon.core.data_store.query import all_rows
from daimon.core.ids import RecordId, room_platform, room_workspace
from daimon.data.store import (
    CHUNKS_VIEW,
    MAX_QUERY,
    RECORDS_VIEW,
    CallReceipt,
    Coverage,
    Publication,
    ReceiptItem,
    commit_with_receipt,
    coverage,
    rank_text,
    read_for,
    stale_reads,
    write_read_receipt,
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
#: adds none. Each record's access expression id (``acl``) comes with it, for the receipt.
NEWEST = (
    "SELECT r.id, r.title, c.text, r.acl FROM (SELECT id, title, occurred_at, acl FROM ("
    f"SELECT id, title, occurred_at, acl FROM {RECORDS_VIEW} "
    "WHERE occurred_at >= coalesce(:since, '-infinity'::timestamptz) "
    "AND occurred_at < coalesce(:until, 'infinity'::timestamptz) ORDER BY occurred_at DESC) t "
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
    exprs: tuple[int, ...] = ()
    """Each record's access expression id, in the records' order: why it was readable."""
    copy: CopyState = "kept"

    def notice(self) -> tuple[str, ...]:
        """The lines to say with the result."""
        return notice_lines(self.coverage)


@dataclass(frozen=True, slots=True)
class DemoRecord:
    """One stored record as the reader sees it: its id, title and text."""

    id: RecordId
    title: str
    text: str


class _Row(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: RecordId
    title: str
    text: str
    acl: int


async def read_demo(
    engine: AsyncEngine,
    audience: AudienceContext | None,
    *,
    receipt: CallReceipt,
    limit: int = MAX_RECORDS,
    query: str | None = None,
    period: Period = ANY_TIME,
) -> DemoRead:
    """The records the asker may read from where they ask, at most ``limit`` (1 to
    ``MAX_RECORDS``), and what the copy still owes the rooms the conversation's audience may
    read, in one transaction under one read context, on every branch. With no ``query`` (or a
    blank one), the newest, with their text. With one (its first ``MAX_QUERY`` characters), the
    days whose words match it best, each with the part that matched. Either read keeps to the
    days in ``period``. Main's facts are checked at the audience's own time (``use_time``).
    With no audience nothing is read and nothing is said about the copy, and no receipt is
    written: the call's wrapper writes it.

    ``receipt`` is the call's. It commits with the read, after the read's last check:
    ``released`` with one item per record and the access expression that let it be read, or
    ``nothing``, the epochs the read was opened at and the workspace file's head revision it
    was decided under. Nothing returned, where the copy of the asker's server stands
    (``asker_server``) is read after that commit, so nothing reads between the read's last
    check and the deadline's; it reads no copied content."""
    if audience is None:
        return DemoRead([], Coverage())
    limit = max(1, min(limit, MAX_RECORDS))
    words = (query or "").strip()[:MAX_QUERY]
    async with stale_reads(), engine.connect() as conn:
        async with read_for(conn, audience, clock=audience.use_time) as opened:
            read = await _read(conn, limit, words, period)
        await write_read_receipt(
            conn,
            receipt,
            outcome="released" if read.records else "nothing",
            items=[
                ReceiptItem(str(record.id), "expression", expr_id=expr)
                for record, expr in zip(read.records, read.exprs, strict=True)
            ],
            epochs=opened.epochs,
            file_revision=opened.facts.revision,
        )
        await commit_with_receipt(conn, receipt)
        server = asker_server(audience)
        if read.records or server is None:
            return read
        async with conn.begin():
            await scope(conn, audience.tenant_id)
            rows = await all_rows(conn, _Publication, _PUBLICATIONS, {"g": server})
    return replace(read, copy=copy_state(row.publication for row in rows))


async def _read(conn: AsyncConnection, limit: int, words: str, period: Period) -> DemoRead:
    """The read itself, under the open context: the newest days, or the matches of ``words``,
    then what the copy still owes, asked before and after the content."""
    before = await coverage(conn)  # kept: a room may open between the queries below
    if not words:
        # As the searches run (`data.search_words`): at a few hundred thousand days the
        # planner prices this read past jit_above_cost, and compiling it costs more than it
        # saves. For this transaction only; the pooled connection keeps its default.
        await conn.execute(text("SET LOCAL jit = off"))
        bounds = {"since": period.since, "until": period.until}
        result = await conn.execute(text(NEWEST), {"n": limit, **bounds})
        rows = [_Row.model_validate(row, from_attributes=True) for row in result]
        records = [DemoRecord(row.id, row.title, row.text) for row in rows]
        exprs = tuple(row.acl for row in rows)
        return DemoRead(records, before.with_(await coverage(conn)), exprs)
    # By words alone: a search by meaning may join these only behind a check that the database
    # is as the migrate step (`install_optional`) leaves it, built with it.
    hits = await rank_text(conn, words, limit=limit, since=period.since, until=period.until)
    found = before.with_(await coverage(conn))
    records = [DemoRecord(hit.id, hit.title, hit.text) for hit in hits]
    return DemoRead(records, found, tuple(hit.acl for hit in hits))


async def read_demo_records(
    engine: AsyncEngine,
    audience: AudienceContext | None,
    *,
    receipt: CallReceipt,
    limit: int = MAX_RECORDS,
    query: str | None = None,
    period: Period = ANY_TIME,
) -> list[DemoRecord]:
    """The records of `read_demo`, without what the copy still owes."""
    read = await read_demo(
        engine, audience, receipt=receipt, limit=limit, query=query, period=period
    )
    return read.records
