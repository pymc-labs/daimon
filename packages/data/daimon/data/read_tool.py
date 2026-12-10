"""The demo chat's one read: where the read rule is applied to stored records.

The caller builds the audience (who asks, from where, which rooms they read) from its own
call; this function applies it through the store's read entry (``read_for``), in one
transaction under one read context, so everything it returns was allowed under one decision.
With no audience it reads nothing. An audience that the directory, main's room facts or the
content moved past raises ``StaleRead`` (``MainMoved`` for main's facts) and returns nothing:
the caller builds it again. Main's facts are checked again after the last query
(`read_for`), so nothing is returned once they moved or lapsed before that check.

With words to look for it searches instead: the query is embedded first, outside any
transaction, then one transaction under one read context ranks the readable days by their
words and, where the database searches by meaning and the query was embedded, by meaning too.
A period (``since``, ``until``) bounds either read by the days' time.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

from daimon.core.audience import AudienceContext
from daimon.core.ids import RecordId
from daimon.data.embed import BadEmbedding, Embedder, checked_embedding
from daimon.data.store import (
    CHUNKS_VIEW,
    MAX_QUERY,
    RECORDS_VIEW,
    Coverage,
    Hit,
    check_read_context,
    coverage,
    has_vector_search,
    is_stale,
    rank_text,
    rank_vectors,
    read_for,
    sql_state,
    stale_reads,
)
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from structlog.stdlib import BoundLogger, get_logger

__all__ = [
    "ANY_TIME",
    "COPYING",
    "HIDDEN",
    "MAX_QUERY",
    "MAX_RECORDS",
    "NOT_COPIED_YET",
    "UNAVAILABLE",
    "UNREADABLE",
    "DemoRead",
    "DemoRecord",
    "Period",
    "notice_lines",
    "read_demo",
    "read_demo_records",
]

log: BoundLogger = get_logger(__name__)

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
#: adds none.
NEWEST = (
    "SELECT r.id, r.title, c.text FROM (SELECT id, title, occurred_at FROM ("
    f"SELECT id, title, occurred_at FROM {RECORDS_VIEW} "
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
COPYING = "Part of this history is still being copied, so results may be missing."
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
    """What one read returned: the records, and what the copy still owes the audience."""

    records: list[DemoRecord]
    coverage: Coverage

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


async def read_demo(
    engine: AsyncEngine,
    audience: AudienceContext | None,
    *,
    limit: int = MAX_RECORDS,
    query: str | None = None,
    period: Period = ANY_TIME,
    embedder: Embedder | None = None,
) -> DemoRead:
    """The records the asker may read from where they ask, at most ``limit`` (1 to
    ``MAX_RECORDS``), and what the copy still owes the rooms the conversation's audience may
    read, in one transaction under one read context, on every branch. With no ``query`` (or a
    blank one), the newest, with their text. With one (its first ``MAX_QUERY`` characters), the
    days that match it best, each with the part that matched: the matches by words first, then
    the matches by meaning not already there, where the database searches by meaning and
    ``embedder`` embedded the query. A query that cannot be embedded, or a search by meaning
    the database fails, is logged and the matches by words returned. Either read keeps to the
    days in ``period``. Main's facts are checked at the audience's own time (``use_time``).
    With no audience nothing is read and nothing is said about the copy."""
    if audience is None:
        return DemoRead([], Coverage())
    limit = max(1, min(limit, MAX_RECORDS))
    words = (query or "").strip()[:MAX_QUERY]
    embedding = await _embedded(embedder, words) if words else None
    async with stale_reads(), engine.begin() as conn:
        by_meaning = embedding is not None and await has_vector_search(conn)
        async with read_for(conn, audience, clock=audience.use_time):
            return await _read(conn, limit, words, period, embedding if by_meaning else None)


async def _read(
    conn: AsyncConnection,
    limit: int,
    words: str,
    period: Period,
    embedding: Sequence[float] | None,
) -> DemoRead:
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
        return DemoRead(records, before.with_(await coverage(conn)))
    hits = await rank_text(conn, words, limit=limit, since=period.since, until=period.until)
    if embedding is not None:
        hits = _merged(hits, await _by_meaning(conn, embedding, limit), limit)
    found = before.with_(await coverage(conn))
    return DemoRead([DemoRecord(hit.id, hit.title, hit.text) for hit in hits], found)


async def read_demo_records(
    engine: AsyncEngine,
    audience: AudienceContext | None,
    *,
    limit: int = MAX_RECORDS,
    query: str | None = None,
    period: Period = ANY_TIME,
    embedder: Embedder | None = None,
) -> list[DemoRecord]:
    """The records of `read_demo`, without what the copy still owes."""
    read = await read_demo(
        engine, audience, limit=limit, query=query, period=period, embedder=embedder
    )
    return read.records


async def _by_meaning(conn: AsyncConnection, embedding: Sequence[float], limit: int) -> list[Hit]:
    """The matches by meaning, in a savepoint: they only add to the matches by words. Where
    they fail (the database raises, short of a stale read context, which voids both, or the
    embedding is refused), that is logged by its kind alone, since its message may repeat the
    query's vector, and none are added. The words' read context is then checked as it stands,
    so a stale one still voids their hits when the failure came before the database checked
    it."""
    try:
        async with conn.begin_nested():
            return await rank_vectors(conn, embedding, limit=limit)
    except DBAPIError as exc:
        if is_stale(exc):
            raise
        log.warning("search_by_meaning_failed", error=type(exc).__name__, state=sql_state(exc))
    except BadEmbedding as exc:
        log.warning("search_by_meaning_failed", error=type(exc).__name__, state=None)
    await check_read_context(conn)
    return []


def _merged(by_words: list[Hit], by_meaning: list[Hit], limit: int) -> list[Hit]:
    """The matches by words, then those by meaning not already there, cut to ``limit``."""
    seen = {hit.id for hit in by_words}
    return [*by_words, *(hit for hit in by_meaning if hit.id not in seen)][:limit]


async def _embedded(embedder: Embedder | None, words: str) -> Sequence[float] | None:
    """The query's embedding, or None where there is no embedder or it fails. The embedder is
    another service: whatever it raises, or a vector the store cannot search with, is logged
    by its kind alone, since its message may repeat the query's words, and the search goes on
    by words."""
    if embedder is None:
        return None
    try:
        [vector] = await embedder.embed([words])
        return checked_embedding(vector)
    except Exception as exc:  # the embedder's own failure, whatever it is: logged, never raised
        log.warning("query_embedding_failed", error=type(exc).__name__)
        return None
