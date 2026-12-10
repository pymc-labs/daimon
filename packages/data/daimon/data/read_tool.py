"""The demo chat's one read: where the read rule is applied to stored records.

The caller builds the audience (who asks, from where, which rooms they read) from its own
call; this function applies it through the store's read entry (``open_for``), in one
transaction under one read context, so everything it returns was allowed under one decision.
An audience that has expired, or that the directory or the content moved past, raises
``StaleRead`` and reads nothing: the caller builds it again.

The call's read receipt is written in that transaction, after the rows and before the commit:
each record it returns, with the access expression that let it be read. Nothing is returned
unless the receipt commits with the read (``ReceiptNotWritten``).

With words to look for it searches instead: the query is embedded first, outside any
transaction, then one transaction under one read context ranks the readable days by their
words and, where the database searches by meaning and the query was embedded, by meaning too.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from daimon.core.audience import AudienceContext
from daimon.core.ids import RecordId
from daimon.data.embed import BadEmbedding, Embedder, checked_embedding
from daimon.data.store import (
    CHUNKS_VIEW,
    RECORDS_VIEW,
    CallReceipt,
    Hit,
    ReceiptItem,
    check_read_context,
    commit_with_receipt,
    has_vector_search,
    is_stale,
    open_for,
    rank_text,
    rank_vectors,
    sql_state,
    stale_reads,
    write_read_receipt,
)
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from structlog.stdlib import BoundLogger, get_logger

__all__ = ["MAX_QUERY", "MAX_RECORDS", "DemoRecord", "read_demo_records"]

log: BoundLogger = get_logger(__name__)

MAX_RECORDS = 20
"""The most records one read returns."""
MAX_QUERY = 500
"""The most characters of a query a search reads; the rest is left out."""

_NEWEST = (
    "SELECT r.id, r.title, string_agg(c.text, '' ORDER BY c.ord) AS text, r.acl "
    f"FROM {RECORDS_VIEW} r JOIN {CHUNKS_VIEW} c ON c.record_id = r.id "
    "GROUP BY r.id, r.title, r.occurred_at, r.acl "
    "ORDER BY r.occurred_at DESC, r.title, r.id LIMIT :n"
)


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


async def read_demo_records(
    engine: AsyncEngine,
    audience: AudienceContext,
    *,
    receipt: CallReceipt,
    limit: int = MAX_RECORDS,
    query: str | None = None,
    embedder: Embedder | None = None,
) -> list[DemoRecord]:
    """The records the asker may read from where they ask, at most ``limit`` (1 to
    ``MAX_RECORDS``), at the time of use on the audience's own clock. With no ``query`` (or a
    blank one), the newest, with their text. With one, the days that match it best, each
    with the part that matched: the matches by words first, then the matches by meaning not
    already there, where the database searches by meaning and ``embedder`` embedded the
    query. A query that cannot be embedded, or a search by meaning the database fails, is
    logged and the matches by words returned.

    ``receipt`` is the call's. It commits with the read: ``released`` with one item per record
    and the access expression that let it be read, or ``nothing``, the epochs the read was
    opened at and the workspace file's head revision it was decided under."""
    limit = max(1, min(limit, MAX_RECORDS))
    words = (query or "").strip()[:MAX_QUERY]
    embedding = await _embedded(embedder, words) if words else None
    async with stale_reads(), engine.connect() as conn:
        by_meaning = embedding is not None and await has_vector_search(conn)
        facts, epochs = await open_for(conn, audience, now=audience.use_time())
        if words:
            hits = await rank_text(conn, words, limit=limit)
            if by_meaning and embedding is not None:
                hits = _merged(hits, await _by_meaning(conn, embedding, limit), limit)
            found = [(DemoRecord(hit.id, hit.title, hit.text), hit.acl) for hit in hits]
        else:
            result = await conn.execute(text(_NEWEST), {"n": limit})
            rows = [_Row.model_validate(row, from_attributes=True) for row in result]
            found = [(DemoRecord(row.id, row.title, row.text), row.acl) for row in rows]
        await write_read_receipt(
            conn,
            receipt,
            outcome="released" if found else "nothing",
            items=[ReceiptItem(str(record.id), "expression", expr_id=acl) for record, acl in found],
            epochs=epochs,
            file_revision=facts.revision,
        )
        await commit_with_receipt(conn, receipt)
    return [record for record, _ in found]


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
