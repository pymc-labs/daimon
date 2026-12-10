"""The store's search: by words, through the one protected relation.

Every search reads ``data.chunk_search_v``, a security-barrier view of each chunk joined to
its record through ``data.records_v``, whose owner's row policies keep a row only when the
transaction's read context lists it, its source is published and its room and day are open. So
a day the reader may not read is gone before its words are matched, ranked, sorted or cut to
the limit. ``rank_text`` asks ``data.search_words`` in a transaction whose read context is
already open (``read_for``), and refuses a request the store will not run (``SearchRefused``)
before it reaches the database.

No search is by meaning. The previous release's (``data.search_vectors`` over
``data.chunk_vectors_v``) read its vectors apart from that relation; nothing here calls it, and
the migrate step makes it answer nothing and takes the read role's grant on the view away
(``install_optional``).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Final, Literal

from daimon.core.data_store.failures import sql_state
from daimon.core.data_store.query import all_rows
from daimon.core.errors import DaimonError
from daimon.core.ids import RecordId
from daimon.data.store.read import RECORDS_VIEW
from pydantic import BaseModel, ConfigDict
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection

#: The search by words, made by the migration `data_search_barrier`.
WORDS_SEARCH = "data.search_words(text, integer, timestamptz, timestamptz)"
#: The previous release's search by meaning, and the view of the chunks' embeddings it read:
#: made by the migrate step where pgvector is installed, never by a migration.
VECTOR_SEARCH = "data.search_vectors(text, integer)"
VECTORS_VIEW = "data.chunk_vectors_v"

MAX_QUERY: Final = 500
"""The most characters of a query a search reads; ``data.search_words`` refuses more."""
MAX_LIMIT: Final = 100
"""The most days one search returns."""
#: The SQLSTATE ``data.search_words`` refuses a request with.
REFUSED_STATE: Final = "DA004"

type Refusal = Literal["too_long", "bad_limit", "bad_characters", "bad_period", "refused"]


class SearchRefused(DaimonError, ValueError):
    """A search the store will not run, and nothing was read. ``code`` says why; the message is
    the code alone, never the query, a parameter or anything stored."""

    def __init__(self, code: Refusal) -> None:
        super().__init__(code)
        self.code: Refusal = code


@dataclass(frozen=True, slots=True)
class Hit:
    """One readable day that matched: its id and title, the part of it that matched best (one
    of its chunks), that part's score (higher is better), the id of the day's access
    expression (``acl``), which says why it was readable, and the day's revision: a later
    read of the day with another revision reads other words (a scrub, or the day read again).
    No revision only on a database migrated to before days had one (`data_scrub`)."""

    id: RecordId
    title: str
    text: str
    score: float
    acl: int
    revision: int | None


class _HitRow(BaseModel):
    model_config = ConfigDict(frozen=True)

    record_id: RecordId
    title: str
    chunk_text: str
    score: float
    acl: int
    revision: int | None

    def hit(self) -> Hit:
        return Hit(
            self.record_id, self.title, self.chunk_text, self.score, self.acl, self.revision
        )


def _checked(query: str, limit: int, since: datetime | None, until: datetime | None) -> None:
    """Refuse what ``data.search_words`` would, and what the database cannot hold: a query
    over ``MAX_QUERY`` characters or with a NUL or a lone surrogate, a limit outside 0 to
    ``MAX_LIMIT``, a bound without a time zone, or ``since`` not before ``until``."""
    if len(query) > MAX_QUERY:
        raise SearchRefused("too_long")
    if "\x00" in query or not _encodes(query):
        raise SearchRefused("bad_characters")
    if not 0 <= limit <= MAX_LIMIT:
        raise SearchRefused("bad_limit")
    bounds = [b for b in (since, until) if b is not None]
    if any(b.tzinfo is None for b in bounds) or (since and until and since >= until):
        raise SearchRefused("bad_period")


def _encodes(query: str) -> bool:
    try:
        query.encode()
    except UnicodeEncodeError:
        return False
    return True


async def rank_text(
    conn: AsyncConnection,
    query: str,
    *,
    limit: int,
    since: datetime | None = None,
    until: datetime | None = None,
) -> list[Hit]:
    """The days the open read context (``read_for``) shows whose words match ``query``, best
    first, at most ``limit``, from ``since`` (included) to ``until`` (not included) where
    given. Each chunk is matched by its own word handling (``stemmed``: English stems; ``plain``:
    the words as written), with ``websearch_to_tsquery`` and scored by ``ts_rank``; a day's best
    chunk stands for it, a tie going to the earlier chunk; days by score, then title, then id.
    ``SearchRefused`` for a request the store will not run."""
    _checked(query, limit, since, until)
    try:
        rows = await all_rows(
            conn,
            _HitRow,
            # Each hit's record's expression id, read from the records' view in the same
            # statement, after the search has ranked only what the context shows.
            "SELECT s.record_id, s.title, s.chunk_text, s.score, r.acl, s.revision "
            "FROM data.search_words(:q, :n, :s, :u) WITH ORDINALITY "
            "AS s(record_id, title, chunk_text, score, revision, n) "
            f"JOIN {RECORDS_VIEW} r ON r.id = s.record_id ORDER BY s.n",
            {"q": query, "n": limit, "s": since, "u": until},
        )
    except DBAPIError as exc:
        if sql_state(exc) == REFUSED_STATE:
            raise SearchRefused("refused") from exc
        raise
    return [row.hit() for row in rows]
