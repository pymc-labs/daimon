"""The store's search: by words through the one protected relation, and the previous
release's search by meaning, which answers nothing.

Every search reads ``data.chunk_search_v``, a security-barrier view of each chunk joined to
its record through ``data.records_v``, whose owner's row policies keep a row only when the
transaction's read context lists it, its source is published and its room and day are open. So
a day the reader may not read is gone before its words are matched, ranked, sorted or cut to
the limit. ``rank_text`` asks ``data.search_words`` in a transaction whose read context is
already open (``read_for``), and refuses a request the store will not run (``SearchRefused``)
before it reaches the database.

The previous release's search by meaning (``data.search_vectors`` over
``data.chunk_vectors_v``) read its vectors apart from that relation. The migrate step makes it
answer nothing and takes the read role's grant on the view away (``install_optional``), so
``has_vector_search`` says no and a search is by words.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Final, Literal

from daimon.core.data_store.query import all_rows, first_row
from daimon.core.data_store.roles import reader_role
from daimon.core.errors import DaimonError
from daimon.core.ids import RecordId
from daimon.data.embed import checked_embedding
from daimon.data.store.read import sql_state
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
    of its chunks), and that part's score (higher is better)."""

    id: RecordId
    title: str
    text: str
    score: float


class _HitRow(BaseModel):
    model_config = ConfigDict(frozen=True)

    record_id: RecordId
    title: str
    chunk_text: str
    score: float

    def hit(self) -> Hit:
        return Hit(self.record_id, self.title, self.chunk_text, self.score)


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
            "SELECT record_id, title, chunk_text, score FROM data.search_words(:q, :n, :s, :u)",
            {"q": query, "n": limit, "s": since, "u": until},
        )
    except DBAPIError as exc:
        if sql_state(exc) == REFUSED_STATE:
            raise SearchRefused("refused") from exc
        raise
    return [row.hit() for row in rows]


def vector_literal(embedding: Sequence[float]) -> str:
    """The text pgvector reads, ``[0.1,0.2,...]``; ``BadEmbedding`` (a ``ValueError``) unless
    ``EMBEDDING_WIDTH`` finite numbers, not all zero."""
    return "[" + ",".join(repr(x) for x in checked_embedding(embedding)) + "]"


async def rank_vectors(
    conn: AsyncConnection, embedding: Sequence[float], *, limit: int
) -> list[Hit]:
    """The days the open read context shows nearest to ``embedding``, best first, at most
    ``limit``; needs ``has_vector_search``. Cosine distance to each embedded chunk, score
    ``1 - distance``; chunks with no embedding are left out; ties and order as ``rank_text``."""
    rows = await all_rows(
        conn,
        _HitRow,
        "SELECT record_id, title, chunk_text, score FROM data.search_vectors(:q, :n)",
        {"q": vector_literal(embedding), "n": limit},
    )
    return [row.hit() for row in rows]


class _Present(BaseModel):
    model_config = ConfigDict(frozen=True)

    present: bool


#: Whether the embedding column is pgvector's type, and the read role may run the search and
#: read the view, and use the schema the extension lives in.
_HAS_VECTORS = f"""SELECT coalesce((
  SELECT has_function_privilege(r.name, f.oid, 'EXECUTE')
     AND has_table_privilege(r.name, v.oid, 'SELECT')
     AND has_schema_privilege(r.name, t.typnamespace, 'USAGE')
    FROM (SELECT CAST(:r AS name) AS name) r,
         (SELECT to_regprocedure('{VECTOR_SEARCH}') AS oid) f,
         (SELECT to_regclass('{VECTORS_VIEW}') AS oid) v,
         pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
         JOIN pg_extension e ON e.extname = 'vector' AND e.extnamespace = t.typnamespace
   WHERE a.attrelid = to_regclass('data.chunks') AND a.attname = 'embedding'
     AND NOT a.attisdropped AND t.typname = 'vector'
     AND f.oid IS NOT NULL AND v.oid IS NOT NULL), false) AS present"""


async def has_vector_search(conn: AsyncConnection) -> bool:
    """Whether this database searches by meaning: the read role may run the previous
    release's search by meaning and read its view. Where the protected relation is migrated
    the migrate step takes that view away from the read role, so this is false and a search
    is by words only."""
    found = await first_row(conn, _Present, _HAS_VECTORS, {"r": reader_role()})
    return found is not None and found.present


class _Type(BaseModel):
    model_config = ConfigDict(frozen=True)

    name: str


async def embedding_type(conn: AsyncConnection) -> str | None:
    """The embedding column's type, named in full with the schema it lives in (``public.
    vector(384)``), so a cast to it reads the same on any search path; None where the column
    does not exist."""
    found = await first_row(
        conn,
        _Type,
        "SELECT format('%I.%I(%s)', n.nspname, t.typname, a.atttypmod) AS name "
        "FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid "
        "JOIN pg_namespace n ON n.oid = t.typnamespace "
        "WHERE a.attrelid = to_regclass('data.chunks') AND a.attname = 'embedding' "
        "AND NOT a.attisdropped",
        {},
    )
    return None if found is None else found.name
