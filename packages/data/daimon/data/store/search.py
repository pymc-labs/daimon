"""The store's search: by words, and by meaning where the database has pgvector.

Each arm is a SQL function that runs with its caller's rights (the read role's, after
``open_read``) and reads only the views, whose owner's row policy keeps a row only when the
transaction's read context lists it. So a day the reader may not read is gone before
anything is ranked or cut to the limit. Both arms take the query as text: the words, or the
embedding written as pgvector reads it (``vector_literal``).

``rank_text`` and ``rank_vectors`` run in a transaction whose read context is already open
(``open_for``); ``search_text`` and ``search_vectors`` open one from holder keys first, as
tests and oracles do. A search by meaning needs its objects, which the migrate step adds
where pgvector is installed (``install_optional``); ``has_vector_search`` says whether they
are there for the read role.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from daimon.core.ids import HolderKey, RecordId, TenantId
from daimon.data.embed import checked_embedding
from daimon.data.store.read import RECORDS_VIEW, current_epochs, open_read, visible_to
from daimon.data.store.roles import reader_role
from daimon.data.store.write import all_rows, first_row
from pydantic import BaseModel, ConfigDict
from sqlalchemy.ext.asyncio import AsyncConnection

#: The search by words, made by the migration `data_search`.
TEXT_SEARCH = "data.search_text(text, integer)"
#: The search by meaning, and the view of the chunks' embeddings it reads: made by the
#: migrate step where pgvector is installed, never by a migration.
VECTOR_SEARCH = "data.search_vectors(text, integer)"
VECTORS_VIEW = "data.chunk_vectors_v"


@dataclass(frozen=True, slots=True)
class Hit:
    """One readable day that matched: its id and title, the part of it that matched best (one
    of its chunks), that part's score in its arm (higher is better; the two arms' scores are
    not comparable), and the id of the day's access expression (``acl``), which says why it
    was readable."""

    id: RecordId
    title: str
    text: str
    score: float
    acl: int


class _HitRow(BaseModel):
    model_config = ConfigDict(frozen=True)

    record_id: RecordId
    title: str
    chunk_text: str
    score: float
    acl: int

    def hit(self) -> Hit:
        return Hit(self.record_id, self.title, self.chunk_text, self.score, self.acl)


async def _open(
    conn: AsyncConnection,
    tenant_id: TenantId,
    held: Iterable[HolderKey],
    with_readers: Sequence[Iterable[HolderKey]] | None,
) -> None:
    epochs = await current_epochs(conn, tenant_id)
    visible = await visible_to(conn, tenant_id, held, with_readers=with_readers)
    await open_read(conn, tenant_id=tenant_id, visible=visible, epochs=epochs)


async def _ranked(conn: AsyncConnection, function: str, query: str, limit: int) -> list[Hit]:
    """The arm's hits in its order, each with its record's expression id, read from the
    records' view in the same statement."""
    rows = await all_rows(
        conn,
        _HitRow,
        "SELECT s.record_id, s.title, s.chunk_text, s.score, r.acl "
        f"FROM {function}(:q, :n) WITH ORDINALITY "
        "AS s(record_id, title, chunk_text, score, n) "
        f"JOIN {RECORDS_VIEW} r ON r.id = s.record_id ORDER BY s.n",
        {"q": query, "n": limit},
    )
    return [row.hit() for row in rows]


async def search_text(
    conn: AsyncConnection,
    tenant_id: TenantId,
    held: Iterable[HolderKey],
    query: str,
    *,
    limit: int,
    with_readers: Sequence[Iterable[HolderKey]] | None = (),
) -> list[Hit]:
    """The days a reader holding ``held`` may read whose words match ``query``, best first,
    at most ``limit``. Call it in a transaction of its own: it ends as the read role."""
    await _open(conn, tenant_id, held, with_readers)
    return await rank_text(conn, query, limit=limit)


async def rank_text(conn: AsyncConnection, query: str, *, limit: int) -> list[Hit]:
    """``search_text`` in a transaction whose read context is already open (``open_for``):
    ``websearch_to_tsquery`` against each chunk's words, scored by ``ts_rank``; a day's best
    chunk stands for it, a tie going to the earlier chunk; days by score, then title, then
    id."""
    return await _ranked(conn, "data.search_text", query, limit)


def vector_literal(embedding: Sequence[float]) -> str:
    """The text pgvector reads, ``[0.1,0.2,...]``; ``BadEmbedding`` (a ``ValueError``) unless
    ``EMBEDDING_WIDTH`` finite numbers, not all zero."""
    return "[" + ",".join(repr(x) for x in checked_embedding(embedding)) + "]"


async def search_vectors(
    conn: AsyncConnection,
    tenant_id: TenantId,
    held: Iterable[HolderKey],
    embedding: Sequence[float],
    *,
    limit: int,
    with_readers: Sequence[Iterable[HolderKey]] | None = (),
) -> list[Hit]:
    """The days a reader holding ``held`` may read nearest to ``embedding``, best first, at
    most ``limit``. Needs ``has_vector_search``; call it as ``search_text``."""
    literal = vector_literal(embedding)
    await _open(conn, tenant_id, held, with_readers)
    return await _ranked(conn, "data.search_vectors", literal, limit)


async def rank_vectors(
    conn: AsyncConnection, embedding: Sequence[float], *, limit: int
) -> list[Hit]:
    """``search_vectors`` in a transaction whose read context is already open: cosine
    distance to each embedded chunk, score ``1 - distance``; chunks with no embedding are left
    out; ties and order as ``rank_text``."""
    return await _ranked(conn, "data.search_vectors", vector_literal(embedding), limit)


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
    """Whether this database searches by meaning: the migrate step added its objects (where
    pgvector is installed) and the read role may use them. Without them a search is by words
    only, and the server adds nothing."""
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
