"""Embeddings are written after a record is stored, never in its write.

``embed_pending`` reads the chunks that lack an embedding in one short transaction, asks the
embedder outside any transaction, then writes each vector in a second one, only onto a chunk
whose words are still the ones embedded. So a slow model holds no lock, and a day the source
read again meanwhile keeps no vector of its old words. Nothing calls it in production yet.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence

from daimon.core.audience import scope
from daimon.core.data_store.failures import log_failure
from daimon.core.data_store.query import all_rows, first_row
from daimon.core.ids import TenantId
from daimon.data.embed import Embedder, checked_embedding
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from structlog.stdlib import BoundLogger, get_logger

log: BoundLogger = get_logger(__name__)


class _Pending(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: uuid.UUID
    text: str


def vector_literal(embedding: Sequence[float]) -> str:
    """The text pgvector reads, ``[0.1,0.2,...]``; ``BadEmbedding`` (a ``ValueError``) unless
    ``EMBEDDING_WIDTH`` finite numbers, not all zero."""
    return "[" + ",".join(repr(x) for x in checked_embedding(embedding)) + "]"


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


_PENDING = (
    "SELECT id, text FROM data.chunks WHERE tenant_id = :t "
    "AND embedding IS NULL ORDER BY occurred_at, id LIMIT :n"
)


async def _vectors(embedder: Embedder, pending: Sequence[_Pending]) -> list[str] | None:
    """The embedder's vector for each chunk, written as pgvector reads it; None when it
    fails. The embedder is another service: whatever it raises is logged here by its kind
    alone, since its message may repeat what the chunks say, and the chunks stay as they are,
    searchable by their words, for the next call to try again."""
    try:
        vectors = await embedder.embed([chunk.text for chunk in pending])
        if len(vectors) != len(pending):
            raise ValueError(f"{len(vectors)} vectors for {len(pending)} chunks")
        return [vector_literal(vector) for vector in vectors]
    except Exception as exc:  # the embedder's own failure, whatever it is: logged, never raised
        log_failure(log, "embedding_failed", exc, level="warning", chunks=len(pending))
        return None


async def embed_pending(
    engine: AsyncEngine, embedder: Embedder, tenant_id: TenantId, *, limit: int
) -> int:
    """Fill the embedding of up to ``limit`` chunks of the workspace that lack one, oldest
    first; returns how many were filled. Where the database has no embedding column it does
    nothing. When the embedder fails (it raises, or gives a vector of the wrong width or with
    a number that is not finite) it logs that and fills none."""
    async with engine.begin() as conn:
        vector = await embedding_type(conn)
        if vector is None:
            return 0
        await scope(conn, tenant_id)
        pending = await all_rows(conn, _Pending, _PENDING, {"t": tenant_id, "n": max(0, limit)})
    if not pending:
        return 0
    literals = await _vectors(embedder, pending)
    if literals is None:
        return 0
    filled = 0
    async with engine.begin() as conn:
        await scope(conn, tenant_id)
        # Chunk rows in id order, as a scrub's batch and word handling's take them.
        vectors = sorted(zip(pending, literals, strict=True), key=lambda p: p[0].id)
        for chunk, literal in vectors:
            done = await conn.execute(
                text(
                    f"UPDATE data.chunks SET embedding = CAST(CAST(:v AS text) AS {vector}) "
                    "WHERE tenant_id = :t AND id = :i AND text = :x "
                    "AND embedding IS NULL"
                ),
                {"v": literal, "t": tenant_id, "i": chunk.id, "x": chunk.text},
            )
            filled += done.rowcount
    return filled
