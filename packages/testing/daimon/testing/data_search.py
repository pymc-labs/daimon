"""The store's search as tests and oracles ask it: from the holder keys a reader holds.

The product reads through an audience (``open_for``); these open a read context from holder
keys instead, then rank through the store's own search (``rank_text``, ``rank_vectors``). Call
each in a transaction of its own: it ends as the read role.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence

from daimon.core.ids import HolderKey, TenantId
from daimon.data.embed import checked_embedding
from daimon.data.store import Hit, current_epochs, open_read, rank_text, rank_vectors, visible_to
from sqlalchemy.ext.asyncio import AsyncConnection


async def _open(
    conn: AsyncConnection,
    tenant_id: TenantId,
    held: Iterable[HolderKey],
    with_readers: Sequence[Iterable[HolderKey]] | None,
) -> None:
    epochs = await current_epochs(conn, tenant_id)
    visible = await visible_to(conn, tenant_id, held, with_readers=with_readers)
    await open_read(conn, tenant_id=tenant_id, visible=visible, epochs=epochs)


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
    at most ``limit``."""
    await _open(conn, tenant_id, held, with_readers)
    return await rank_text(conn, query, limit=limit)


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
    most ``limit``. Needs ``has_vector_search``. A bad embedding is refused before the read
    is opened."""
    checked = checked_embedding(embedding)
    await _open(conn, tenant_id, held, with_readers)
    return await rank_vectors(conn, checked, limit=limit)
