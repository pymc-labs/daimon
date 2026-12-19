"""Daimon-owned memory stores, for agents whose record is Daimon's (`memory_store`).

A store is one per live (tenant, agent, scope); `scope` is `shared`,
`personal:<account id>` or `channel:<platform>:<channel id>`. Writes and deletes
compare the content hash the caller listed, so a memory changed meanwhile is kept.
A write may not grow a store past `MAX_STORE_MEMORIES` or `MAX_STORE_BYTES`, nor change an
archived store (`check_room`).
"""

from __future__ import annotations

import hashlib
import uuid
from typing import Final

from daimon.core._models import SelfHostedMemory, SelfHostedMemoryStore
from daimon.core.stores import mux_erasure
from sqlalchemy import ColumnElement, delete, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

type MemoryRow = tuple[uuid.UUID, str, str]
"""`(id, path, content_sha256)` of one memory."""


def content_sha256(content: str) -> str:
    return hashlib.sha256(content.encode()).hexdigest()


SHARED_SCOPE = "shared"
MAX_STORE_MEMORIES: Final = 1000
MAX_STORE_BYTES: Final = 10_000_000


class MemoryWriteRefused(ValueError):
    """A write the store refuses; the message is safe to show."""


class MemoryStoreFull(MemoryWriteRefused):
    """A write that would grow a store past its caps."""


def personal_scope(account_id: uuid.UUID) -> str:
    return f"personal:{account_id}"


def channel_scope(platform: str, channel_id: str) -> str:
    return f"channel:{platform}:{channel_id}"


async def get_store_id(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID, scope: str
) -> uuid.UUID | None:
    """The live store at `scope`, or None."""
    return await session.scalar(
        select(SelfHostedMemoryStore.id).where(
            SelfHostedMemoryStore.tenant_id == tenant_id,
            SelfHostedMemoryStore.agent_id == agent_id,
            SelfHostedMemoryStore.scope == scope,
            SelfHostedMemoryStore.archived_at.is_(None),
        )
    )


async def ensure_store(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    scope: str,
    account_id: uuid.UUID | None = None,
) -> uuid.UUID:
    """The live store at `scope`, created on first use; concurrent callers get the same one.

    A personal store (`account_id`) is fenced: refused for an erased person, and an erasure
    waits until this transaction commits, so it never outlives the erasure.
    """
    if account_id is not None:
        await mux_erasure.fence_writers(session, str(account_id))
    await session.execute(
        pg_insert(SelfHostedMemoryStore)
        .values(tenant_id=tenant_id, agent_id=agent_id, scope=scope, account_id=account_id)
        .on_conflict_do_nothing(
            index_elements=["tenant_id", "agent_id", "scope"],
            index_where=SelfHostedMemoryStore.archived_at.is_(None),
        )
    )
    store_id = await get_store_id(session, tenant_id=tenant_id, agent_id=agent_id, scope=scope)
    assert store_id is not None  # inserted above, or by the concurrent winner
    return store_id


def _in_store(
    tenant_id: uuid.UUID, store_id: uuid.UUID
) -> tuple[ColumnElement[bool], ColumnElement[bool]]:
    return (SelfHostedMemory.tenant_id == tenant_id, SelfHostedMemory.store_id == store_id)


async def check_room(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    store_id: uuid.UUID,
    content: str,
    replacing: uuid.UUID | None = None,
    capped: bool = True,
) -> None:
    """Refuse a write of `content` (in place of memory `replacing`) to an archived store, or,
    when `capped`, one that grows the store past a cap: a store a convert carried over its caps
    (`memory_carry`) still takes edits and deletes that do not grow it.

    Locks the store's row until commit, so concurrent writers are counted one at a time and
    none writes once a convert archives the store.
    """
    archived = await session.scalar(
        select(SelfHostedMemoryStore.archived_at)
        .where(SelfHostedMemoryStore.id == store_id)
        .with_for_update()
    )
    if archived is not None:
        raise MemoryWriteRefused("This memory moved with its agent; view it again and retry.")
    if not capped:
        return
    length = func.octet_length(SelfHostedMemory.content)
    count, size, old = (
        await session.execute(
            select(
                func.count(),
                func.coalesce(func.sum(length), 0),
                func.coalesce(func.sum(length).filter(SelfHostedMemory.id == replacing), 0),
            ).where(*_in_store(tenant_id, store_id))
        )
    ).one()
    if replacing is None and count >= MAX_STORE_MEMORIES:
        raise MemoryStoreFull(
            f"This memory holds at most {MAX_STORE_MEMORIES} files; delete some first."
        )
    grown = size - old + len(content.encode())
    if grown > MAX_STORE_BYTES and grown > size:
        raise MemoryStoreFull(
            f"This memory holds at most {MAX_STORE_BYTES} bytes; delete or shorten some first."
        )


async def list_memories(
    session: AsyncSession, *, tenant_id: uuid.UUID, store_id: uuid.UUID
) -> list[MemoryRow]:
    """Every memory in the store, sorted by path."""
    rows = await session.execute(
        select(SelfHostedMemory.id, SelfHostedMemory.path, SelfHostedMemory.content_sha256)
        .where(*_in_store(tenant_id, store_id))
        .order_by(SelfHostedMemory.path)
    )
    return list(rows.tuples())


async def read_memory(
    session: AsyncSession, *, tenant_id: uuid.UUID, store_id: uuid.UUID, memory_id: uuid.UUID
) -> str | None:
    return await session.scalar(
        select(SelfHostedMemory.content).where(
            *_in_store(tenant_id, store_id), SelfHostedMemory.id == memory_id
        )
    )


async def create_memory(
    session: AsyncSession, *, tenant_id: uuid.UUID, store_id: uuid.UUID, path: str, content: str
) -> bool:
    """Save a new memory; False when `path` is taken."""
    created = await session.scalar(
        pg_insert(SelfHostedMemory)
        .values(
            tenant_id=tenant_id,
            store_id=store_id,
            path=path,
            content=content,
            content_sha256=content_sha256(content),
        )
        .on_conflict_do_nothing(index_elements=["store_id", "path"])
        .returning(SelfHostedMemory.id)
    )
    return created is not None


async def update_memory(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    store_id: uuid.UUID,
    memory_id: uuid.UUID,
    content: str,
    expected_sha256: str,
) -> bool:
    """Replace a memory's content; False when it is gone or changed since it was listed."""
    result = await session.execute(
        update(SelfHostedMemory)
        .where(
            *_in_store(tenant_id, store_id),
            SelfHostedMemory.id == memory_id,
            SelfHostedMemory.content_sha256 == expected_sha256,
        )
        .values(content=content, content_sha256=content_sha256(content), updated_at=func.now())
        .returning(SelfHostedMemory.id)
    )
    return result.scalar() is not None


async def delete_memory(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    store_id: uuid.UUID,
    memory_id: uuid.UUID,
    expected_sha256: str,
) -> bool:
    """Delete a memory; False when it is gone or changed since it was listed."""
    result = await session.execute(
        delete(SelfHostedMemory)
        .where(
            *_in_store(tenant_id, store_id),
            SelfHostedMemory.id == memory_id,
            SelfHostedMemory.content_sha256 == expected_sha256,
        )
        .returning(SelfHostedMemory.id)
    )
    return result.scalar() is not None


async def clear_memories(
    session: AsyncSession, *, tenant_id: uuid.UUID, store_id: uuid.UUID
) -> int:
    """Delete every memory in the store, which stays; returns how many."""
    result = await session.execute(
        delete(SelfHostedMemory)
        .where(*_in_store(tenant_id, store_id))
        .returning(SelfHostedMemory.id)
    )
    return len(result.all())


async def archive_stores_for_agent(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> int:
    """Stamp every live store of the agent archived: never used again, still erased by person."""
    result = await session.execute(
        update(SelfHostedMemoryStore)
        .where(
            SelfHostedMemoryStore.tenant_id == tenant_id,
            SelfHostedMemoryStore.agent_id == agent_id,
            SelfHostedMemoryStore.archived_at.is_(None),
        )
        .values(archived_at=func.now())
        .returning(SelfHostedMemoryStore.id)
    )
    return len(result.all())


async def archive_store(
    session: AsyncSession, *, tenant_id: uuid.UUID, store_id: uuid.UUID
) -> None:
    """Stamp the store archived: never used again, still erased with its person."""
    await session.execute(
        update(SelfHostedMemoryStore)
        .where(
            SelfHostedMemoryStore.tenant_id == tenant_id,
            SelfHostedMemoryStore.id == store_id,
            SelfHostedMemoryStore.archived_at.is_(None),
        )
        .values(archived_at=func.now())
    )


async def list_live_stores_for_agent(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> list[tuple[str, uuid.UUID | None, uuid.UUID]]:
    """Each live store of the agent as `(scope, account_id, store_id)`."""
    rows = await session.execute(
        select(
            SelfHostedMemoryStore.scope, SelfHostedMemoryStore.account_id, SelfHostedMemoryStore.id
        ).where(
            SelfHostedMemoryStore.tenant_id == tenant_id,
            SelfHostedMemoryStore.agent_id == agent_id,
            SelfHostedMemoryStore.archived_at.is_(None),
        )
    )
    return list(rows.tuples())


async def list_live_personal_stores(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_id: uuid.UUID
) -> list[tuple[uuid.UUID, uuid.UUID]]:
    """Each `(agent_id, store_id)` one person has in a workspace; archived ones left out."""
    rows = await session.execute(
        select(SelfHostedMemoryStore.agent_id, SelfHostedMemoryStore.id).where(
            SelfHostedMemoryStore.tenant_id == tenant_id,
            SelfHostedMemoryStore.account_id == account_id,
            SelfHostedMemoryStore.archived_at.is_(None),
        )
    )
    return list(rows.tuples())


async def list_shared_stores(
    session: AsyncSession, *, tenant_id: uuid.UUID | None = None
) -> list[tuple[uuid.UUID, uuid.UUID, uuid.UUID]]:
    """Each live shared store as `(tenant_id, agent_id, store_id)`, in one tenant or all."""
    query = select(
        SelfHostedMemoryStore.tenant_id, SelfHostedMemoryStore.agent_id, SelfHostedMemoryStore.id
    ).where(
        SelfHostedMemoryStore.scope == SHARED_SCOPE, SelfHostedMemoryStore.archived_at.is_(None)
    )
    if tenant_id is not None:
        query = query.where(SelfHostedMemoryStore.tenant_id == tenant_id)
    return list((await session.execute(query)).tuples())


async def count_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """Memories in the person's personal stores, archived ones included."""
    count = await session.scalar(
        select(func.count())
        .select_from(SelfHostedMemory)
        .join(SelfHostedMemoryStore, SelfHostedMemoryStore.id == SelfHostedMemory.store_id)
        .where(SelfHostedMemoryStore.account_id == account_id)
    )
    return count or 0


async def delete_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """Delete the person's personal stores and their memories; returns the memories deleted."""
    count = await count_for_account(session, account_id=account_id)
    await session.execute(
        delete(SelfHostedMemoryStore).where(SelfHostedMemoryStore.account_id == account_id)
    )
    return count


async def list_channel_stores_for_agent(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> list[tuple[str, str]]:
    """Each `(platform, channel_id)` the agent keeps a live channel store for."""
    scopes = await session.scalars(
        select(SelfHostedMemoryStore.scope).where(
            SelfHostedMemoryStore.tenant_id == tenant_id,
            SelfHostedMemoryStore.agent_id == agent_id,
            SelfHostedMemoryStore.scope.startswith("channel:"),
            SelfHostedMemoryStore.archived_at.is_(None),
        )
    )
    return [(platform, channel) for _, platform, channel in (s.split(":", 2) for s in scopes)]
