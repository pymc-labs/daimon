"""Daimon-owned memory stores, for self-hosted turns (`memory_store.SelfHostedMemoryStore`).

A store is one per live (tenant, agent, scope); `scope` is `shared`,
`personal:<account id>` or `channel:<platform>:<channel id>`. Writes and deletes
compare the content hash the caller listed, so a memory changed meanwhile is kept.
"""

from __future__ import annotations

import hashlib
import uuid

from daimon.core._models import SelfHostedMemory, SelfHostedMemoryStore
from sqlalchemy import ColumnElement, delete, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

type MemoryRow = tuple[uuid.UUID, str, str]
"""`(id, path, content_sha256)` of one memory."""


def content_sha256(content: str) -> str:
    return hashlib.sha256(content.encode()).hexdigest()


SHARED_SCOPE = "shared"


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
    """The live store at `scope`, created on first use; concurrent callers get the same one."""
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
