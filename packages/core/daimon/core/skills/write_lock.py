"""One per-skill publication lock for writes that need a read and a provider call."""

from __future__ import annotations

import asyncio
import uuid
import weakref
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from daimon.core.db import allow_provider_lock_wait
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_LOCKS: weakref.WeakValueDictionary[str, asyncio.Lock] = weakref.WeakValueDictionary()


@asynccontextmanager
async def skill_write_lock(
    sessions: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID, skill_id: str
) -> AsyncIterator[None]:
    """Hold the local and database lock through version check and publication."""
    key = f"library_skill:{tenant_id}:{skill_id}"
    # Advisory locks are per connection, so order calls in this process first.
    local = _LOCKS.get(key) or _LOCKS.setdefault(key, asyncio.Lock())
    async with local, sessions() as session, session.begin():
        await allow_provider_lock_wait(session)
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": key}
        )
        yield
