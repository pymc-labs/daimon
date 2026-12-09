"""The workspace's features lock: every write of a workspace's features takes it until its
transaction ends (`daimon.core.stores.feature_values`), and a writer whose commit stands on a
feature's value shares it (`hold_features`). It is a transaction-scoped advisory lock, so a
login with no grant on main's `tenants` row, the data store's, can take it too.
"""

from __future__ import annotations

from daimon.core.ids import TenantId
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

_KEY = "hashtextextended('feature_values:' || :t, 0)"
_CHANGING = text(f"SELECT pg_advisory_xact_lock({_KEY})")
_HOLDING = text(f"SELECT pg_advisory_xact_lock_shared({_KEY})")


async def changing_features(session: AsyncSession, tenant_id: TenantId) -> None:
    """Take the workspace's features lock for a write of them, until the transaction ends."""
    await session.execute(_CHANGING, {"t": str(tenant_id)})


async def hold_features(conn: AsyncConnection, tenant_id: TenantId) -> None:
    """Hold the workspace's features as they stand until the caller's transaction ends: a
    write of any of them, at any tier, a row added or cleared, commits before this returns or
    waits for that end. Read the value after this, for a commit that stands on it.

    It waits for a write in flight, so take it after the transaction's other locks and wait
    on nothing after it: a writer may hold the `tenants` row while it waits here."""
    await conn.execute(_HOLDING, {"t": str(tenant_id)})
