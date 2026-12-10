"""The workspace's features lock: a write of a feature that a process outside main resolves
from the workspace's own rows (`NARROW_KEYS`, `daimon.core.features.narrow`), at any tier, a
row added or cleared, takes it until its transaction ends
(`daimon.core.stores.feature_values`), and a writer whose commit stands on such a feature's
value shares it (`hold_features`). A write of any other feature takes nothing here. It is a
transaction-scoped advisory lock, so a login with no grant on main's `tenants` row, the data
store's, can take it too.

A feature write takes this lock last: after the feature's row and the `tenants` row it moves
the revision on (and `lock_tenant` before both, where the writer reads before it changes). A
holder takes no row of main's and waits on nothing after it, so a write of such a feature
waits here at most until a holder's transaction ends.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Final

from daimon.core.ids import TenantId
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

#: The features a process outside main reads from the workspace's own rows, and so holds.
NARROW_KEYS: Final = frozenset({"demo_workspace"})

_KEY = "hashtextextended('feature_values:' || :t, 0)"
_CHANGING = text(f"SELECT pg_advisory_xact_lock({_KEY})")
_HOLDING = text(f"SELECT pg_advisory_xact_lock_shared({_KEY})")


async def changing_features(
    session: AsyncSession, tenant_id: TenantId, keys: Iterable[str]
) -> None:
    """Take the workspace's features lock for a write of ``keys``, until the transaction ends,
    when one of them is in `NARROW_KEYS`."""
    if not NARROW_KEYS.isdisjoint(keys):
        await session.execute(_CHANGING, {"t": str(tenant_id)})


async def hold_features(conn: AsyncConnection, tenant_id: TenantId) -> None:
    """Hold the workspace's `NARROW_KEYS` features as they stand until the caller's
    transaction ends: a write of one, at any tier, a row added or cleared, commits before
    this returns or waits for that end. Read the value after this, for a commit that stands
    on it.

    It waits for a write in flight, so take it after the transaction's other locks and wait
    on nothing after it: a writer may hold the `tenants` row while it waits here."""
    await conn.execute(_HOLDING, {"t": str(tenant_id)})
