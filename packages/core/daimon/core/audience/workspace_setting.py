"""The workspace a transaction names: the row policies of the data store read it.

``daimon.tenant_id`` is set for one transaction. A policy keyed by it lets a writer touch only
that workspace's rows, so a write can never land in another workspace's.
"""

from __future__ import annotations

from daimon.core.ids import TenantId
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

__all__ = ["scope"]


async def scope(conn: AsyncConnection, tenant_id: TenantId) -> None:
    """Name the workspace this transaction reads and writes (local to the transaction)."""
    await conn.execute(
        text("SELECT set_config('daimon.tenant_id', :w, true)"), {"w": str(tenant_id)}
    )
