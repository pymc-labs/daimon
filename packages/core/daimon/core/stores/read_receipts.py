"""Read receipts as main's login keeps them: retention and erasure.

Server history writes a receipt for each call of its tools as the data store's login, which may
insert and read receipts and never change or delete one (`daimon.data.store.receipts`). Main's
login owns the tables (`data.read_receipts` and their items) and is the one path that removes
an old receipt or clears a person from one. An item goes with its receipt.

Callers own the transaction.
"""

from __future__ import annotations

from datetime import datetime

from daimon.core.ids import AccountId, TenantId
from sqlalchemy import CursorResult, text
from sqlalchemy.ext.asyncio import AsyncSession

_PRUNE = text(
    "DELETE FROM data.read_receipts WHERE id IN (SELECT id FROM data.read_receipts "
    "WHERE tenant_id = :t AND created_at < :before ORDER BY created_at LIMIT :n)"
)
_ERASE_ASKER = text("UPDATE data.read_receipts SET account_id = NULL WHERE account_id = :a")
_ERASE_OWNER = text(
    "UPDATE data.read_receipt_items SET owner_account_id = NULL WHERE owner_account_id = :a"
)


async def prune_receipts(
    session: AsyncSession, *, tenant_id: TenantId, older_than: datetime, limit: int
) -> int:
    """Remove at most ``limit`` of the workspace's receipts written strictly before
    ``older_than``, oldest first, with their items; how many went."""
    result = await session.execute(_PRUNE, {"t": tenant_id, "before": older_than, "n": limit})
    return result.rowcount if isinstance(result, CursorResult) else 0


async def erase_account_for_privacy(session: AsyncSession, *, account_id: AccountId) -> None:
    """Clear the person from every receipt: as the one who asked, and as the owner of an item
    released to someone else. Each item keeps why it was readable."""
    await session.execute(_ERASE_ASKER, {"a": account_id})
    await session.execute(_ERASE_OWNER, {"a": account_id})
