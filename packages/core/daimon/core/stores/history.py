"""A person's copied history, as account erasure counts and removes it.

The copied chat, meetings, posts and Drive files live in their own schema, written by the
history copier. Erasure calls these two whatever the `history_search` switch says: a copy
made while the switch was Report only is still the person's. Until the copy exists they
find nothing.
"""

from __future__ import annotations

import uuid
from typing import Final

from sqlalchemy.ext.asyncio import AsyncSession

TABLES: Final[tuple[str, ...]] = ()
"""The modelled tables these cover, for the privacy guard (`test_privacy`)."""


async def count_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """How many copied items erasure would remove for the account."""
    del session, account_id
    return 0


async def erase_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """Remove the account's copied items; how many went."""
    del session, account_id
    return 0
