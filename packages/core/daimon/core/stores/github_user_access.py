"""What Daimon keeps of a person's own GitHub access, as account erasure counts and removes it.

The per-person GitHub access cache (which repositories a person's GitHub account may read)
is the person's. Erasure calls these two whatever the `github_user_access` switch says:
a cache filled while the switch was Report only is still theirs. Until the cache exists they
find nothing.
"""

from __future__ import annotations

import uuid
from typing import Final

from sqlalchemy.ext.asyncio import AsyncSession

TABLES: Final[tuple[str, ...]] = ()
"""The modelled tables these cover, for the privacy guard (`test_privacy`)."""


async def count_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """How many cached rows erasure would remove for the account."""
    del session, account_id
    return 0


async def delete_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """Remove the account's cached rows; how many went."""
    del session, account_id
    return 0
