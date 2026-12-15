"""A person's copied history, as account erasure counts and removes it.

The copied chat, meetings, posts and Drive files live in their own schema, written by the
history copier, keyed by who wrote them where. Erasure reads the person's chat accounts
and accounts elsewhere before it removes any (`erasure.Subject`), and calls these two
whatever the `history_search` switch says: a copy made while the switch was Report only is
still the person's. Until the copy exists they find nothing.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from typing import Final

from sqlalchemy.ext.asyncio import AsyncSession

TABLES: Final[tuple[str, ...]] = ()
"""The modelled tables these cover, for the privacy guard (`test_privacy`)."""

ChatUser = tuple[uuid.UUID, str, str]
"""(workspace, chat app, user id) of one of the person's chat accounts."""


async def count_person(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
    chat_users: Sequence[ChatUser],
    external: Sequence[tuple[str, str]],
) -> int:
    """How many copied items erasure would remove for the person: by their account, their
    chat accounts and their accounts elsewhere (kind, value), all read before any went."""
    del session, account_id, chat_users, external
    return 0


async def erase_person(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
    chat_users: Sequence[ChatUser],
    external: Sequence[tuple[str, str]],
) -> int:
    """Remove the person's copied items; how many went."""
    del session, account_id, chat_users, external
    return 0
