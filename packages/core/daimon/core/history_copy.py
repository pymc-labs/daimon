"""Whether Daimon keeps a copy of a workspace's history: the one rule every copier reads.

A copy is kept while `spaces` or `history_search` is Report only or On for the workspace:
both read it, and Report only measures on the data On would read. Keeping it changes
nothing a person sees; the history tools stay hidden and refused until `history_search` is
On. With both Off nothing is copied.
"""

from __future__ import annotations

import uuid

from daimon.core.features.snapshot import FeaturePlace, feature_in_or_none
from sqlalchemy.ext.asyncio import AsyncSession

COPY_SWITCHES = ("spaces", "history_search")
"""The switches that keep a copy, from Report only."""


async def copy_wanted(session: AsyncSession, tenant_id: uuid.UUID, platform: str) -> bool:
    """Whether a copy is kept for the workspace. Each switch is read in a savepoint of its
    own; one that cannot be read counts as Off."""
    place = FeaturePlace(tenant_id, platform)
    for key in COPY_SWITCHES:
        found = await feature_in_or_none(session, None, place, key)
        if found is not None and found.value in ("shadow", "on"):
            return True
    return False
