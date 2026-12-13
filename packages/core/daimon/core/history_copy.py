"""Whether Daimon keeps a copy of a workspace's history: the one rule every copier reads.

A copy is kept while `spaces` or `history_search` is Report only or On for the workspace:
both read it, and Report only measures on the data On would read. Keeping it changes
nothing a person sees; the history tools stay hidden and refused until `history_search` is
On. With both Off nothing is copied.

The copy's text goes to the embeddings provider for search by meaning only while
`history_search` itself is Report only or On (`embedding_wanted`): a copy kept for Spaces
alone sends nothing.
"""

from __future__ import annotations

import uuid

from daimon.core.features.snapshot import FeaturePlace, feature_in_or_none
from sqlalchemy.ext.asyncio import AsyncSession

COPY_SWITCHES = ("spaces", "history_search")
"""The switches that keep a copy, from Report only."""
EMBED_SWITCHES = ("history_search",)
"""The switch that lets the copy's text go to the embeddings provider, from Report only."""


async def copy_wanted(session: AsyncSession, tenant_id: uuid.UUID, platform: str) -> bool:
    """Whether a copy is kept for the workspace. Each switch is read in a savepoint of its
    own; one that cannot be read counts as Off."""
    return await _any_from_report_only(session, tenant_id, platform, COPY_SWITCHES)


async def embedding_wanted(session: AsyncSession, tenant_id: uuid.UUID, platform: str) -> bool:
    """Whether the copy's windows may go to the embeddings provider for their meaning
    vectors. A switch that cannot be read counts as Off."""
    return await _any_from_report_only(session, tenant_id, platform, EMBED_SWITCHES)


async def _any_from_report_only(
    session: AsyncSession, tenant_id: uuid.UUID, platform: str, keys: tuple[str, ...]
) -> bool:
    place = FeaturePlace(tenant_id, platform)
    for key in keys:
        found = await feature_in_or_none(session, None, place, key)
        if found is not None and found.value in ("shadow", "on"):
            return True
    return False
