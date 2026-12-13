"""Whether Daimon keeps a copy of a workspace's history: the one rule every copier reads.

A copy is kept while `spaces` or `history_search` is Report only or On for the workspace:
both read it, and Report only measures on the data On would read. Keeping it changes
nothing a person sees; the history tools stay hidden and refused until `history_search` is
On. With both Off nothing is copied.

The copy's text goes to the embeddings provider for search by meaning only while
`history_search` itself is Report only or On (`embedding_wanted`): a copy kept for Spaces
alone sends nothing.

Meetings are copied only while `history_search` itself is Report only or On
(`meetings_wanted`): a copy kept for Spaces alone never calls the meeting recorder and keeps
no meetings. The recorder's collections that some Space holds (`held_collections`) are the
only ones copied, and the only ones the recorder's webhook may ask to read again. The
workspace's sign-in to the recorder, with the webhook's signing secret, is the workspace's
copy key `RECORDER_KEY` (`key_home.copy_key`), held for the copy and never for a call.
"""

from __future__ import annotations

import uuid

from daimon.core.features.snapshot import FeaturePlace, feature_in_or_none
from daimon.core.spaces import spaces_of
from daimon.core.stores.access_policy import load_access_policy
from sqlalchemy.ext.asyncio import AsyncSession

COPY_SWITCHES = ("spaces", "history_search")
"""The switches that keep a copy, from Report only."""
EMBED_SWITCHES = ("history_search",)
"""The switch that lets the copy's text go to the embeddings provider, from Report only."""
MEETINGS_SWITCHES = ("history_search",)
"""The switch that lets the copy call the meeting recorder and keep meetings, from Report
only."""
RECORDER_KEY = "meetings"
"""The copy key (`integration_registry.COPY_KEYS`) of the workspace's sign-in to the meeting
recorder. Its values: `access_token`, `refresh_token`, `expires_at`, `token_url`,
`client_id`, and `webhook_secret` (the recorder's signing secret for this workspace's
webhook)."""


async def held_collections(session: AsyncSession, tenant_id: uuid.UUID) -> frozenset[str] | None:
    """The recorder collections some Space of the workspace holds; None when its Spaces
    cannot be read (a caller then drops nothing and records nothing)."""
    policy = await load_access_policy(session, tenant_id=tenant_id)
    try:
        spaces = spaces_of(policy.model_dump(mode="json"))
    except ValueError:
        return None
    return frozenset(c for space in spaces.values() for c in space.meetings)


async def copy_wanted(session: AsyncSession, tenant_id: uuid.UUID, platform: str) -> bool:
    """Whether a copy is kept for the workspace. Each switch is read in a savepoint of its
    own; one that cannot be read counts as Off."""
    return await _any_from_report_only(session, tenant_id, platform, COPY_SWITCHES)


async def meetings_wanted(
    session: AsyncSession, tenant_id: uuid.UUID, platform: str
) -> bool | None:
    """Whether the workspace's meetings are copied and the recorder may be called: only
    while `history_search` is Report only or On. None when the switch cannot be read: the
    caller then neither copies nor removes anything."""
    place = FeaturePlace(tenant_id, platform)
    found = [await feature_in_or_none(session, None, place, key) for key in MEETINGS_SWITCHES]
    if any(f is None for f in found):
        return None
    return any(f is not None and f.value in ("shadow", "on") for f in found)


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
