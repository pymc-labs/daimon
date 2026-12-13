"""Whether Daimon keeps a copy of a workspace's history: the one rule every copier reads.

A copy is kept while `spaces` or `history_search` is Report only or On for the workspace:
both read it, and Report only measures on the data On would read. Keeping it changes
nothing a person sees; the history tools stay hidden and refused until `history_search` is
On. With both Off nothing is copied.

The copy's text goes to the embeddings provider for search by meaning only while
`history_search` itself is Report only or On (`embedding_wanted`): a copy kept for Spaces
alone sends nothing.

Meetings and the company page's posts are copied only while `history_search` itself is
Report only or On (`sources_wanted`): a copy kept for Spaces alone never calls the meeting
recorder or the company page and keeps neither. The recorder's collections that some Space
holds (`held_collections`) are the only ones copied, and the only ones the recorder's
webhook may ask to read again. The workspace's sign-in to the recorder, with the webhook's
signing secret, is the workspace's copy key `RECORDER_KEY` (`key_home.copy_key`), held for
the copy and never for a call. The company page's posts are read with the workspace's one
company page key (`company_page_key`), and are found from every place (`POSTS_UNIT`).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import Final, Literal

from daimon.core.features.snapshot import FeaturePlace, feature_in_or_none
from daimon.core.spaces import spaces_of
from daimon.core.stores.access_policy import load_access_policy
from sqlalchemy.ext.asyncio import AsyncSession

COPY_SWITCHES = ("spaces", "history_search")
"""The switches that keep a copy, from Report only."""
EMBED_SWITCHES = ("history_search",)
"""The switch that lets the copy's text go to the embeddings provider, from Report only."""
SOURCE_SWITCHES = ("history_search",)
"""The switch that lets the copy call the meeting recorder and the company page, and keep
meetings and posts, from Report only."""
RECORDER_KEY = "meetings"
"""The copy key (`integration_registry.COPY_KEYS`) of the workspace's sign-in to the meeting
recorder. Its values: `access_token`, `refresh_token`, `expires_at`, `token_url`,
`client_id`, and `webhook_secret` (the recorder's signing secret for this workspace's
webhook)."""


POSTS_UNIT: Final = "posts:company"
"""How the store names the copy of the company page's public posts: one per workspace,
found from every place Daimon can decide, a room outside every Space included."""


@dataclass(frozen=True, slots=True)
class PageKey:
    """The workspace's one company page key, as the posts copy uses it."""

    organization: str
    """The page, as `urn:li:organization:<number>`."""
    token: str = field(repr=False)
    """A bearer token for the page's posts."""


PageKeyMissing = Literal["no_key", "two_pages", "sign_in"]
"""Why the posts copy has no key to read with. See `company_page_key`."""


async def company_page_key(session: AsyncSession, tenant_id: uuid.UUID) -> PageKey | PageKeyMissing:
    """The workspace's one company page key, for the posts copy and nothing else.

    "One" is the LinkedIn key shared across the workspace when there is one, else the key
    of the single Space that holds one. The posts are public company posts, so they are
    copied with that key and found from every place; nothing else is read with it. The
    posts worker (`history_sync.posts_source`) is the only caller.

    What each answer means, to the worker and to `history_status`:

    - `PageKey`: the page and a token to read its posts. When the page differs from the
      one the copy was made of, the copy is removed and the new page is copied. A token
      the page then refuses (401) is `sign_in`, as below.
    - `"no_key"`: no Space and no workspace-wide key holds a LinkedIn key. Nothing is
      read; a copy made earlier is removed with its state, and `history_status` lists no
      company posts.
    - `"two_pages"`: two Spaces hold LinkedIn keys for different company pages, and no
      workspace-wide key chooses between them. Nothing is read and none is picked; a copy
      made earlier is removed, and `history_status` says so in plain words (`two_pages`).
    - `"sign_in"`: the key can no longer be used and cannot be renewed. Nothing is read; the
      copy is kept until it is older than its bound, and `history_status` says the page
      needs connecting again (`sign_in`), until a pass reads the page again.

    Raises when the key cannot be read now: the worker then does nothing for the
    workspace in that pass, and removes nothing.

    No key is read yet: every workspace answers `"no_key"`, so no posts are copied."""
    del session, tenant_id
    return "no_key"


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


async def sources_wanted(session: AsyncSession, tenant_id: uuid.UUID, platform: str) -> bool | None:
    """Whether the workspace's meetings and company posts are copied, and the meeting
    recorder and the company page may be called: only while `history_search` is Report only
    or On. None when the switch cannot be read: the caller then neither copies nor removes
    anything."""
    place = FeaturePlace(tenant_id, platform)
    found = [await feature_in_or_none(session, None, place, key) for key in SOURCE_SWITCHES]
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
