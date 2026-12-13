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

Posts are copied while `history_search` is Report only or On and an admin has saved a
LinkedIn key for the company page: in the workspace's own Space, or in exactly one Space
(or in several, all for the same page). The `builtin_integrations` switch does not count:
the key exists only because an admin connected LinkedIn.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Final, Literal

from daimon.core import key_home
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
    expires_at: datetime | None = None
    """When the token stops working, when the key says; the copy renews it after that
    (`posts_source`), or notes that the page needs connecting again."""


PageKeyMissing = Literal["no_key", "two_pages", "sign_in"]
"""Why the posts copy has no key to read with. See `company_page_key`."""

_ORGANIZATION: Final = re.compile(r"(?:urn:li:organization:)?([0-9]{1,20})")
"""A company page as a LinkedIn key names it: its number, or its URN."""
_TOKEN: Final = re.compile(r"[A-Za-z0-9._~+/=-]{20,2000}")
"""An access token's shape, checked before it goes in a header."""


def page_of(values: Mapping[str, Any]) -> str | None:
    """The company page a saved LinkedIn key is for, as `urn:li:organization:<number>`;
    None when it names none. The same reading as the LinkedIn integration's
    (`linkedin.auth.organization`; a test holds the two together)."""
    found = _ORGANIZATION.fullmatch(str(values.get("organization") or "").strip())
    return None if found is None else f"urn:li:organization:{found.group(1)}"


async def company_page_key(session: AsyncSession, tenant_id: uuid.UUID) -> PageKey | PageKeyMissing:
    """The workspace's one company page key, for the posts copy and nothing else.

    "One" is the LinkedIn key saved in the workspace's own Space when there is one, else the
    key of the single Space that holds one (`key_home.workspace_page_key`, read for the
    workspace and no place). The posts are public company posts, so they are copied with
    that key and found from every place; nothing else is read with it. The posts worker
    (`history_sync.worker`) is the only caller.

    What each answer means, to the worker and to `history_status`:

    - `PageKey`: the page and a token to read its posts. When the page differs from the
      one the copy was made of, the copy is removed and the new page is copied. A token
      past its `expires_at`, or one the page refuses (401), is `sign_in`, as below, unless
      the copy can renew it.
    - `"no_key"`: no Space holds a LinkedIn key. Nothing is read; a copy made earlier is
      removed with its state, and `history_status` lists no company posts.
    - `"two_pages"`: Spaces hold LinkedIn keys for different company pages, and the
      workspace's own Space holds none to choose between them. Nothing is read and none is
      picked; a copy made earlier is removed, and `history_status` says so in plain words.
    - `"sign_in"`: the key can't be used: it names no page, or holds no access token of
      the right shape, or a usable expiry. Nothing is read; the copy is kept until it is
      older than its bound, and `history_status` says the page needs connecting again,
      until a pass reads the page again.

    Raises when the key cannot be read now: the worker then does nothing for the
    workspace in that pass, and removes nothing."""
    found = await key_home.workspace_page_key(session, tenant_id)
    if not isinstance(found, key_home.SavedKey):
        return found
    values = found.values
    page, token, expires = page_of(values), values.get("access_token"), values.get("expires_at")
    if page is None or not (isinstance(token, str) and _TOKEN.fullmatch(token)):
        return "sign_in"
    if expires is None:
        return PageKey(page, token)
    if isinstance(expires, bool) or not isinstance(expires, int | float):
        return "sign_in"
    try:
        return PageKey(page, token, datetime.fromtimestamp(expires, UTC))
    except (OverflowError, OSError, ValueError):
        return "sign_in"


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
