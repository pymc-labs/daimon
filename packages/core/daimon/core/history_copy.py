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

Drive files are copied, under the same switch, from the Drive folders some Space holds
(`held_folders`), read as the workspace's one Drive reader (`drive_access`): the company user
its Drive connection names (`DRIVE_KEY`), through the workspace's Google binding. Without
the binding or the connection nothing of Drive is read or kept. A stored Drive file is
shown only after it is opened in Drive as the person it is shown for (`drive_person`, the
person's own token through the workspace's Google binding).

A copied meeting the recorder lists a person among, from any copied collection, shows in
that person's own place only after it is opened at the recorder as them
(`recorder_person`), with their own saved sign-in to the recorder
(`recorder_sign_in.save_person_recorder_sign_in`); a person without one sees none that way.
A personal recording (in no collection) is copied while someone in the workspace has such a
sign-in, and is one of a person's own only when the recorder names them its uploader or
shares it with them, never as a participant; the same check opens it.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Final, Literal

import structlog
from daimon.core import google_access, key_home, token_renewal
from daimon.core.features.snapshot import FeaturePlace, feature_in_or_none
from daimon.core.spaces import spaces_of
from daimon.core.stores.access_policy import load_access_policy
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    import httpx

logger = structlog.get_logger()

COPY_SWITCHES = ("spaces", "history_search")
"""The switches that keep a copy, from Report only."""
EMBED_SWITCHES = ("history_search",)
"""The switch that lets the copy's text go to the embeddings provider, from Report only."""
SOURCE_SWITCHES = ("history_search",)
"""The switch that lets the copy call the meeting recorder, the company page and Drive, and
keep meetings, posts and Drive files, from Report only."""
RECORDER_KEY = "meetings"
"""The copy key (`integration_registry.COPY_KEYS`) of the workspace's sign-in to the meeting
recorder. Its values: `access_token`, `refresh_token`, `expires_at`, `token_url`,
`client_id`, and `webhook_secret` (the recorder's signing secret for this workspace's
webhook). A person's own sign-in to the recorder is kept at the same target, in a row of
theirs (`stores.space_keys.read_person_copy_key`). The copy's renewal also saves its marks
there: `RECORDER_RENEWING` and `RECORDER_RECONNECT`."""
RECORDER_SECRET_PREFIX: Final = "whsec_"
"""How the recorder's webhook signing secret, `RECORDER_KEY`'s `webhook_secret`, begins; the
key itself is the base64 after it."""
RECORDER_RENEWING: Final = "renewing"
"""The mark, among `RECORDER_KEY`'s values, of a renewal under way: when it began."""
RECORDER_RECONNECT: Final = "reconnect"
"""The mark, among `RECORDER_KEY`'s values, of a sign-in the recorder refused: an admin
connects it again."""
DRIVE_KEY = "drive"
"""The copy key (`integration_registry.COPY_KEYS`) of the workspace's Drive connection, for
the Drive copy. Its values: `account`, the id of the Daimon account of the workspace whose
company email the copy reads Drive as (never an address), and `group`, the address of the
workspace's all-staff group, or empty."""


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
    saved: key_home.SavedKey | None = field(default=None, repr=False, compare=False)
    """The saved key it was read from, with its version: what a renewal reads again and
    writes over (`renew_page_key`). None for a key made by hand, which can't be renewed."""


PageKeyMissing = Literal["no_key", "two_pages", "sign_in"]
"""Why the posts copy has no key to read with. See `company_page_key`."""

_TOKEN: Final = re.compile(r"[A-Za-z0-9._~+/=-]{20,2000}")
"""An access token's shape, checked before it goes in a header."""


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
      past its `expires_at`, or one the page refuses (401), is renewed when the key holds
      a grant to renew with (`renew_page_key`), and is `sign_in`, as below, otherwise.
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
    return _page_key(found)


def _page_key(found: key_home.SavedKey) -> PageKey | Literal["sign_in"]:
    """A saved LinkedIn key as the copy uses it; `"sign_in"` when it can't be used."""
    values = found.values
    page = token_renewal.linkedin_page(values)
    token, expires = values.get("access_token"), values.get("expires_at")
    if page is None or not (isinstance(token, str) and _TOKEN.fullmatch(token)):
        return "sign_in"
    if expires is None:
        return PageKey(page, token, saved=found)
    if isinstance(expires, bool) or not isinstance(expires, int | float):
        return "sign_in"
    try:
        return PageKey(page, token, datetime.fromtimestamp(expires, UTC), saved=found)
    except (OverflowError, OSError, ValueError):
        return "sign_in"


async def renew_page_key(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    key: PageKey,
    *,
    refused: bool,
    transport: httpx.AsyncBaseTransport | None = None,
) -> PageKey | Literal["sign_in"]:
    """The page key with a token the copy can use, renewed as the LinkedIn integration
    renews its key (`token_renewal.renew_workspace_key`, reading the key again through
    `key_home.workspace_page_key`). `refused`: LinkedIn just refused the token, so it is
    renewed whatever its expiry.

    `"sign_in"`: the key holds no grant to renew with, or LinkedIn says the grant has ended:
    the page needs connecting again. Raises `token_renewal.ConnectionChanged` when the key
    saved now is for another page (the pass does nothing; the next reads the new key), and
    `vendor_calls.Refused` when LinkedIn couldn't renew it now or the renewal couldn't be
    saved (the next pass tries again)."""
    if key.saved is None:
        return "sign_in"
    found = await token_renewal.renew_workspace_key(
        token_renewal.LINKEDIN,
        sessions,
        tenant_id,
        key.saved,
        reread=key_home.workspace_page_key,
        transport=transport,
        refused=refused,
    )
    return _page_key(found) if isinstance(found, key_home.SavedKey) else "sign_in"


FOLDER_ID: Final = re.compile(r"[A-Za-z0-9_-]{10,200}")
"""A Drive file or folder id: the only shape the Drive copy sends or stores."""


@dataclass(frozen=True, slots=True)
class DriveAccess:
    """How the Drive copy reads one workspace's Drive: as its one reader, never as a person."""

    token: str = field(repr=False)
    """A bearer token for Drive's API (`https://www.googleapis.com/drive/v3`) with the
    `drive.readonly` scope, as the workspace's reader."""
    expires_at: datetime
    """When the token stops working; the copy makes no call after it, and the next pass
    asks for a new one."""
    group: str
    """The address of the workspace's group of all its members, in lower case; a file
    shared with it is open to every member. Empty when there is none."""
    domains: tuple[str, ...]
    """The workspace's own email domains, in lower case: a file shared with one of them
    (discoverable) is open to every member, and a person of one of them is granted by
    their address."""


DriveAccessMissing = Literal["no_access", "sign_in"]
"""Why the Drive copy has no reader to read with. See `drive_access`."""


async def drive_access(
    session: AsyncSession, tenant_id: uuid.UUID
) -> DriveAccess | DriveAccessMissing:
    """The workspace's one Drive reader, for the Drive copy and nothing else. The Drive
    worker (`history_sync.worker`) is the only caller, and calls it only while
    `history_search` is Report only or On and some Space holds a Drive folder.

    The reader is the company user the workspace's Drive connection names (`DRIVE_KEY`, a
    Daimon account of the workspace, never a typed address), read as through the workspace's
    reader account with the read-only Drive scope (`google_access.person_token`). The
    connection also names the all-staff group, which must be in one of the workspace's own
    domains; the domains are the operator's (`Settings.google_delegation`).

    What each answer means, to the worker:

    - `DriveAccess`: a token to read the folders and their files as the reader, with the
      workspace's all-members group and its own domains, which decide the copy's grants.
    - `"no_access"`: the workspace has no Google binding or no Drive connection. Nothing
      is read; the Drive copy and its state are removed.
    - `"sign_in"`: the connection can't be used now: Google refused the grant (the reader's
      delegation was withdrawn, or the named user is suspended), the named user has no
      company email tie in a workspace domain, or the group is outside the workspace's
      domains. Nothing is read; the copy is kept, and each folder notes `sign_in` until a
      pass reads it again.

    Raises when it cannot answer now (the operator's binding can't be read, the saved
    connection can't be opened, `space_keys.CopyKeyUnreadable`, or Google did not answer):
    the worker then does nothing of Drive for the workspace in that pass, and removes
    nothing. A connection that can't be opened is never read as none."""
    domains = google_access.domains(tenant_id, delegation=google_access.operator)
    if domains is None:
        return "no_access"
    found = await key_home.copy_key(session, tenant_id, DRIVE_KEY)
    if not isinstance(found, key_home.SavedKey):
        return "no_access"
    reader, group = _drive_connection(found.values, domains)
    if reader is None or group is None:
        return "sign_in"
    try:
        token = await google_access.person_token(
            session,
            tenant_id=tenant_id,
            account_id=reader,
            use="read",
            delegation=google_access.operator,
        )
    except google_access.NoToken as failed:
        if not failed.refused:
            raise
        logger.info("history.drive_access_refused", code=failed.code)
        return "sign_in"
    if token == google_access.NOT_BOUND:
        return "no_access"
    if isinstance(token, str):
        return "sign_in"
    return DriveAccess(token.token, token.expires_at, group, tuple(sorted(domains)))


def _drive_connection(
    values: Mapping[str, object], domains: frozenset[str]
) -> tuple[uuid.UUID | None, str | None]:
    """The Drive connection's company user (a Daimon account id) and all-staff group (in
    lower case; empty when it names none). None for either when it can't be used: no
    account id, or a group that isn't an address in one of the workspace's domains."""
    account = values.get("account")
    try:
        reader = uuid.UUID(account) if isinstance(account, str) else None
    except ValueError:
        reader = None
    group = values.get("group", "")
    if not isinstance(group, str):
        return reader, None
    group = group.strip().lower()
    if not group:
        return reader, ""
    name, at, domain = group.partition("@")
    return reader, group if name and at and domain in domains else None


@dataclass(frozen=True, slots=True)
class PersonDrive:
    """One person's own way into Drive, for the live check at answer time: a stored Drive
    file is opened as them just before it is shown for them."""

    token: str = field(repr=False)
    """A bearer token for Drive's API (`https://www.googleapis.com/drive/v3`) as the person,
    with a scope that can read a file's metadata (`drive.metadata.readonly` is enough)."""
    expires_at: datetime
    """When the token stops working; no check is made with it after."""
    email: str
    """The person's Google address, in lower case: the copy's grants name a person by it
    (`email::<address>`)."""


async def drive_person(
    session: AsyncSession, tenant_id: uuid.UUID, account_id: uuid.UUID
) -> PersonDrive | Literal["no_access"]:
    """A person's own way into Drive, for the history search's live check and nothing else:
    `history_search` is the only caller, once per search or open that may show a Drive file.

    The token is the person's, from the workspace's reader account with the read-only Drive
    scope (`google_access.person_token`): only for the company email the operator's import
    tied to them in this workspace, in one of the workspace's domains
    (`Settings.google_delegation`).

    - `PersonDrive`: a token to open files as the person, and their Google address.
    - `"no_access"`: Daimon cannot open Drive as this person: the workspace has no Google
      binding, the person has no company email tie, their email is outside the
      workspace's domains, or Google refused the grant. No Drive file is shown for them.

    Raises when it cannot answer now (Google did not answer): the search then shows no
    Drive file in that answer."""
    try:
        found = await google_access.person_token(
            session,
            tenant_id=tenant_id,
            account_id=account_id,
            use="read",
            delegation=google_access.operator,
        )
    except google_access.NoToken as failed:
        if not failed.refused:
            raise
        logger.info("history.drive_person_refused", code=failed.code)
        return "no_access"
    if isinstance(found, str):
        return "no_access"
    return PersonDrive(found.token, found.expires_at, found.email)


@dataclass(frozen=True, slots=True)
class PersonRecorder:
    """One person's own sign-in to the meeting recorder, for the live check at answer time:
    a stored meeting is opened at the recorder as them just before it is shown for them as
    one of their own."""

    token: str = field(repr=False)
    """A bearer token for the recorder's endpoint as the person."""
    expires_at: datetime
    """When the token stops working; no check is made with it after."""
    email: str
    """The person's address at the recorder, in lower case: the copy names a meeting's
    people by it (`email::<address>`)."""
    tenant_id: uuid.UUID | None = None
    account_id: uuid.UUID | None = None
    """Whose saved sign-in it is, so the check can renew it when it is due
    (`recorder_sign_in.person_sign_in`); None for a token that is never renewed."""


async def recorder_person(
    session: AsyncSession, tenant_id: uuid.UUID, account_id: uuid.UUID
) -> PersonRecorder | Literal["no_access"]:
    """A person's own sign-in to the meeting recorder, for the history search's live check
    and nothing else: `history_search` is the only caller, once per search or open that may
    show one of the person's own meetings.

    - `PersonRecorder`: the saved token to open meetings as the person, and their linked
      company address (`recorder_sign_in.person_email`). The check renews a token that is
      due, within its own time.
    - `"no_access"`: Daimon cannot open the recorder as this person: they have no saved
      sign-in of their own (`recorder_sign_in.save_person_recorder_sign_in`), or no company
      address linked. None of their own meetings is shown for them; the meetings their
      Spaces hold are, as before.

    Raises when it cannot answer now: the search then shows none of their own meetings in
    that answer. Nothing is sent anywhere here."""
    from daimon.core.recorder_sign_in import person_email
    from daimon.core.stores import space_keys

    email = await person_email(session, account_id)
    if email is None:
        return "no_access"
    saved = await space_keys.read_person_copy_key(
        session, tenant_id=tenant_id, account_id=account_id, name=RECORDER_KEY
    )
    if saved is None:
        return "no_access"
    # A token under renewal, or whose renewal is spent, still goes to the check: the check
    # waits for that renewal, within its time, or opens nothing.
    expires = saved.expires_at or datetime.min.replace(tzinfo=UTC)
    return PersonRecorder(saved.access_token, expires, email, tenant_id, account_id)


async def held_folders(session: AsyncSession, tenant_id: uuid.UUID) -> frozenset[str] | None:
    """The Drive folders some Space of the workspace holds, each a well-formed Drive id
    (`FOLDER_ID`; any other is left out, never sent); None when its Spaces cannot be read
    (a caller then drops nothing and records nothing)."""
    policy = await load_access_policy(session, tenant_id=tenant_id)
    try:
        spaces = spaces_of(policy.model_dump(mode="json"))
    except ValueError:
        return None
    return frozenset(
        f for space in spaces.values() for f in space.folders if FOLDER_ID.fullmatch(f)
    )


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
    """Whether the workspace's meetings, company posts and Drive files are copied, and the
    meeting recorder, the company page and Drive may be called: only while `history_search`
    is Report only or On. None when the switch cannot be read: the caller then neither
    copies nor removes anything."""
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
