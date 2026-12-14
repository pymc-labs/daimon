"""Renewing a saved access token: the one rule every caller that renews a vendor's token
follows, whether its key is a call's (a built-in integration's tool, `PlaceCopy`) or a
workspace's (the history copy, `renew_workspace_key`).

A saved copy that holds a whole grant (`GRANT`: `client_id`, `client_secret` and
`refresh_token`) is renewed before its access token is used when the token is due (`EARLY`
seconds before `expires_at`, epoch seconds), and again after the vendor refused the token
(`renew`). A copy without a whole grant is used as it is until it ends.

- A renewal is written over the copy it renewed (`Copy.replace`, a compare-and-swap on the
  saved key's version) before its token is used, so a token never goes out unsaved; a
  write that fails, or can't be made, ends the renewal with `Grant.unsaved`.
- Every copy is read again before each use (`Copy.latest`), renewing or not, since an
  earlier call may have renewed or replaced it. A copy read again for another connection
  than the one in hand (another page or account, `Grant.same`, or another person's) ends
  the call (`ConnectionChanged`), and so does a renewal whose write lost to one: one call
  never moves to another account. A copy that is gone (removed, or out of the place's
  reach) ends it too (`ConnectionRemoved`): the copy in hand is never used once its saved
  copy is gone. A copy that can't be read (the key store failing for a moment) is no
  removal, but the copy in hand isn't used either, read or write, since whether it is
  still saved can't be told: the call ends to be tried again (`KeyUnchecked`).
- When another renewal wrote first, the copy saved now is used if it is the same connection
  and its token is good.
- A renewal that fails otherwise leaves the saved copy as it was. The copy is then read
  again, by the same rule, before any token is used: its token is used while not yet
  expired, and one that has expired ends with the vendor's refusal (`Ended` when it says
  the grant is gone). A connection change, a removal or a copy that can't be read, found
  at any read, never falls back to the token in hand.

The vendor's own part (`Grant`: the shape of its saved values, what makes two copies one
connection, its renewal call) is the vendor's: LinkedIn's is here (`LINKEDIN`, with the one
rule for which company page a saved LinkedIn key is for, `linkedin_page`), since both the
LinkedIn integration and the history copy renew it; HubSpot's is its integration's. Its
renewal call goes through the vendor boundary the caller binds (`Send`: `vendor_calls.send`, on a
transport the caller may give), so that boundary's rules hold for it: HTTPS to a fixed host,
no redirect, no trace header, every secret hidden in what is read. Every refusal is a
`vendor_calls.Refused`, its text in a person's words.
"""

from __future__ import annotations

import functools
import re
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, cast

from daimon.core import key_home, vendor_calls
from daimon.core.key_home import KeyAsk, SavedKey
from daimon.core.vendor_calls import Refused, Reply, Unreadable

if TYPE_CHECKING:
    import httpx
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

EARLY: Final = 300
"""Seconds before its expiry a token is renewed."""
GRANT: Final = ("client_id", "client_secret", "refresh_token")
"""What a saved copy holds to renew its own token."""

type Values = Mapping[str, Any]
type Send = Callable[..., Awaitable[Reply]]
"""The vendor boundary's call (`vendor_calls.send`'s signature), as the caller binds it."""
type Reread = Callable[[AsyncSession, uuid.UUID], Awaitable[object]]
"""A workspace's key read again: a `SavedKey`, or anything else for none."""


class NotWhole(Refused):
    """The saved copy isn't one whole form of the vendor's key (`Grant.settings`)."""


class Ended(Refused):
    """The grant has ended, or the copy can't renew its token: it needs connecting again."""


REMOVED: Final = (
    "{name} was disconnected while this ran, so nothing more was sent to {name}. Ask an "
    "admin to connect {name} again."
)
UNCHECKED: Final = (
    "Daimon couldn't check that {name} is still connected, so nothing more was sent to "
    "{name}. Try again in a moment."
)


class ConnectionChanged(Refused):
    """The saved copy changed to another connection while this ran: nothing more is sent.
    Never caught to fall back to the token in hand."""


class ConnectionRemoved(ConnectionChanged):
    """The saved copy is gone (`REMOVED`): nothing more is sent with the copy in hand."""


class KeyUnchecked(Refused):
    """The saved copy couldn't be read, so whether it is still saved can't be told
    (`UNCHECKED`): nothing more is sent, and the call may be tried again. Never caught to
    fall back to the token in hand."""


@dataclass(frozen=True)
class Grant:
    """How one vendor's token is renewed (`daimon.core.vendor_grants`)."""

    integration: str
    """The integration's key (`integration_registry`)."""
    settings: Callable[[Values], Values]
    """The saved values when every one has its shape; raises `NotWhole` otherwise."""
    same: Callable[[Values, Values], bool]
    """Two saved copies are one connection (the same page or account), so one may replace
    the other; may raise `NotWhole` for a copy that isn't whole."""
    ask: Callable[[Values, Send], Awaitable[Values]]
    """The vendor's new token for a whole grant, asked through `Send`: `access_token` and
    `expires_in`, and `refresh_token` when the vendor gives a new one. Raises `Ended` when
    the vendor says the grant is gone, `ConnectionChanged` when it answers for another account, and
    `Refused` for anything else."""
    ended: str
    """The grant has ended, or can't be renewed, and the person's next step."""
    unsaved: str
    """A renewal that couldn't be saved, so it wasn't used."""
    changed: str
    """The connection changed while the call renewed it."""
    name: str
    """The vendor's name as a person says it, for core's own words (`REMOVED`,
    `UNCHECKED`)."""


class Copy(Protocol):
    """Where the saved copy lives: what a renewal reads again and writes over."""

    async def latest(self) -> SavedKey | None:
        """The copy saved now; None when there is none. May raise when it can't be read."""
        ...

    async def replace(self, old: SavedKey, values: Values) -> bool:
        """Write `values` over `old` only while `old` is still the saved copy (its
        version); False when another write won. May raise when it can't be written."""
        ...


@dataclass(frozen=True)
class PlaceCopy:
    """A call's key, at the place the key home reads it for (`key_home.saved_key`,
    `key_home.replace_key`). Give it the place with its decision made
    (`key_home.decided`), so a renewal decides nothing again."""

    sessions: async_sessionmaker[AsyncSession]
    ask: KeyAsk
    integration: str

    async def latest(self) -> SavedKey | None:
        async with self.sessions() as session:
            found = await key_home.saved_key(session, self.ask, self.integration)
        return found if isinstance(found, SavedKey) else None

    async def replace(self, old: SavedKey, values: Values) -> bool:
        async with self.sessions() as session, session.begin():
            return await key_home.replace_key(session, self.ask, self.integration, old, values)


@dataclass(frozen=True)
class WorkspaceCopy:
    """A workspace's key, read for the workspace and no place (`reread`, such as
    `key_home.workspace_page_key`), and written over by its version: the row that version
    names, only while it is still that copy (`space_keys.replace_values`)."""

    sessions: async_sessionmaker[AsyncSession]
    tenant_id: uuid.UUID
    integration: str
    reread: Reread

    async def latest(self) -> SavedKey | None:
        async with self.sessions() as session:
            found = await self.reread(session, self.tenant_id)
        return found if isinstance(found, SavedKey) else None

    async def replace(self, old: SavedKey, values: Values) -> bool:
        from daimon.core.stores import space_keys

        async with self.sessions() as session, session.begin():
            return await space_keys.replace_values(
                session,
                tenant_id=self.tenant_id,
                integration=self.integration,
                whose=old.whose,
                version=old.version,
                values=values,
            )


def renewable(values: Values) -> bool:
    """The copy holds a whole grant to renew its token with."""
    return all(values.get(k) is not None for k in GRANT)


def good(values: Values, *, early: int = EARLY) -> bool:
    """A token short of its expiry (by `early` seconds), or one whose expiry isn't known."""
    if values.get("access_token") is None:
        return False
    expires = values.get("expires_at")
    return expires is None or time.time() < float(expires) - early


async def current(grant: Grant, copy: Copy, held: SavedKey, send: Send) -> tuple[SavedKey, Values]:
    """The saved copy and the values to call with, from `held` (the copy the caller read):
    read again and renewed first when its token is due. Raises `Refused`."""
    grant.settings(held.values)
    held = await _latest(grant, copy, held)
    values = grant.settings(held.values)
    if not renewable(values) or good(values):
        return held, values
    try:
        return await renew(grant, copy, held, send)
    except (ConnectionChanged, KeyUnchecked):
        raise
    except Refused:
        # The fallback: the copy saved now, read again by the same rule (it may have been
        # removed, changed or become unreadable while the renewal ran), used while its token
        # hasn't expired; never the copy in hand unchecked.
        now = await _latest(grant, copy, held)
        values = grant.settings(now.values)
        if good(values, early=0):
            return now, values
        raise


async def _latest(grant: Grant, copy: Copy, held: SavedKey) -> SavedKey:
    """The copy saved now, for the same connection as `held`. Raises `ConnectionRemoved`
    when there is none, `KeyUnchecked` when it can't be read, and `ConnectionChanged` when
    it is for another connection: in none of them is the copy in hand used."""
    try:
        now = await copy.latest()
    except Exception:  # named boundary: a passing failure of the key store, not a removal
        raise KeyUnchecked(UNCHECKED.format(name=grant.name)) from None
    if now is None:
        raise ConnectionRemoved(REMOVED.format(name=grant.name))
    try:
        same = now.whose == held.whose and grant.same(now.values, held.values)
    except Refused:
        same = False
    if not same:
        raise ConnectionChanged(grant.changed)
    return now


async def renew(grant: Grant, copy: Copy, sent: SavedKey, send: Send) -> tuple[SavedKey, Values]:
    """A token in place of `sent`'s (due, or just refused by the vendor), saved before it is
    used. When the saved copy already has another good token, that one is used; otherwise
    the new one is written only over the copy it renewed, and if another renewal wrote
    first, its copy is used when its token is good. Raises `Refused`."""
    old = await _latest(grant, copy, sent)
    values = grant.settings(old.values)
    if values.get("access_token") != sent.values.get("access_token") and good(values):
        return old, values
    if not renewable(values):
        raise Ended(grant.ended)
    body = await grant.ask(values, send)
    renewed = {
        **values,
        "access_token": body["access_token"],
        "expires_at": int(time.time()) + int(body["expires_in"]),
        "refresh_token": body.get("refresh_token") or values["refresh_token"],
    }
    try:
        if await copy.replace(old, renewed):
            return SavedKey(renewed, old.whose, old.version), renewed
    except Refused:
        raise
    except Exception:  # named boundary: a token never goes out unsaved
        raise Refused(grant.unsaved) from None
    try:
        now = await copy.latest()
    except Exception:  # named boundary: a passing failure of the key store, not a removal
        raise KeyUnchecked(UNCHECKED.format(name=grant.name)) from None
    if now is None:
        raise ConnectionRemoved(REMOVED.format(name=grant.name))
    if now.whose != old.whose:
        raise ConnectionChanged(grant.changed)
    try:
        same = grant.same(now.values, values)
    except Refused:
        same = False
    if not same:
        raise ConnectionChanged(grant.changed)
    if not good(grant.settings(now.values)):
        raise Refused(grant.changed)
    return now, now.values


async def renew_workspace_key(
    grant: Grant,
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    held: SavedKey,
    *,
    reread: Reread,
    transport: httpx.AsyncBaseTransport | None = None,
    refused: bool = False,
) -> SavedKey | Literal["sign_in"]:
    """The workspace's key `held` (as `reread` gave it, with its version), with a token it
    can use: the key is read again first (`reread`), as on every path, and used while its
    token is good; else renewed at the vendor and saved over the copy it renewed before it
    is returned. `refused`: the vendor just refused `held`'s token, so it is renewed
    whatever its expiry (`renew`); otherwise `current` decides.

    - A `SavedKey`: use its values (`access_token`, `expires_at`). Its `version` names the
      copy as last read, before any write; pass it back as it is: every call reads the key
      again before it writes, so a stale version never writes over another copy.
    - `"sign_in"`: the key isn't whole, has no grant to renew with, or the vendor says the
      grant has ended: it needs connecting again.
    - Raises `ConnectionChanged` (a `vendor_calls.Refused`) when the key saved now is for another
      connection (page or account), or is gone (`ConnectionRemoved`): do nothing this pass;
      the next reads the key saved now. Raises `Refused` when the vendor couldn't be asked,
      answered in a way Daimon can't read, the renewal couldn't be saved, or the key
      couldn't be read again (`KeyUnchecked`): try again later.

    The vendor is asked through `vendor_calls.send` on `transport` (None: httpx's own): HTTPS
    to the grant's fixed address, no redirect, no trace header, secrets hidden."""
    send = functools.partial(vendor_calls.send, transport=transport)
    copy = WorkspaceCopy(sessions, tenant_id, grant.integration, reread)
    try:
        grant.settings(held.values)
        step = renew if refused else current
        found, values = await step(grant, copy, held, send)
    except (NotWhole, Ended):
        return "sign_in"
    return found if good(values, early=0) else "sign_in"


# ---- LinkedIn ---------------------------------------------------------------------------
#
# A saved LinkedIn key is for one company page: `organization` (a number or
# `urn:li:organization:<n>`) and either `access_token` alone, used as it is until an admin
# replaces it, or `client_id`, `client_secret` and `refresh_token`, with which Daimon renews
# the access token (`expires_at`, epoch seconds). Renewal follows LinkedIn's programmatic
# refresh tokens
# (https://learn.microsoft.com/en-us/linkedin/shared/authentication/programmatic-refresh-tokens,
# read 2026-12-13): a form POST to `/oauth/v2/accessToken` on www.linkedin.com; the refresh
# token keeps its first expiry, and a gone one is a 400 "invalid, expired or revoked".

LINKEDIN_NAME: Final = "LinkedIn"
LINKEDIN_TOKEN_BASE: Final = "https://www.linkedin.com"
LINKEDIN_TOKEN_PATH: Final = "/oauth/v2/accessToken"
_LINKEDIN_TOKEN: Final = re.compile(r"[A-Za-z0-9._~+/=-]{20,2000}")
"""An access or refresh token: LinkedIn's are about 500 characters, up to 1,000."""
_LINKEDIN_SECRET: Final = re.compile(r"[A-Za-z0-9._~+/=-]{12,200}")
_LINKEDIN_CLIENT: Final = re.compile(r"[A-Za-z0-9]{6,100}")
_ORGANIZATION: Final = re.compile(r"(?:urn:li:organization:)?([0-9]{1,20})")
_GONE: Final = re.compile(r"invalid, expired,? or revoked", re.IGNORECASE)

LINKEDIN_NOT_SET: Final = (
    "LinkedIn isn't fully connected here. Ask an admin to connect the company page again."
)
LINKEDIN_ENDED: Final = (
    "LinkedIn says Daimon's sign-in has ended. Ask an admin to connect LinkedIn again."
)
LINKEDIN_UNSAVED: Final = (
    "LinkedIn's sign-in was renewed but couldn't be saved, so it wasn't used and nothing was "
    "done. Try again."
)
LINKEDIN_CHANGED: Final = (
    "LinkedIn's connection changed while this ran, so nothing was done. Try again."
)


def linkedin_page(values: Mapping[str, Any]) -> str | None:
    """The company page a saved LinkedIn key is for, as `urn:li:organization:<number>`;
    None when it names none. The one reading of a key's page, for every caller."""
    found = _ORGANIZATION.fullmatch(str(values.get("organization") or "").strip())
    return None if found is None else f"urn:li:organization:{found.group(1)}"


def linkedin_settings(values: Values) -> Values:
    """The saved values, if every one has its shape and they make a whole key: a page, and
    an access token or all three of the renewing grant's parts; `NotWhole` otherwise."""
    if linkedin_page(values) is None:
        raise NotWhole(LINKEDIN_NOT_SET)
    shapes = {"access_token": _LINKEDIN_TOKEN, "refresh_token": _LINKEDIN_TOKEN,
              "client_secret": _LINKEDIN_SECRET, "client_id": _LINKEDIN_CLIENT}  # fmt: skip
    for key, shape in shapes.items():
        value = values.get(key)
        if value is not None and not (isinstance(value, str) and shape.fullmatch(value)):
            raise NotWhole(LINKEDIN_NOT_SET)
    grant = [values.get(k) is not None for k in GRANT]
    if any(grant) and not all(grant):
        raise NotWhole(LINKEDIN_NOT_SET)
    if values.get("access_token") is None and not all(grant):
        raise NotWhole(LINKEDIN_NOT_SET)
    expires = values.get("expires_at")
    if expires is not None and (isinstance(expires, bool) or not isinstance(expires, int | float)):
        raise NotWhole(LINKEDIN_NOT_SET)
    return values


def linkedin_secrets(values: Values) -> tuple[str, ...]:
    """Every secret in `values` (already checked by `linkedin_settings`), to hide from what
    LinkedIn says."""
    keys = ("access_token", "client_secret", "refresh_token")
    return tuple(cast(str, values[k]) for k in keys if values.get(k) is not None)


def _linkedin_same(a: Values, b: Values) -> bool:
    """Two saved copies are for the same company page; `NotWhole` for one naming none."""
    pages = linkedin_page(a), linkedin_page(b)
    if None in pages:
        raise NotWhole(LINKEDIN_NOT_SET)
    return pages[0] == pages[1]


async def _linkedin_ask(values: Values, send: Send) -> Values:
    """LinkedIn's new token, from its documented answer (200, JSON). The answer is read as
    sent: LinkedIn may give back the refresh token it was sent, and hiding that would turn a
    good renewal into an unreadable one. A refusal's text has every secret hidden before any
    of it is read."""
    form = {"grant_type": "refresh_token", **{k: str(values[k]) for k in GRANT}}
    reply = await send(
        LINKEDIN_NAME, LINKEDIN_TOKEN_BASE, "POST", LINKEDIN_TOKEN_PATH,
        secret=(), check="", form=form, write=False,
    )  # fmt: skip
    secrets = linkedin_secrets(values)
    if reply.status >= 400:
        hidden = cast(dict[str, Any], vendor_calls.redact(_object(reply), secrets))
        said = str(hidden.get("error_description") or "")
        if hidden.get("error") == "invalid_grant" or _GONE.search(said):
            raise Ended(LINKEDIN_ENDED)
        reason = vendor_calls.plain(said, secrets, 200) if said.strip() else None
        raise Refused(
            vendor_calls.refused(
                LINKEDIN_NAME, reply.status, reason, write=False, check="", signed_in="sign-in"
            )
        )
    unreadable = Refused(vendor_calls.unreadable(LINKEDIN_NAME, False, ""))
    if reply.status != 200:
        raise unreadable
    body = _object(reply)
    token, expires = body.get("access_token"), body.get("expires_in")
    refresh = body.get("refresh_token")
    if not (isinstance(token, str) and _LINKEDIN_TOKEN.fullmatch(token)):
        raise unreadable
    if isinstance(expires, bool) or not isinstance(expires, int) or expires <= 0:
        raise unreadable
    if refresh is not None and not (
        isinstance(refresh, str) and _LINKEDIN_TOKEN.fullmatch(refresh)
    ):
        raise unreadable
    return body


def _object(reply: Reply) -> dict[str, Any]:
    """A token answer's JSON object; empty when it is none."""
    try:
        data = reply.data()
    except Unreadable:
        return {}
    return cast(dict[str, Any], data) if isinstance(data, dict) else {}


LINKEDIN: Final = Grant(
    "linkedin",
    settings=linkedin_settings,
    same=_linkedin_same,
    ask=_linkedin_ask,
    ended=LINKEDIN_ENDED,
    unsaved=LINKEDIN_UNSAVED,
    changed=LINKEDIN_CHANGED,
    name=LINKEDIN_NAME,
)
"""LinkedIn's renewal, for the LinkedIn integration and the history copy alike."""


__all__ = [
    "EARLY",
    "GRANT",
    "LINKEDIN",
    "LINKEDIN_CHANGED",
    "LINKEDIN_ENDED",
    "LINKEDIN_NAME",
    "LINKEDIN_NOT_SET",
    "LINKEDIN_UNSAVED",
    "REMOVED",
    "UNCHECKED",
    "ConnectionChanged",
    "ConnectionRemoved",
    "KeyUnchecked",
    "Copy",
    "Ended",
    "Grant",
    "NotWhole",
    "PlaceCopy",
    "Reread",
    "Send",
    "WorkspaceCopy",
    "current",
    "good",
    "linkedin_page",
    "linkedin_secrets",
    "linkedin_settings",
    "renew",
    "renew_workspace_key",
    "renewable",
]
