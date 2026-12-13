"""Renewing a saved access token: the one rule every integration that renews its own token
follows.

A saved copy that holds a whole grant (`client_id`, `client_secret` and `refresh_token`) is
renewed before its access token is used when the token is due (`EARLY` seconds before
`expires_at`, epoch seconds), and again after the vendor refuses the token. A copy without a
whole grant is used as it is until it ends.

A renewal is written over the copy it renewed (`key_home.replace_key`) before its token is
used, so a token never goes out unsaved; when another call renewed first, that call's token
is used instead. A renewing copy is read again on each call, since an earlier call may have
renewed it. Every copy is read again before each use, renewing or not: a copy saved
meanwhile for another connection (another page or account, or another person's) ends the
call (`ConnectionChanged`), and so does a renewal that finds one, so one call never moves to
another account. A renewal that fails otherwise leaves the saved copy as it was, and a
token not yet expired is still used; a connection change never falls back to it.

Each integration gives its own shape check, what makes two copies one connection, the
vendor's renewal call and its words (`Renewal`).
"""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any, Final

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.integrations import _host
from daimon.core import key_home
from daimon.core.key_home import SavedKey
from fastmcp.exceptions import ToolError

EARLY: Final = 300
"""Seconds before its expiry a token is renewed."""
GRANT: Final = ("client_id", "client_secret", "refresh_token")
"""What a saved copy holds to renew its own token."""

type Values = Mapping[str, Any]


class ConnectionChanged(ToolError):
    """The saved key changed to another connection while the call ran: nothing more is
    sent. Never caught to fall back to the token in hand."""


@dataclass(frozen=True)
class Renewal:
    """How one integration renews its token."""

    integration: str
    settings: Callable[[Values], Values]
    """The saved values when every one has its shape; raises `ToolError` otherwise."""
    same: Callable[[Values, Values], bool]
    """Two saved copies are one connection (the same page or account), so one may replace
    the other; may raise `ToolError` for a copy that isn't whole."""
    ask: Callable[[Values], Awaitable[Values]]
    """The vendor's new token for a whole grant: `access_token` and `expires_in`, and
    `refresh_token` when the vendor gives a new one. Raises `ToolError` with `ended` when the
    vendor says the grant has ended."""
    ended: str
    """The grant has ended, or can't be renewed, and the person's next step."""
    unsaved: str
    """A renewal that couldn't be saved, so it wasn't used."""
    changed: str
    """The connection changed while the call renewed it."""


def renewable(values: Values) -> bool:
    """The copy holds a whole grant to renew its token with."""
    return all(values.get(k) is not None for k in GRANT)


def good(values: Values, *, early: int = EARLY) -> bool:
    """A token short of its expiry (by `early` seconds), or one whose expiry isn't known."""
    if values.get("access_token") is None:
        return False
    expires = values.get("expires_at")
    return expires is None or time.time() < float(expires) - early


async def current(renewal: Renewal, runtime: McpRuntime, use: _host.Use) -> tuple[SavedKey, Values]:
    """The saved copy and the values to call with: renewed first when its token is due."""
    renewal.settings(use.key.values)
    held = await _latest(renewal, runtime, use) or use.key
    values = renewal.settings(held.values)
    if not renewable(values) or good(values):
        return held, values
    try:
        return await renew(renewal, runtime, use, held)
    except ConnectionChanged:
        raise
    except ToolError:
        if good(values, early=0):
            return held, values
        raise


async def _latest(renewal: Renewal, runtime: McpRuntime, use: _host.Use) -> SavedKey | None:
    """The copy saved now; None when there is none or it can't be read, and the copy in hand
    serves. A copy saved for another connection than the call began with ends the call."""
    try:
        async with runtime.session_factory() as session:
            now = await key_home.saved_key(session, use.place, renewal.integration)
    except Exception:  # named boundary: the copy in hand still serves
        return None
    if not isinstance(now, SavedKey):
        return None
    try:
        same = now.whose == use.key.whose and renewal.same(now.values, use.key.values)
    except ToolError:
        same = False
    if not same:
        raise ConnectionChanged(renewal.changed)
    return now


async def renew(
    renewal: Renewal, runtime: McpRuntime, use: _host.Use, sent: SavedKey
) -> tuple[SavedKey, Values]:
    """A token in place of `sent`'s (due, or just refused), saved before it is used. When
    the saved copy already has another good token, that one is used; otherwise the new one
    is written only over the copy it renewed, and if another call wrote first, its copy is
    used when its token is good."""
    old = await _latest(renewal, runtime, use) or sent
    values = renewal.settings(old.values)
    if values.get("access_token") != sent.values.get("access_token") and good(values):
        return old, values
    if not renewable(values):
        raise ToolError(renewal.ended)
    body = await renewal.ask(values)
    renewed = {
        **values,
        "access_token": body["access_token"],
        "expires_at": int(time.time()) + int(body["expires_in"]),
        "refresh_token": body.get("refresh_token") or values["refresh_token"],
    }
    try:
        async with runtime.session_factory() as session, session.begin():
            integration = renewal.integration
            if await key_home.replace_key(session, use.place, integration, old, renewed):
                return SavedKey(renewed, old.whose, old.version), renewed
            now = await key_home.saved_key(session, use.place, integration)
    except ToolError:
        raise
    except Exception:  # named boundary: a token never goes out unsaved
        raise ToolError(renewal.unsaved) from None
    if not isinstance(now, SavedKey) or now.whose != old.whose:
        raise ConnectionChanged(renewal.changed)
    try:
        same = renewal.same(now.values, values)
    except ToolError:
        same = False
    if not same:
        raise ConnectionChanged(renewal.changed)
    if not good(renewal.settings(now.values)):
        raise ToolError(renewal.changed)
    return now, now.values


__all__ = [
    "EARLY",
    "GRANT",
    "ConnectionChanged",
    "Renewal",
    "current",
    "good",
    "renew",
    "renewable",
]
