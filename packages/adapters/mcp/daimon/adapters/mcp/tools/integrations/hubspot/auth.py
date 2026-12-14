"""HubSpot's saved key, in one of two forms, each checked whole before anything is sent.

- An account's access token, saved for everyone who may use it: `token` (a private app's or
  a service key's, `pat-<region>-…`) and `portal`, the account's Hub ID.
- A sign-in through HubSpot's OAuth, already saved for everyone (nothing in Daimon makes
  one yet): `access_token` and `portal`, the Hub ID HubSpot's token metadata gave for it
  when it was saved (`hub_id`), and to renew it, `client_id`, `client_secret` and
  `refresh_token` (`expires_at`, epoch seconds). HubSpot's access tokens last 30 minutes.
  A person's own saved sign-in has no place for the Hub ID, so it is never used.

Every form names its account (`portal`), so one call never moves to another HubSpot account:
a copy saved during a call for another account ends it (`_grant`), and a renewal HubSpot
answers for another account is never saved or used.

Renewal follows HubSpot's token API, version 2026-09, read 2026-12-13
(https://developers.hubspot.com/docs/api-reference/latest/authentication/manage-oauth-tokens):
a form POST to `https://api.hubspot.com/oauth/2026-09/token` with `grant_type=refresh_token`;
a gone grant is `invalid_grant` ("refresh token is invalid, expired or revoked"). The page
shows no status for either answer: only a 200 counts as a new token, and a `hub_id` in it
must be the saved one. The token address is
fixed here, whatever a saved sign-in names. When and how a renewal is saved and used is the
rule every renewing integration follows (`_grant`).
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any, Final, cast

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.integrations import _grant, _host, _vendor
from daimon.core.key_home import SavedKey
from daimon.core.token_renewal import ConnectionChanged, Ended, Grant, NotWhole, Send
from daimon.core.vendor_calls import Refused

NAME: Final = "HubSpot"
TOKEN_BASE: Final = "https://api.hubspot.com"
TOKEN_PATH: Final = "/oauth/2026-09/token"
KEY: Final = re.compile(
    r"pat-[a-z]{2,3}[0-9]{1,2}-[0-9a-f]{8,9}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
)
"""An account's access token as HubSpot shows one: `pat-`, its region, then hex groups."""
PORTAL: Final = re.compile(r"[1-9][0-9]{0,11}")
_TOKEN: Final = re.compile(r"[A-Za-z0-9._~+/=-]{20,4000}")
"""An OAuth access or refresh token: HubSpot documents no shape, so a run of the characters
a token may hold."""
_CLIENT: Final = re.compile(r"[A-Za-z0-9-]{8,100}")
"""An app's client id or secret (HubSpot shows both as UUIDs)."""
_GONE: Final = re.compile(r"invalid, expired,? or revoked", re.IGNORECASE)

NOT_SET: Final = (
    "HubSpot's saved key isn't one Daimon can use. Ask an admin to connect HubSpot again."
)
ENDED: Final = "HubSpot says Daimon's sign-in has ended. Ask an admin to connect HubSpot again."
UNSAVED: Final = (
    "HubSpot's sign-in was renewed but couldn't be saved, so it wasn't used and nothing was "
    "done. Try again."
)
CHANGED: Final = "HubSpot's connection changed while this ran, so nothing was done. Try again."


def settings(values: Mapping[str, Any]) -> Mapping[str, Any]:
    """The saved values, if they are one whole form: an account's token, or a sign-in's
    access token with every part of its grant that is there in its shape; each with its
    account's Hub ID. `NotWhole` otherwise."""
    portal = values.get("portal")
    if isinstance(portal, bool) or not (
        isinstance(portal, str | int) and PORTAL.fullmatch(str(portal))
    ):
        raise NotWhole(NOT_SET)
    if "token" in values:
        token = values.get("token")
        if not (isinstance(token, str) and KEY.fullmatch(token)):
            raise NotWhole(NOT_SET)
        return values
    shapes = {"access_token": _TOKEN, "refresh_token": _TOKEN,
              "client_secret": _CLIENT, "client_id": _CLIENT}  # fmt: skip
    for key, shape in shapes.items():
        value = values.get(key)
        if value is not None and not (isinstance(value, str) and shape.fullmatch(value)):
            raise NotWhole(NOT_SET)
    if values.get("access_token") is None:
        raise NotWhole(NOT_SET)
    expires = values.get("expires_at")
    if expires is not None and (isinstance(expires, bool) or not isinstance(expires, int | float)):
        raise NotWhole(NOT_SET)
    return values


def bearer(values: Mapping[str, Any]) -> str:
    """The token a call sends (`settings` checked it)."""
    return cast(str, values.get("token") or values["access_token"])


def secrets(values: Mapping[str, Any]) -> tuple[str, ...]:
    """Every secret in `values`, to hide from what HubSpot says."""
    keys = ("token", "access_token", "client_secret", "refresh_token")
    return tuple(cast(str, values[k]) for k in keys if isinstance(values.get(k), str))


def signed_in(values: Mapping[str, Any]) -> str:
    """What Daimon used, as a refusal names it."""
    return "key" if "token" in values else "sign-in"


def _account(values: Mapping[str, Any]) -> tuple[str, str, str]:
    """The form, the account (its Hub ID) and the app a saved copy is for."""
    settings(values)
    form = "key" if "token" in values else "sign-in"
    return form, str(values["portal"]), str(values.get("client_id") or "")


def _same(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    """Two saved copies are one connection: the same form, for the same account, by the same
    app."""
    return _account(a) == _account(b)


async def _ask(values: Mapping[str, Any], send: Send) -> dict[str, Any]:
    """HubSpot's new token, from a 200 with JSON, asked through `send` (the boundary). The
    answer is read as sent, and a refusal's text has every secret hidden before any of it
    is read."""
    form = {"grant_type": "refresh_token", **{k: str(values[k]) for k in _grant.GRANT}}
    reply = await send(
        NAME, TOKEN_BASE, "POST", TOKEN_PATH, secret=(), check="", form=form, write=False
    )
    if reply.status >= 400:
        hidden = cast(dict[str, Any], _vendor.redact(_object(reply), secrets(values)))
        said = str(hidden.get("error_description") or hidden.get("message") or "")
        if (
            hidden.get("error") == "invalid_grant"
            or hidden.get("status") == "BAD_REFRESH_TOKEN"
            or _GONE.search(said)
        ):
            raise Ended(ENDED)
        reason = _vendor.plain(said, secrets(values), 200) if said.strip() else None
        raise Refused(
            _vendor.refused(NAME, reply.status, reason, write=False, check="", signed_in="sign-in")
        )
    body = _object(reply)
    token, expires, refresh = (
        body.get("access_token"),
        body.get("expires_in"),
        body.get("refresh_token"),
    )
    hub = body.get("hub_id", int(values["portal"]))
    if isinstance(hub, bool) or not isinstance(hub, int):
        raise Refused(_vendor.unreadable(NAME, False, ""))
    if hub != int(values["portal"]):
        raise ConnectionChanged(CHANGED)
    good = (
        reply.status == 200
        and isinstance(token, str)
        and _TOKEN.fullmatch(token) is not None
        and not isinstance(expires, bool)
        and isinstance(expires, int)
        and expires > 0
        and (refresh is None or (isinstance(refresh, str) and _TOKEN.fullmatch(refresh)))
    )
    if not good:
        raise Refused(_vendor.unreadable(NAME, False, ""))
    return body


def _object(reply: _vendor.Reply) -> dict[str, Any]:
    try:
        data = reply.data()
    except _vendor.Unreadable:
        return {}
    return cast(dict[str, Any], data) if isinstance(data, dict) else {}


RENEWAL: Final = Grant(
    "hubspot",
    settings=settings,
    same=_same,
    ask=_ask,
    ended=ENDED,
    unsaved=UNSAVED,
    changed=CHANGED,
    name=NAME,
)


async def current(runtime: McpRuntime, use: _host.Use) -> tuple[SavedKey, Mapping[str, Any]]:
    """The saved copy and the values to call with, renewed first when due (`_grant`)."""
    return await _grant.current(RENEWAL, runtime, use)


async def renew(
    runtime: McpRuntime, use: _host.Use, sent: SavedKey
) -> tuple[SavedKey, Mapping[str, Any]]:
    """A token in place of `sent`'s, just refused (`_grant.renew`)."""
    return await _grant.renew(RENEWAL, runtime, use, sent)


__all__ = [
    "ENDED",
    "NAME",
    "NOT_SET",
    "bearer",
    "current",
    "renew",
    "secrets",
    "settings",
    "signed_in",
]
