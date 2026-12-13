"""LinkedIn's grant for one company page, saved with the key, in one of two forms.

The saved key holds `organization` (a number or `urn:li:organization:<n>`) and either
`access_token` alone, used as it is
until an admin replaces it, or `client_id`, `client_secret` and `refresh_token`, with which
Daimon renews the access token itself (`expires_at`, epoch seconds). Every value is checked
for its shape before it is sent or used to hide text.

Renewal follows LinkedIn's programmatic refresh tokens
(https://learn.microsoft.com/en-us/linkedin/shared/authentication/programmatic-refresh-tokens,
read 2026-12-13): a form POST to `/oauth/v2/accessToken`; the refresh token keeps its first
expiry, and a gone one is a 400 "invalid, expired or revoked". When and how a renewal is
saved and used is the rule every renewing integration follows (`_grant`).
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any, Final, cast

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.integrations import _grant, _host, _vendor
from daimon.core.key_home import SavedKey
from fastmcp.exceptions import ToolError

NAME: Final = "LinkedIn"
TOKEN_BASE: Final = "https://www.linkedin.com"
TOKEN_PATH: Final = "/oauth/v2/accessToken"
GRANT: Final = _grant.GRANT
_TOKEN: Final = re.compile(r"[A-Za-z0-9._~+/=-]{20,2000}")
"""An access or refresh token: LinkedIn's are about 500 characters, up to 1,000."""
_CLIENT_SECRET: Final = re.compile(r"[A-Za-z0-9._~+/=-]{12,200}")
_CLIENT_ID: Final = re.compile(r"[A-Za-z0-9]{6,100}")
_ORGANIZATION: Final = re.compile(r"(?:urn:li:organization:)?([0-9]{1,20})")
_GONE: Final = re.compile(r"invalid, expired,? or revoked", re.IGNORECASE)

NOT_SET: Final = (
    "LinkedIn isn't fully connected here. Ask an admin to connect the company page again."
)
RENEW: Final = "LinkedIn says Daimon's sign-in has ended. Ask an admin to connect LinkedIn again."
UNSAVED: Final = (
    "LinkedIn's sign-in was renewed but couldn't be saved, so it wasn't used and nothing was "
    "done. Try again."
)
CHANGED: Final = "LinkedIn's connection changed while this ran, so nothing was done. Try again."


def organization(values: Mapping[str, Any]) -> str:
    """The page's organization URN, from a number or a URN."""
    found = _ORGANIZATION.fullmatch(str(values.get("organization") or "").strip())
    if found is None:
        raise ToolError(NOT_SET)
    return f"urn:li:organization:{found.group(1)}"


def settings(values: Mapping[str, Any]) -> Mapping[str, Any]:
    """The saved values, if every one has its shape and they make a whole grant: an access
    token, or all three of the renewing grant's parts."""
    organization(values)
    shapes = {"access_token": _TOKEN, "refresh_token": _TOKEN,
              "client_secret": _CLIENT_SECRET, "client_id": _CLIENT_ID}  # fmt: skip
    for key, shape in shapes.items():
        value = values.get(key)
        if value is not None and not (isinstance(value, str) and shape.fullmatch(value)):
            raise ToolError(NOT_SET)
    grant = [values.get(k) is not None for k in GRANT]
    if any(grant) and not all(grant):
        raise ToolError(NOT_SET)
    if values.get("access_token") is None and not all(grant):
        raise ToolError(NOT_SET)
    expires = values.get("expires_at")
    if expires is not None and (isinstance(expires, bool) or not isinstance(expires, int | float)):
        raise ToolError(NOT_SET)
    return values


def secrets(values: Mapping[str, Any]) -> tuple[str, ...]:
    """Every secret in `values` (already checked by `settings`), to hide from what LinkedIn
    says."""
    keys = ("access_token", "client_secret", "refresh_token")
    return tuple(cast(str, values[k]) for k in keys if values.get(k) is not None)


def _same(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    """Two saved copies are for the same company page."""
    return organization(a) == organization(b)


RENEWAL: Final = _grant.Renewal(
    "linkedin",
    settings=settings,
    same=_same,
    ask=lambda values: _ask(values),
    ended=RENEW,
    unsaved=UNSAVED,
    changed=CHANGED,
)


async def current(runtime: McpRuntime, use: _host.Use) -> tuple[SavedKey, Mapping[str, Any]]:
    """The saved copy and the values to call with, renewed first when its token is due
    (`_grant.current`)."""
    return await _grant.current(RENEWAL, runtime, use)


async def renew(
    runtime: McpRuntime, use: _host.Use, sent: SavedKey
) -> tuple[SavedKey, Mapping[str, Any]]:
    """A token in place of `sent`'s, just refused (`_grant.renew`)."""
    return await _grant.renew(RENEWAL, runtime, use, sent)


async def _ask(values: Mapping[str, Any]) -> dict[str, Any]:
    """LinkedIn's new token, from its documented answer (200, JSON). The answer is read as
    sent: LinkedIn may give back the refresh token it was sent, and hiding that would turn a
    good renewal into an unreadable one. A refusal's text has every secret hidden before any
    of it is read."""
    form = {"grant_type": "refresh_token", **{k: str(values[k]) for k in GRANT}}
    reply = await _vendor.send(
        NAME, TOKEN_BASE, "POST", TOKEN_PATH, secret=(), check="", form=form, write=False
    )
    if reply.status >= 400:
        hidden = cast(dict[str, Any], _vendor.redact(_object(reply), secrets(values)))
        said = str(hidden.get("error_description") or "")
        if hidden.get("error") == "invalid_grant" or _GONE.search(said):
            raise ToolError(RENEW)
        reason = _vendor.plain(said, secrets(values), 200) if said.strip() else None
        raise ToolError(
            _vendor.refused(NAME, reply.status, reason, write=False, check="", signed_in="sign-in")
        )
    if reply.status != 200:
        raise ToolError(_vendor.unreadable(NAME, False, ""))
    body = _object(reply)
    token, expires = body.get("access_token"), body.get("expires_in")
    refresh = body.get("refresh_token")
    if not (isinstance(token, str) and _TOKEN.fullmatch(token)):
        raise ToolError(_vendor.unreadable(NAME, False, ""))
    if isinstance(expires, bool) or not isinstance(expires, int) or expires <= 0:
        raise ToolError(_vendor.unreadable(NAME, False, ""))
    if refresh is not None and not (isinstance(refresh, str) and _TOKEN.fullmatch(refresh)):
        raise ToolError(_vendor.unreadable(NAME, False, ""))
    return body


def _object(reply: _vendor.Reply) -> dict[str, Any]:
    try:
        data = reply.data()
    except _vendor.Unreadable:
        return {}
    return cast(dict[str, Any], data) if isinstance(data, dict) else {}


__all__ = ["NAME", "current", "organization", "renew", "secrets", "settings"]
