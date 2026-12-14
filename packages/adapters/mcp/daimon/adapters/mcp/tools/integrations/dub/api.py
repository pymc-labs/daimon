"""Dub's REST API with the key saved for the call's place: one call, no retry.

The saved key holds `api_key` and, optionally, the campaign `rules` (`dub.rules`). Every
call goes through the shared boundary (`_vendor.send`), so no result or error carries the
key and no answer is read past its limit. Just before the call, the saved key is read again
by core's one rule (`token_renewal.current`, through `_grant`, as LinkedIn's, HubSpot's and
Notion's calls are): a key replaced by another API key, removed, or that can't be read again
ends the tool with nothing sent. A Dub key holds no grant, so it is never renewed; its API
key is what makes two saved copies one connection (`GRANT.same`).
"""

from __future__ import annotations

import math
import time
from collections.abc import Mapping
from typing import Final, cast

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.integrations import _grant, _host, _vendor
from daimon.core.token_renewal import Ended, Grant, NotWhole, Send
from fastmcp.exceptions import ToolError

BASE: Final = "https://api.dub.co"
NAME: Final = "Dub"
CHECK: Final = (
    "Before trying again, call dub_links with search set to the destination or the short "
    "name to see whether the link was made."
)
NO_KEY_VALUE: Final = "Dub's saved key has no API key in it. Ask an admin to connect Dub again."
CHANGED: Final = "Dub's connection changed while this ran, so nothing was sent to Dub. Try again."
_DUPLICATE: Final = ("already exist", "already taken", "already in use", "duplicate")
_MESSAGE_MAX: Final = 300


def _settings(values: Mapping[str, object]) -> Mapping[str, object]:
    """The saved values, when they hold an API key (`Grant.settings`)."""
    value = values.get("api_key")
    if not isinstance(value, str) or not value:
        raise NotWhole(NO_KEY_VALUE)
    return values


def _same(a: Mapping[str, object], b: Mapping[str, object]) -> bool:
    """Two saved copies are one connection: the same API key (`Grant.same`)."""
    return _settings(a)["api_key"] == _settings(b)["api_key"]


async def _ask(values: Mapping[str, object], send: Send) -> Mapping[str, object]:
    """Never asked: a Dub key holds no grant to renew with (`token_renewal.renewable`)."""
    raise Ended(NO_KEY_VALUE)


GRANT: Final = Grant(
    "dub", settings=_settings, same=_same, ask=_ask, ended=NO_KEY_VALUE, unsaved=CHANGED,
    changed=CHANGED, name=NAME,
)  # fmt: skip
"""Dub's part of core's one rule for a saved key in use (`token_renewal.Grant`)."""


def unreadable(method: str) -> str:
    """Dub's answer can't be read: for a write, whether it was done is unknown."""
    return _vendor.unreadable(NAME, method.upper() != "GET", CHECK)


def _message(reply: _vendor.Reply) -> str:
    """Dub's own reason, the key hidden before it is put on one line and clipped."""
    try:
        data = reply.data()
    except _vendor.Unreadable:
        data = None
    error = cast(dict[str, object], data).get("error") if isinstance(data, dict) else None
    message = cast(dict[str, object], error).get("message") if isinstance(error, dict) else None
    if not message:
        return "Dub had a problem and gave no reason."
    said = _vendor.plain(message, reply.secret, _MESSAGE_MAX)
    return said if said.endswith((".", "!", "?", "…")) else f"{said}."


def _next(message: str) -> str:
    low = message.lower()
    if any(m in low for m in _DUPLICATE) and ("key" in low or "slug" in low):
        return "Choose another short name, or leave it out for a random one."
    return "Change what Dub names, then try again."


def _too_many(reply: _vendor.Reply, path: str) -> str:
    """Dub's limit: when to try again, in seconds from `x-ratelimit-reset` (epoch seconds)."""
    try:
        wait = max(1, math.ceil(int(reply.headers["x-ratelimit-reset"]) - time.time()))
        when = f"{wait} seconds"
    except (KeyError, ValueError):
        when = "a few seconds"
    if path == "/analytics":
        return f"Dub allows only a few analytics calls at a time. Try again in {when}."
    return f"Dub is limiting calls right now. Try again in {when}."


async def call(
    runtime: McpRuntime,
    use: _host.Use,
    method: str,
    path: str,
    *,
    params: Mapping[str, str | int] | None = None,
    body: Mapping[str, object] | None = None,
    conflict: str | None = None,
) -> object:
    """One Dub call with the key saved now (`_grant.current`): its decoded JSON, or a
    `ToolError` in plain words. `conflict` is what a 409 says."""
    _, values = await _grant.current(GRANT, runtime, use)
    secret = str(values["api_key"])
    reply = await _vendor.send(
        NAME,
        BASE,
        method,
        path,
        secret=secret,
        check=CHECK,
        headers={"Authorization": f"Bearer {secret}"},
        params=params,
        body=body,
    )
    if reply.status == 429:
        raise ToolError(_too_many(reply, path))
    if reply.status == 409 and conflict:
        raise ToolError(conflict)
    if reply.status >= 400:
        message = _message(reply)
        nothing = "Nothing was made. " if method.upper() != "GET" else ""
        raise ToolError(f"Dub refused this: {message} {nothing}{_next(message)}")
    try:
        return reply.data()
    except _vendor.Unreadable:
        raise ToolError(unreadable(method)) from None


__all__ = [
    "BASE",
    "CHANGED",
    "CHECK",
    "GRANT",
    "NAME",
    "NO_KEY_VALUE",
    "call",
    "unreadable",
]
