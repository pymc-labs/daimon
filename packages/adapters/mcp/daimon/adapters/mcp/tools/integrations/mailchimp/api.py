"""Mailchimp's Marketing API with the key saved for the call's place: reads only.

The saved key holds `api_key` (its data centre after the last hyphen, as in
`0123abcd-us1`) and `account`, the account's name. HTTP Basic with the key as the password,
on the data centre the key names, through the shared boundary (`_vendor.send`). Just before
each call, the saved key is read again by core's one rule (`token_renewal.current`, through
`_grant`, as Dub's calls are): a key replaced by another API key, removed, or
that can't be read again ends the tool with nothing more read. A Mailchimp key holds no
grant, so it is never renewed; its API key is what makes two saved copies one connection
(`GRANT.same`).
"""

from __future__ import annotations

import base64
import re
from collections.abc import Mapping, Sequence
from typing import Final, cast
from urllib.parse import quote

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.integrations import _grant, _host, _vendor
from daimon.core.token_renewal import Ended, Grant, NotWhole, Send
from fastmcp.exceptions import ToolError

NAME: Final = "Mailchimp"
KEY: Final = re.compile(r"([0-9a-f]{32})-([a-z]{2,4}[0-9]{1,3})")
"""A Mailchimp key: 32 hex characters, then its data centre, which becomes part of a host
name. Nothing else is sent, and only a whole key's parts are hidden from text."""
NO_KEY_VALUE: Final = (
    "Mailchimp's saved key isn't one Daimon can use. Ask an admin to connect Mailchimp again."
)
CHANGED: Final = (
    "Mailchimp's connection changed while this ran, so nothing more was read from Mailchimp. "
    "Try again."
)
FIND: Final = (
    "get the id from mailchimp_audiences, mailchimp_campaigns or mailchimp_automations first."
)
_REASON_MAX: Final = 300


def _key(values: Mapping[str, object]) -> tuple[str, str, str]:
    """The key, its core and its data centre; refused unless the whole key is one."""
    value = values.get("api_key")
    found = KEY.fullmatch(value) if isinstance(value, str) else None
    if found is None:
        raise NotWhole(NO_KEY_VALUE)
    return found.group(0), found.group(1), found.group(2)


def _settings(values: Mapping[str, object]) -> Mapping[str, object]:
    """The saved values, when they hold a whole key (`Grant.settings`)."""
    _key(values)
    return values


def _same(a: Mapping[str, object], b: Mapping[str, object]) -> bool:
    """Two saved copies are one connection: the same API key (`Grant.same`)."""
    return _key(a)[0] == _key(b)[0]


async def _ask(values: Mapping[str, object], send: Send) -> Mapping[str, object]:
    """Never asked: a Mailchimp key holds no grant to renew with (`token_renewal.renewable`)."""
    raise Ended(NO_KEY_VALUE)


GRANT: Final = Grant(
    "mailchimp", settings=_settings, same=_same, ask=_ask, ended=NO_KEY_VALUE,
    unsaved=CHANGED, changed=CHANGED, name=NAME,
)  # fmt: skip
"""Mailchimp's part of core's one rule for a saved key in use (`token_renewal.Grant`)."""


def segment(value: str) -> str:
    """An id as one path segment, so it can't reach another address."""
    if not str(value).strip("."):
        raise ToolError(f"{value!r} isn't a Mailchimp id. Nothing was looked up.")
    return quote(str(value), safe="")


async def get(
    runtime: McpRuntime,
    use: _host.Use,
    path: str,
    params: Mapping[str, str | int | None] | None = None,
) -> dict[str, object]:
    """One GET with the key saved now (`_grant.current`): Mailchimp's decoded JSON object,
    or a `ToolError` in plain words."""
    _, values = await _grant.current(GRANT, runtime, use)
    secret, core, dc = _key(values)
    token = base64.b64encode(f"daimon:{secret}".encode()).decode()
    sent = {k: v for k, v in (params or {}).items() if v is not None and v != ""}
    reply = await _vendor.send(
        NAME,
        f"https://{dc}.api.mailchimp.com/3.0",
        "GET",
        path,
        secret=(secret, core),
        check="",
        headers={"Authorization": f"Basic {token}"},
        params=cast("Mapping[str, str | int | Sequence[str]]", sent),
    )
    if reply.status >= 400:
        raise ToolError(
            _vendor.refused(NAME, reply.status, _reason(reply), write=False, check="", find=FIND)
        )
    try:
        data = reply.data()
    except _vendor.Unreadable:
        data = None
    if not isinstance(data, dict):
        raise ToolError(_vendor.unreadable(NAME, False, ""))
    return cast(dict[str, object], data)


def _reason(reply: _vendor.Reply) -> str | None:
    """Mailchimp's own title and detail, the key hidden first."""
    try:
        data = reply.data()
    except _vendor.Unreadable:
        return None
    if not isinstance(data, dict):
        return None
    body = cast(dict[str, object], data)
    said = " ".join(str(body[k]) for k in ("title", "detail") if body.get(k))
    return _vendor.plain(said, reply.secret, _REASON_MAX) if said else None


__all__ = ["CHANGED", "GRANT", "NAME", "NO_KEY_VALUE", "get", "segment"]
