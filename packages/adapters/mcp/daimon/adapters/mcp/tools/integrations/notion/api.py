"""Notion's API with the key saved for the call's place, through the shared boundary
(`_vendor.send`): one call, never sent again.

The saved key holds `token`, the token of the Notion integration an admin shared pages and
tables with; it is checked for its shape before anything is sent. Before each call, reads
and writes alike, the saved key is read again by core's one rule (`token_renewal.current`,
through `_grant`, as HubSpot's and LinkedIn's calls do): a key replaced by another token
since the tool began ends the tool with nothing more sent (`CHANGED`). A Notion key holds no
grant, so it is never renewed; its token is what makes two saved copies one connection
(`GRANT.same`). Every call goes to one
fixed host, each id is 32 hex characters and one path segment, and an answer counts only
with status 200 and a JSON object; anything else is refused as an answer Daimon couldn't
read.

Endpoints are Notion's, version 2026-03-11 (https://developers.notion.com/reference, read
2026-12-13; the reads were checked against Notion itself on 2026-12-11):

- search: `POST /v1/search`, with `query`, `filter` (`object` is `page` or `data_source`),
  `page_size` and `start_cursor`; 200 with `results`, `has_more` and `next_cursor`. It sees
  only what is shared with the integration and matches words in titles;
- a page or a row: `GET /v1/pages/{id}`; a row's `parent` names its `data_source_id`;
- a page's blocks: `GET /v1/blocks/{id}/children`, 100 a page with `start_cursor`;
- a table: `GET /v1/databases/{id}` lists its `data_sources`; `GET /v1/data_sources/{id}`
  gives its `title` and its columns (`properties`, by name, each with `type` and, for a
  choice, its `options`); `POST /v1/data_sources/{id}/query` its rows, with `filter`,
  `sorts`, `page_size` and `start_cursor`;
- the integration: `GET /v1/users/me`, a bot with `bot.workspace_name`;
- a change: `PATCH /v1/pages/{id}` with `properties`, each by its column's name; omitted
  columns keep their values; text is at most 2,000 characters;
- an addition to a page: `PATCH /v1/blocks/{id}/children` with `children`, at most 100,
  added after the page's last block; 200 with `results`, the blocks added;
- a new row: `POST /v1/pages` with `parent` (`type` `data_source_id`) and `properties`;
  200 with the new page, its `parent` naming the table;
- limits: a 429 with `Retry-After` in seconds; nothing was done.
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Final, cast

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.integrations import _grant, _host, _vendor
from daimon.core.card_text import hidden_characters
from daimon.core.token_renewal import Ended, Grant, NotWhole, Send
from fastmcp.exceptions import ToolError

NAME: Final = "Notion"
BASE: Final = "https://api.notion.com"
VERSION: Final = "2026-03-11"
TOKEN: Final = re.compile(r"[A-Za-z0-9_]{20,200}")
"""An integration's token as Notion shows one (`ntn_...`, older `secret_...`)."""
ID: Final = re.compile(r"[0-9a-f]{32}")
_HEX_RUN: Final = re.compile(r"[0-9a-fA-F]{32,}")
_VIEW: Final = re.compile(r"[?&]v=[0-9a-fA-F-]*")
_REASON_MAX: Final = 300
PAGE: Final = 100
"""The most of anything Notion gives in one answer."""

NOT_SET: Final = (
    "Notion's saved key isn't one Daimon can use. Ask an admin to connect Notion again."
)
CHANGED: Final = (
    "Notion's connection changed while this ran, so nothing more was sent to Notion. Try again."
)
NOT_SHARED: Final = (
    "Notion has nothing by that id that it shares with Daimon's integration. It may not "
    "exist, or nobody shared it with the integration: in Notion, the page's ••• menu, then "
    "Connections, adds it."
)
CHECK: Final = (
    "look at the row with notion_rows before anything else, and never send the change again "
    "before you have looked."
)
PAGE_CHECK: Final = (
    "look at the page with notion_page before anything else, and never add the lines again "
    "before you have looked."
)
ROWS_CHECK: Final = (
    "look at the table with notion_rows before anything else, and never add the row again "
    "before you have looked."
)
NOT_AN_ID: Final = _host.refusal(
    "That isn't a Notion id, so nothing was done.",
    agent="pass the id exactly as notion_find, notion_page or notion_rows gave it.",
)


def faithful(text: str) -> bool:
    """`text` reads on a card exactly as Notion has it: not empty, no space at either end,
    no run of spaces, tab or line break, and no character a card can't show."""
    return bool(text) and " ".join(text.split()) == text and not hidden_characters(text)


@dataclass(frozen=True)
class Call:
    """What every Notion request of one tool call uses: the server's runtime, and where
    the call is with the key `begin` read there (`_host.Use`)."""

    runtime: McpRuntime
    use: _host.Use


def _settings(values: Mapping[str, Any]) -> Mapping[str, Any]:
    """The saved values, when the token has a token's shape (`Grant.settings`)."""
    value = values.get("token")
    if not isinstance(value, str) or not TOKEN.fullmatch(value):
        raise NotWhole(NOT_SET)
    return values


def _same(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    """Two saved copies are one connection: the same token (`Grant.same`)."""
    return _settings(a)["token"] == _settings(b)["token"]


async def _ask(values: Mapping[str, Any], send: Send) -> Mapping[str, Any]:
    """Never asked: a Notion key holds no grant to renew with (`token_renewal.renewable`)."""
    raise Ended(NOT_SET)


GRANT: Final = Grant(
    "notion", settings=_settings, same=_same, ask=_ask, ended=NOT_SET, unsaved=CHANGED,
    changed=CHANGED, name=NAME,
)  # fmt: skip
"""Notion's part of core's one rule for a saved key in use (`token_renewal.Grant`)."""


async def token(use: Call) -> str:
    """The token saved now, read again before each call (`_grant.current`); a `ToolError`
    when it isn't one or the key changed to another since the tool began."""
    _, values = await _grant.current(GRANT, use.runtime, use.use)
    return str(values["token"])


def normalize(raw: str) -> str | None:
    """The 32-character id in a Notion id, with or without hyphens, or in a Notion link:
    lowercase, without hyphens. A link's view (`v=`) is left out: the id is what it shows."""
    runs = _HEX_RUN.findall(_VIEW.sub("", raw.strip()).replace("-", ""))
    return runs[-1][-32:].lower() if runs else None


def compact(raw: object) -> str:
    """An id Notion sent, as the tools show it: 32 hex characters, or "" when it isn't one."""
    found = normalize(str(raw or ""))
    return found if found is not None and ID.fullmatch(found) else ""


def path(kind: str, notion_id: str, rest: str = "") -> str:
    """One object's address: its id checked to be one, so it is one path segment."""
    if not ID.fullmatch(notion_id):
        raise ToolError(NOT_AN_ID)
    return f"/v1/{kind}/{notion_id}{rest}"


def _reason(reply: _vendor.Reply) -> str | None:
    """Notion's own message, the key hidden before it is put on one line and clipped."""
    try:
        data = reply.data()
    except _vendor.Unreadable:
        return None
    message = cast(dict[str, object], data).get("message") if isinstance(data, dict) else None
    return _vendor.plain(message, reply.secret, _REASON_MAX) if message else None


def _wait(reply: _vendor.Reply) -> str:
    try:
        seconds = max(1, math.ceil(float(reply.headers["retry-after"])))
    except (KeyError, ValueError):
        return "Try again in a few seconds."
    return f"Try again in {seconds} seconds."


async def call(
    use: Call,
    method: str,
    address: str,
    *,
    params: Mapping[str, str | int] | None = None,
    body: Mapping[str, object] | None = None,
    write: bool | None = None,
    missing: bool = False,
    check: str = CHECK,
) -> dict[str, Any] | None:
    """One Notion call: its JSON object, or a `ToolError` in plain words. `missing`: a 404,
    or the 400 Notion gives an id of another kind, answers None. `write=False` says a POST
    only reads (a search, a query). `check` tells the agent how to look before a write is
    asked for again, after an answer that doesn't say whether it was done."""
    secret = await token(use)
    write = method.upper() != "GET" if write is None else write
    reply = await _vendor.send(
        NAME,
        BASE,
        method,
        address,
        secret=secret,
        check=check,
        headers={"Authorization": f"Bearer {secret}", "Notion-Version": VERSION},
        params=params,
        body=body,
        write=write,
    )
    if missing and reply.status in (400, 404):
        return None
    if reply.status == 404:
        raise ToolError(f"{NOT_SHARED}{' Nothing was changed.' if write else ''}")
    if reply.status >= 400:
        raise ToolError(
            _vendor.refused(
                NAME,
                reply.status,
                _reason(reply),
                write=write,
                check=check,
                wait=_wait(reply) if reply.status == 429 else None,
            )
        )
    try:
        data = reply.data()
    except _vendor.Unreadable:
        data = None
    if reply.status != 200 or not isinstance(data, dict):
        raise ToolError(_vendor.unreadable(NAME, write, check))
    return cast(dict[str, Any], data)


async def read(
    use: Call,
    method: str,
    address: str,
    *,
    params: Mapping[str, str | int] | None = None,
    body: Mapping[str, object] | None = None,
    write: bool | None = None,
    check: str = CHECK,
) -> dict[str, Any]:
    """`call` that never answers None."""
    found = await call(use, method, address, params=params, body=body, write=write, check=check)
    assert found is not None
    return found


def objects(value: object) -> list[dict[str, Any]]:
    """The JSON objects in a list Notion sent; nothing for anything else."""
    if not isinstance(value, list):
        return []
    return [cast(dict[str, Any], x) for x in cast(list[object], value) if isinstance(x, dict)]


def one(value: object) -> dict[str, Any]:
    return cast(dict[str, Any], value) if isinstance(value, dict) else {}


async def listed(use: Call, address: str, *, most: int) -> tuple[list[dict[str, Any]], bool]:
    """A list Notion gives 100 a page, read to at most `most`; and whether some were left."""
    found: list[dict[str, Any]] = []
    params: dict[str, str | int] = {"page_size": PAGE}
    while True:
        data = await read(use, "GET", address, params=params)
        found += objects(data.get("results"))
        cursor = data.get("next_cursor")
        if data.get("has_more") is not True or not isinstance(cursor, str) or not cursor:
            return found, False
        if len(found) >= most:
            return found[:most], True
        params["start_cursor"] = cursor


async def workspace(use: Call) -> str:
    """The name of the Notion workspace the saved key's integration is in."""
    me = await read(use, "GET", "/v1/users/me")
    name = one(me.get("bot")).get("workspace_name")
    if me.get("type") != "bot" or not isinstance(name, str) or not name:
        raise ToolError(_vendor.unreadable(NAME, False, CHECK))
    return name


__all__ = [
    "BASE",
    "CHANGED",
    "CHECK",
    "GRANT",
    "ID",
    "NAME",
    "NOT_SET",
    "NOT_SHARED",
    "PAGE_CHECK",
    "ROWS_CHECK",
    "VERSION",
    "Call",
    "call",
    "compact",
    "faithful",
    "listed",
    "normalize",
    "objects",
    "one",
    "path",
    "read",
    "token",
    "workspace",
]
