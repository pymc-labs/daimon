"""Anthropic's Admin API with the admin key saved for the call's place: the daily cost and
usage reports and the workspace and key lists, each paged by the provider's cursor to its
end. Reads only, through the shared boundary (`_vendor.send`).

The saved key holds `admin_key` (`sk-ant-admin...`) and `organization`, the organization's
name. Before each request, every page included, the saved key is read again by core's one
rule (`token_renewal.current`, through `_grant`, as Dub's and Mailchimp's calls are): a key
replaced by another admin key, removed, or that can't be read again ends the tool with
nothing more read. An admin key holds no grant, so it is never renewed; the admin key is
what makes two saved copies one connection (`GRANT.same`).
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Final, Literal, NamedTuple

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.integrations import _grant, _host, _vendor
from daimon.core.token_renewal import Ended, Grant, NotWhole, Send
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, ValidationError

NAME: Final = "Anthropic"
BASE: Final = "https://api.anthropic.com"
VERSION: Final = "2023-06-01"
REPORT_PAGE: Final = 31
"""Days a report page holds."""
LIST_PAGE: Final = 100
MAX_PAGES: Final = 100
MAX_NAME_PAGES: Final = 20
"""Name list pages read at most (2,000 names); past it, the rest show as unnamed."""
NO_KEY_VALUE: Final = (
    "Anthropic's saved key isn't an admin key. Ask an admin to connect Anthropic again with "
    "an admin key."
)
CHANGED: Final = (
    "Anthropic's connection changed while this ran, so nothing more was read from Anthropic. "
    "Try again."
)

type Key = Callable[[], Awaitable[str]]
"""The admin key saved now, read again for each request (`key`)."""


class Cost(BaseModel):
    amount: str
    """A decimal string, in cents."""
    workspace_id: str | None = None
    model: str | None = None
    """Only on token costs."""


class CacheCreation(BaseModel):
    ephemeral_5m_input_tokens: int = 0
    ephemeral_1h_input_tokens: int = 0


class Usage(BaseModel):
    workspace_id: str | None = None
    api_key_id: str | None = None
    model: str | None = None
    uncached_input_tokens: int = 0
    cache_read_input_tokens: int = 0
    cache_creation: CacheCreation | None = None
    output_tokens: int = 0


class _Name(BaseModel):
    id: str
    name: str = ""


class _Page(BaseModel):
    """A report page, continued with its `next_page` cursor."""

    data: list[dict[str, object]] = []
    has_more: bool = False
    next_page: str | None = None


class _ListPage(BaseModel):
    """A workspace or key list page, continued after its `last_id`."""

    data: list[_Name] = []
    has_more: bool = False
    last_id: str | None = None


class _Bucket(BaseModel):
    starting_at: dt.datetime
    results: list[dict[str, object]] = []


def unreadable() -> str:
    return _vendor.unreadable(NAME, False, "")


def admin_key(values: Mapping[str, object]) -> str:
    """The saved admin key; `NotWhole` unless it is one."""
    value = values.get("admin_key")
    if not isinstance(value, str) or not value.startswith("sk-ant-admin"):
        raise NotWhole(NO_KEY_VALUE)
    if not value.isascii() or not value.isprintable() or " " in value:
        raise NotWhole(NO_KEY_VALUE)
    return value


def _settings(values: Mapping[str, object]) -> Mapping[str, object]:
    """The saved values, when they hold an admin key (`Grant.settings`)."""
    admin_key(values)
    return values


def _same(a: Mapping[str, object], b: Mapping[str, object]) -> bool:
    """Two saved copies are one connection: the same admin key (`Grant.same`)."""
    return admin_key(a) == admin_key(b)


async def _ask(values: Mapping[str, object], send: Send) -> Mapping[str, object]:
    """Never asked: an admin key holds no grant to renew with (`token_renewal.renewable`)."""
    raise Ended(NO_KEY_VALUE)


GRANT: Final = Grant(
    "spend", settings=_settings, same=_same, ask=_ask, ended=NO_KEY_VALUE, unsaved=CHANGED,
    changed=CHANGED, name=NAME,
)  # fmt: skip
"""Model spend's part of core's one rule for a saved key in use (`token_renewal.Grant`)."""


def key(runtime: McpRuntime, use: _host.Use) -> Key:
    """The call's admin key, read again by core's rule each time it is asked for
    (`_grant.current`); a removed, replaced or unreadable key raises a `ToolError`."""

    async def now() -> str:
        _, values = await _grant.current(GRANT, runtime, use)
        return admin_key(values)

    return now


async def _get(key: Key, path: str, params: Mapping[str, str | int | Sequence[str]]) -> object:
    """One GET with the admin key saved now (`key`)."""
    return await _send(await key(), path, params)


async def _send(secret: str, path: str, params: Mapping[str, str | int | Sequence[str]]) -> object:
    """One GET's decoded answer, or a `ToolError` in plain words."""
    reply = await _vendor.send(
        NAME,
        BASE,
        "GET",
        path,
        secret=secret,
        check="",
        headers={"x-api-key": secret, "anthropic-version": VERSION},
        params=params,
    )
    if reply.status >= 400:
        raise ToolError(
            _vendor.refused(NAME, reply.status, None, write=False, check="", signed_in="admin key")
        )
    try:
        return reply.data()
    except _vendor.Unreadable:
        raise ToolError(unreadable()) from None


def _onward(cursor: str | None, more: bool) -> str | None:
    """Where the next page starts; None after the last. A page that says there is more
    but not where, or that carries the key back, can't be followed."""
    if not more:
        return None
    if not cursor or _vendor.HIDDEN in cursor:
        raise ToolError(unreadable())
    return cursor


async def pages(
    key: Key, path: str, params: Mapping[str, str | int | Sequence[str]]
) -> list[dict[str, object]]:
    """Every row of one report, following `next_page` until there is no more, the key read
    again for each page."""
    out: list[dict[str, object]] = []
    cursor: str | None = None
    for _ in range(MAX_PAGES):
        answer = await _get(key, path, {**params, **({"page": cursor} if cursor else {})})
        try:
            page = _Page.model_validate(answer)
        except ValidationError:
            raise ToolError(unreadable()) from None
        out += page.data
        if (cursor := _onward(page.next_page, page.has_more)) is None:
            return out
    raise ToolError(f"{NAME} sent more than {MAX_PAGES} pages for this. Ask for a shorter period.")


async def _report[R: BaseModel](
    key: Key,
    path: str,
    row: type[R],
    start: dt.date,
    end: dt.date,
    group_by: list[str],
) -> list[tuple[dt.date, R]]:
    """One daily report for `start` to `end`, both included, as (UTC day, row)."""
    data = await pages(
        key,
        path,
        {
            "starting_at": f"{start.isoformat()}T00:00:00Z",
            "ending_at": f"{(end + dt.timedelta(days=1)).isoformat()}T00:00:00Z",
            "bucket_width": "1d",
            "group_by[]": group_by,
            "limit": REPORT_PAGE,
        },
    )
    try:
        buckets = [_Bucket.model_validate(b) for b in data]
        return [(b.starting_at.date(), row.model_validate(r)) for b in buckets for r in b.results]
    except ValidationError:
        raise ToolError(unreadable()) from None


async def costs(key: Key, start: dt.date, end: dt.date) -> list[tuple[dt.date, Cost]]:
    return await _report(
        key, "/v1/organizations/cost_report", Cost, start, end, ["workspace_id", "description"]
    )


async def usage(key: Key, start: dt.date, end: dt.date, by: str) -> list[tuple[dt.date, Usage]]:
    path = "/v1/organizations/usage_report/messages"
    return await _report(key, path, Usage, start, end, [by, "model"])


class Names(NamedTuple):
    by_id: dict[str, str]
    complete: bool
    """False when the list failed or ran past `MAX_NAME_PAGES`: some ids have no name."""


async def names(key: Key, what: Literal["workspaces", "api_keys"]) -> Names:
    """Id to name for every workspace (archived too) or key, paged after each page's
    `last_id`, as far as they can be read. The key is read again before each page, outside
    what a failed page forgives: a key removed, replaced or unreadable ends the call."""
    found: dict[str, str] = {}
    after: str | None = None
    extra = {"include_archived": "true"} if what == "workspaces" else {}
    for _ in range(MAX_NAME_PAGES):
        secret = await key()
        params = {"limit": LIST_PAGE, **extra, **({"after_id": after} if after else {})}
        try:
            answer = await _send(secret, f"/v1/organizations/{what}", params)
            page = _ListPage.model_validate(answer)
            after = _onward(page.last_id, page.has_more)
        except (ToolError, ValidationError):
            break
        found |= {n.id: n.name for n in page.data if n.name.strip()}
        if after is None:
            return Names(found, complete=True)
    return Names(found, complete=False)


__all__ = [
    "CHANGED",
    "GRANT",
    "NAME",
    "Cost",
    "Key",
    "Names",
    "Usage",
    "admin_key",
    "costs",
    "key",
    "names",
    "unreadable",
    "usage",
]
