"""Anthropic's Admin API with the admin key saved for the call's place: the daily cost and
usage reports and the workspace and key lists, each paged by the provider's cursor to its
end. Reads only, through the shared boundary (`_vendor.send`).

The saved key holds `admin_key` (`sk-ant-admin...`) and `organization`, the organization's
name.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Mapping, Sequence
from typing import Final, Literal, NamedTuple

from daimon.adapters.mcp.tools.integrations import _vendor
from daimon.core.key_home import SavedKey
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


def admin_key(key: SavedKey) -> str:
    value = key.values.get("admin_key")
    if not isinstance(value, str) or not value.startswith("sk-ant-admin"):
        raise ToolError(NO_KEY_VALUE)
    if not value.isascii() or not value.isprintable() or " " in value:
        raise ToolError(NO_KEY_VALUE)
    return value


async def _get(secret: str, path: str, params: Mapping[str, str | int | Sequence[str]]) -> object:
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
    secret: str, path: str, params: Mapping[str, str | int | Sequence[str]]
) -> list[dict[str, object]]:
    """Every row of one report, following `next_page` until there is no more."""
    out: list[dict[str, object]] = []
    cursor: str | None = None
    for _ in range(MAX_PAGES):
        try:
            page = _Page.model_validate(
                await _get(secret, path, {**params, **({"page": cursor} if cursor else {})})
            )
        except ValidationError:
            raise ToolError(unreadable()) from None
        out += page.data
        if (cursor := _onward(page.next_page, page.has_more)) is None:
            return out
    raise ToolError(f"{NAME} sent more than {MAX_PAGES} pages for this. Ask for a shorter period.")


async def _report[R: BaseModel](
    secret: str,
    path: str,
    row: type[R],
    start: dt.date,
    end: dt.date,
    group_by: list[str],
) -> list[tuple[dt.date, R]]:
    """One daily report for `start` to `end`, both included, as (UTC day, row)."""
    data = await pages(
        secret,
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


async def costs(secret: str, start: dt.date, end: dt.date) -> list[tuple[dt.date, Cost]]:
    return await _report(
        secret, "/v1/organizations/cost_report", Cost, start, end, ["workspace_id", "description"]
    )


async def usage(secret: str, start: dt.date, end: dt.date, by: str) -> list[tuple[dt.date, Usage]]:
    path = "/v1/organizations/usage_report/messages"
    return await _report(secret, path, Usage, start, end, [by, "model"])


class Names(NamedTuple):
    by_id: dict[str, str]
    complete: bool
    """False when the list failed or ran past `MAX_NAME_PAGES`: some ids have no name."""


async def names(secret: str, what: Literal["workspaces", "api_keys"]) -> Names:
    """Id to name for every workspace (archived too) or key, paged after each page's
    `last_id`, as far as they can be read."""
    found: dict[str, str] = {}
    after: str | None = None
    extra = {"include_archived": "true"} if what == "workspaces" else {}
    try:
        for _ in range(MAX_NAME_PAGES):
            params = {"limit": LIST_PAGE, **extra, **({"after_id": after} if after else {})}
            page = _ListPage.model_validate(await _get(secret, f"/v1/organizations/{what}", params))
            found |= {n.id: n.name for n in page.data if n.name.strip()}
            if (after := _onward(page.last_id, page.has_more)) is None:
                return Names(found, complete=True)
    except (ToolError, ValidationError):
        pass
    return Names(found, complete=False)


__all__ = ["NAME", "Cost", "Names", "Usage", "admin_key", "costs", "names", "unreadable", "usage"]
