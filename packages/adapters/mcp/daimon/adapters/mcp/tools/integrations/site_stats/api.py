"""Google Analytics 4 and Search Console, read as the site statistics service account.

The saved key holds `account`, the service account's address; `property`, the usual GA4
property's id (digits); and, optionally, `site`, the usual Search Console site
(`sc-domain:example.com`, or an address prefix ending in `/`). It holds no secret: core
asks Google for the account's own token as Daimon's runtime identity
(`site_stats_token.token`). That answers `NOT_SET_UP` when the key names no service account,
and `NOT_ALLOWED` unless the operator binds the account to this workspace
(`Settings.site_stats_accounts`), before any token is asked for or used.

Before each request the saved key is read again by core's one rule
(`token_renewal.current`, through `_grant`, as Dub's and Mailchimp's calls are): a
key removed, replaced by one for another account, or that can't be read ends the call with
nothing more read. The token goes only to Google's fixed HTTPS hosts below, through the
shared boundary (`_vendor.send`), which hides it in every answer and error. A token Google
refuses (401) is dropped and asked for once more.

Which websites there are is what Google shares with the account: GA4 properties by their
web streams' host (`ga_sites`) and Search Console sites (`gsc_sites`), each read up to
`MOST_PAGES` pages, and at most `MOST_PROPERTIES` properties' streams.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from typing import Final, Literal, cast
from urllib.parse import quote

import structlog
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.integrations import _grant, _host, _vendor
from daimon.core import site_stats_token
from daimon.core.token_renewal import Ended, Grant, NotWhole, Send
from fastmcp.exceptions import ToolError

logger = structlog.get_logger()

NAME: Final = "Google site statistics"
"""The name a person says for the integration."""
ANALYTICS: Final = "Google Analytics"
SEARCH_CONSOLE: Final = "Search Console"
DATA: Final = "https://analyticsdata.googleapis.com"
ADMIN: Final = "https://analyticsadmin.googleapis.com"
WEBMASTERS: Final = "https://www.googleapis.com"
GSC: Final = "/webmasters/v3"
MOST_PAGES: Final = 10
"""Pages of one listing read at most in a call."""
MOST_PROPERTIES: Final = 50
"""GA4 properties whose web streams one call reads at most."""
PAGE: Final = 200
PROPERTY: Final = re.compile(r"[0-9]{1,20}")
SITE: Final = re.compile(r"sc-domain:[a-z0-9.-]{1,253}|https?://[^\s/]{1,253}/\S{0,2000}")
"""A Search Console site: a domain property, or an address prefix (`https://host/...`)."""
NO_KEY_VALUE: Final = (
    "Google site statistics' saved connection isn't one Daimon can use. Ask an admin to "
    "connect Google site statistics again."
)
NOT_SET_UP: Final = (
    "Google site statistics isn't set up here: its connection names no Google service "
    "account, so nothing was read. Ask an admin to connect it with the service account "
    "that reads the website's statistics."
)
NOT_ALLOWED: Final = (
    "Google site statistics can't read as {account} for your team, so nothing was read. "
    "Ask whoever runs Daimon to allow this Google account for your team."
)
NO_TOKEN: Final = (
    "Google didn't let Daimon act as the site statistics service account, so nothing was "
    "read. Ask whoever runs Daimon to check that Daimon may act as that account."
)
REFUSED: Final = (
    "{vendor} refused the site statistics service account, so nothing was read. Ask an "
    "admin to check that the account may read this website there."
)
CHANGED: Final = (
    "Google site statistics' connection changed while this ran, so nothing more was read. "
    "Try again."
)
SITES: Final = "site_stats_gsc_sites lists the websites the account can read."


def _settings(values: Mapping[str, object]) -> Mapping[str, object]:
    """The saved values, when each one there has its shape (`Grant.settings`). A missing
    service account isn't refused here: `site_stats_token` answers that it isn't set up."""
    found = values.get("property")
    if found not in (None, "") and not (isinstance(found, str) and PROPERTY.fullmatch(found)):
        raise NotWhole(NO_KEY_VALUE)
    site = values.get("site")
    if site not in (None, "") and not (isinstance(site, str) and SITE.fullmatch(site)):
        raise NotWhole(NO_KEY_VALUE)
    return values


def _same(a: Mapping[str, object], b: Mapping[str, object]) -> bool:
    """Two saved copies are one connection: the same service account (`Grant.same`)."""
    return a.get("account") == b.get("account")


async def _ask(values: Mapping[str, object], send: Send) -> Mapping[str, object]:
    """Never asked: the key holds no grant; its token is asked for as the account each
    time (`token_renewal.renewable`)."""
    raise Ended(NO_KEY_VALUE)


GRANT: Final = Grant(
    "site_stats", settings=_settings, same=_same, ask=_ask, ended=NO_KEY_VALUE,
    unsaved=CHANGED, changed=CHANGED, name=NAME,
)  # fmt: skip
"""Site statistics' part of core's one rule for a saved key in use (`token_renewal.Grant`)."""


class GoogleRefused(ToolError):
    """Google answered, and refused or sent what Daimon can't read: one listing's failure,
    which a call reading several may note and go on. Anything else ends the call (a key
    removed, no token, no answer)."""


@dataclass(frozen=True)
class Call:
    """One tool call: what each request needs to read its key again."""

    runtime: McpRuntime
    use: _host.Use


def binding(runtime: McpRuntime) -> Mapping[uuid.UUID, Collection[str]]:
    """The operator's site statistics accounts by workspace; raises when it can't be read
    (`site_stats_token` then refuses)."""
    return runtime.settings.site_stats_accounts


async def _token(call: Call) -> tuple[Mapping[str, object], str]:
    """The saved values now and the account's token, for this call's workspace."""
    _, values = await _grant.current(GRANT, call.runtime, call.use)
    try:
        found = await site_stats_token.token(
            values,
            tenant_id=call.use.place.tenant_id,
            binding=lambda: binding(call.runtime),
            transport=_vendor.transport(),
        )
    except site_stats_token.NoToken as failed:
        logger.warning("site_stats.no_token", step=failed.code)
        raise ToolError(NO_TOKEN) from None
    if found == site_stats_token.NOT_SET_UP:
        raise ToolError(NOT_SET_UP)
    if found == site_stats_token.NOT_ALLOWED:
        raise ToolError(NOT_ALLOWED.format(account=site_stats_token.account(values)))
    return values, found


async def saved(call: Call) -> Mapping[str, object]:
    """The saved values now, read by the same rule as before a request."""
    _, values = await _grant.current(GRANT, call.runtime, call.use)
    return values


async def read(
    call: Call,
    base: str,
    path: str,
    *,
    params: Mapping[str, str | int] | None = None,
    body: Mapping[str, object] | None = None,
) -> dict[str, object]:
    """One read (a GET, or a POST that only asks, `body`): Google's decoded JSON object,
    or a `ToolError` in plain words that carries no token."""
    vendor = SEARCH_CONSOLE if base == WEBMASTERS else ANALYTICS
    for again in (True, False):
        values, secret = await _token(call)
        reply = await _vendor.send(
            vendor,
            base,
            "GET" if body is None else "POST",
            path,
            secret=secret,
            check="",
            headers={"Authorization": f"Bearer {secret}"},
            params=params,
            body=body,
            write=False,
        )
        if reply.status == 401 and again:
            site_stats_token.forget(values, transport=_vendor.transport())
            continue
        if reply.status == 401:
            raise GoogleRefused(REFUSED.format(vendor=vendor))
        if reply.status >= 400:
            raise GoogleRefused(
                _vendor.refused(
                    vendor, reply.status, _reason(reply), write=False, check="",
                    signed_in="service account", find=SITES,
                )
            )  # fmt: skip
        try:
            data = reply.data()
        except _vendor.Unreadable:
            data = None
        if not isinstance(data, dict):
            raise GoogleRefused(_vendor.unreadable(vendor, False, ""))
        return cast(dict[str, object], data)
    raise AssertionError("unreachable")


def _reason(reply: _vendor.Reply) -> str | None:
    """Google's own message, the token hidden first."""
    try:
        data = reply.data()
    except _vendor.Unreadable:
        return None
    error = cast(dict[str, object], data).get("error") if isinstance(data, dict) else None
    said = cast(dict[str, object], error).get("message") if isinstance(error, dict) else None
    return _vendor.plain(str(said), reply.secret, 300) if said else None


def items(value: object) -> list[dict[str, object]]:
    """The objects in a list Google sent; anything else is left out."""
    found = cast(list[object], value) if isinstance(value, list) else []
    return [cast(dict[str, object], x) for x in found if isinstance(x, dict)]


async def pages(call: Call, base: str, path: str, key: str) -> tuple[list[dict[str, object]], bool]:
    """Every item of one listing, up to `MOST_PAGES` pages; and whether it was read to its
    end."""
    out: list[dict[str, object]] = []
    cursor = ""
    for _ in range(MOST_PAGES):
        params: dict[str, str | int] = {
            "pageSize": PAGE,
            **({"pageToken": cursor} if cursor else {}),
        }
        body = await read(call, base, path, params=params)
        out += items(body.get(key))
        cursor = body.get("nextPageToken")
        if not isinstance(cursor, str) or not cursor:
            return out, True
    return out, False


def host(name: str) -> str:
    """The website an address, a Search Console site or a name is for: its host in lower
    case, without scheme, path, port or `www.`."""
    bare = re.sub(r"^(sc-domain:|[a-z]+://)", "", name.strip().lower())
    return bare.split("/")[0].split(":")[0].removeprefix("www.")


@dataclass(frozen=True)
class Found:
    """What Google shares with the account, by website host."""

    by_host: dict[str, list[str]]
    complete: bool


async def ga_sites(call: Call) -> Found:
    """GA4 property ids by their web streams' host."""
    summaries, complete = await pages(call, ADMIN, "/v1beta/accountSummaries", "accountSummaries")
    properties = [
        str(p.get("property", "")).removeprefix("properties/")
        for a in summaries
        for p in items(a.get("propertySummaries"))
    ]
    properties = [p for p in properties if PROPERTY.fullmatch(p)]
    complete = complete and len(properties) <= MOST_PROPERTIES
    out: dict[str, list[str]] = {}
    for found in properties[:MOST_PROPERTIES]:
        streams, whole = await pages(
            call, ADMIN, f"/v1beta/properties/{found}/dataStreams", "dataStreams"
        )
        complete = complete and whole
        for stream in streams:
            web = stream.get("webStreamData")
            uri = cast(dict[str, object], web).get("defaultUri") if isinstance(web, dict) else None
            if isinstance(uri, str) and uri and found not in out.setdefault(host(uri), []):
                out[host(uri)].append(found)
    return Found(out, complete)


async def gsc_entries(call: Call) -> list[dict[str, object]]:
    """Search Console's sites shared with the account (one answer, no pages)."""
    return items((await read(call, WEBMASTERS, f"{GSC}/sites")).get("siteEntry"))


async def gsc_sites(call: Call) -> Found:
    """Search Console sites by host: a domain property and address prefixes may share one."""
    out: dict[str, list[str]] = {}
    for entry in await gsc_entries(call):
        site = entry.get("siteUrl")
        if isinstance(site, str) and SITE.fullmatch(site):
            out.setdefault(host(site), []).append(site)
    return Found(out, True)


def _names(found: Found) -> str:
    listed = sorted(found.by_host)
    shown = ", ".join(listed[:20]) or "none"
    return shown + (" and more" if len(listed) > 20 or not found.complete else "")


async def site(call: Call, name: str | None, need: Literal["property", "gsc"]) -> str:
    """The GA4 property (`need` "property") or Search Console site ("gsc") to read: the
    saved one when no website is named; an id, or a Search Console site, as given; else
    the named website's, from what Google shares with the account."""
    values = await saved(call)
    if not name or not name.strip():
        usual = values.get("property" if need == "property" else "site")
        if isinstance(usual, str) and usual:
            return usual
        what = "Google Analytics property" if need == "property" else "Search Console site"
        raise ToolError(
            _host.refusal(
                f"No usual {what} is set for site statistics, so nothing was read. Name a "
                "website, or ask an admin to set the usual one.",
                agent=SITES,
            )
        )
    name = name.strip()
    if need == "property":
        if PROPERTY.fullmatch(name):
            return name
        ga = await ga_sites(call)
        if ids := ga.by_host.get(host(name)):
            usual = values.get("property")
            return usual if isinstance(usual, str) and usual in ids else ids[0]
        raise ToolError(
            f"The site statistics account can read no Google Analytics property for "
            f"{_vendor.plain(host(name), (), 120)}. Websites it reads there: {_names(ga)}."
        )
    gsc = await gsc_sites(call)
    there = gsc.by_host.get(host(name), [])
    for wanted in (name, f"sc-domain:{host(name)}"):
        if wanted in there:
            return wanted
    if len(there) == 1:
        return there[0]
    if there:
        raise ToolError(
            f"Search Console has several sites for {host(name)}: name one of {', '.join(there)}."
        )
    raise ToolError(
        f"The site statistics account can read no Search Console site for "
        f"{_vendor.plain(host(name), (), 120)}. Websites it reads there: {_names(gsc)}."
    )


def gsc_path(site_url: str, rest: str = "") -> str:
    """A Search Console site's address under `GSC`, the site as one path segment."""
    return f"{GSC}/sites/{quote(site_url, safe='')}{rest}"


__all__ = [
    "ADMIN",
    "ANALYTICS",
    "CHANGED",
    "DATA",
    "GRANT",
    "GSC",
    "MOST_PAGES",
    "MOST_PROPERTIES",
    "NAME",
    "NOT_SET_UP",
    "NO_KEY_VALUE",
    "NOT_ALLOWED",
    "NO_TOKEN",
    "REFUSED",
    "SEARCH_CONSOLE",
    "WEBMASTERS",
    "Call",
    "Found",
    "GoogleRefused",
    "ga_sites",
    "gsc_path",
    "gsc_sites",
    "host",
    "binding",
    "items",
    "read",
    "site",
]
