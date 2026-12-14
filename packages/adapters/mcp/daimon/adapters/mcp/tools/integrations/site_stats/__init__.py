"""Google site statistics: Google Analytics 4 reports and Google Search Console's organic
search for the organization's websites, read-only, as its site statistics service account.

Six reads: a report with any GA4 dimensions and metrics, three fixed GA4 reports (traffic,
pages, campaigns), Search Console's search figures, and the websites the account can read.
Each report reads the saved usual property or site, or the one `site` names: a website, or
any GA4 property id or Search Console site the account can read (intended: the account's
reach is the operator's to grant). A report reads at most `MOST_ROWS` rows a call, paged
with `offset`: a GA4 report in a fixed order (`_order`), a Search Console one in Google's
own order, whose ties aren't fixed. Every value is Google's own, unrounded (GA4 sends each
as text, kept as text). Each report's note says what a reader needs to read the numbers:
the period and its time zone, Search Console's order, and Google's own notices (sampling,
privacy thresholds, rows grouped as "(other)", withheld metrics, currency, why a report is
empty). The website listing returns
all it collected, within `api.MOST_PROPERTIES` properties and `api.MOST_PAGES` pages.

One call has one deadline (`DEADLINE_S`) for all its requests to Google; past it, the call
ends and says so.
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from typing import Annotated, Final, Literal, TypedDict, cast

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.integrations import _host
from daimon.adapters.mcp.tools.integrations._host import Table
from daimon.adapters.mcp.tools.integrations.site_stats import api
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, ConfigDict, Field, JsonValue

SITE_STATS: Final = _host.Family("site_stats", api.NAME)
MOST_ROWS: Final = 50
MOST_NAMES: Final = 10
"""The most dimensions, or metrics, one report asks for."""
DEADLINE_S: Final = 60.0
"""Seconds one call may take for all its requests to Google."""
TOO_LONG: Final = (
    "Google took too long to answer, so the call stopped. Try again, or ask for a shorter "
    "period or fewer rows."
)
EMPTY: Final = "No data for that period and those filters."

PRESETS: Final[dict[str, tuple[tuple[str, ...], tuple[str, ...]]]] = {
    # Each is ordered by its first metric, most first, then by each dimension (`_order`).
    "traffic": (
        ("sessionDefaultChannelGroup", "sessionSourceMedium"),
        ("sessions", "activeUsers", "bounceRate", "engagementRate"),
    ),
    "pages": (
        ("pagePath", "pageTitle"),
        ("screenPageViews", "activeUsers", "userEngagementDuration"),
    ),  # most viewed first
    "campaigns": (
        ("sessionCampaignName", "sessionSourceMedium"),
        ("sessions", "activeUsers", "keyEvents", "totalRevenue"),
    ),
}
GSC_FIGURES: Final = ("clicks", "impressions", "ctr", "position")

GaDate = Annotated[
    str,
    Field(
        max_length=100,
        description="A day: YYYY-MM-DD, today, yesterday or NdaysAgo (e.g. 28daysAgo).",
    ),
]
GscDate = Annotated[str, Field(max_length=100, description="A day: YYYY-MM-DD.")]
Offset = Annotated[
    int, Field(ge=0, description="Row offset for the next page: the next_offset of a result.")
]
Rows = Annotated[int, Field(ge=1, le=MOST_ROWS, description=f"Rows per call, 1-{MOST_ROWS}.")]
Site = Annotated[
    str | None,
    Field(
        max_length=300,
        description="The website, e.g. example.com; leave out for the usual one. Any GA4 "
        "property id or Search Console site the service account can read also works.",
    ),
]
Names = Annotated[list[Annotated[str, Field(max_length=100)]], Field(max_length=MOST_NAMES)]


class SearchFilter(BaseModel):
    """One Search Console filter; every filter given must match."""

    model_config = ConfigDict(extra="forbid")

    dimension: Literal["query", "page", "country", "device", "searchAppearance"]
    operator: Literal[
        "equals", "notEquals", "contains", "notContains", "includingRegex", "excludingRegex"
    ]
    expression: str = Field(min_length=1, max_length=500, description="The value to match.")


GA_DAY: Final = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}|today|yesterday|[0-9]{1,4}daysAgo")
GSC_DAY: Final = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")


def _days(start: str, end: str, day: re.Pattern[str]) -> None:
    """Refuses a day Google wouldn't read, before anything is asked of it."""
    if not (day.fullmatch(start) and day.fullmatch(end)):
        shown = "YYYY-MM-DD" if day is GSC_DAY else "YYYY-MM-DD, today, yesterday or NdaysAgo"
        raise ToolError(f"Give each day as {shown}. Nothing was read.")


@asynccontextmanager
async def _deadline() -> AsyncIterator[None]:
    """One deadline for all of a call's requests to Google."""
    try:
        async with asyncio.timeout(DEADLINE_S):
            yield
    except TimeoutError:
        raise ToolError(TOO_LONG) from None


def _value(found: object) -> JsonValue:
    """One of Google's values as it sent it: text stays text, a number stays the number."""
    if isinstance(found, bool | int | float | str) or found is None:
        return found
    return str(found)


RESTRICTED: Final = {"COST_DATA": "cost data", "REVENUE_DATA": "revenue data"}
GSC_NOTE: Final = (
    "Days are Pacific time, as Search Console counts them. Search Console returns only its "
    "top rows: reaching the last page doesn't mean every query or page was listed, and these "
    "rows may add up to less than the site's totals."
)
GSC_BY_DATE: Final = (
    "Rows come in Search Console's order, oldest date first; rows of the same date come in "
    "no fixed order."
)
GSC_BY_CLICKS: Final = (
    "Rows come in Search Console's order, most clicks first; rows with equal clicks come in "
    "no fixed order, so paging may repeat or skip one of them."
)


def _order(dimensions: Sequence[str], metrics: Sequence[str]) -> list[dict[str, object]]:
    """A fixed order: the first metric, most first, then each dimension in turn, so equal
    counts always come back in the same order and paging neither skips nor repeats rows."""
    return [
        {"metric": {"metricName": metrics[0]}, "desc": True},
        *({"dimension": {"dimensionName": d}} for d in dimensions),
    ]


def _ga_notes(body: dict[str, object], start: str, end: str, rows: int) -> list[str]:
    """What a reader needs to read a GA4 report's numbers, from Google's own metadata."""
    found = body.get("metadata")
    meta = cast(dict[str, object], found) if isinstance(found, dict) else {}
    zone = meta.get("timeZone")
    zone = f", in the property's time zone ({zone})" if isinstance(zone, str) and zone else ""
    notes = [f"Dates {start} to {end}{zone}."]
    if isinstance(currency := meta.get("currencyCode"), str) and currency:
        notes.append(f"Money is in {currency}.")
    for sample in api.items(meta.get("samplingMetadatas")):
        read, space = sample.get("samplesReadCount"), sample.get("samplingSpaceSize")
        notes.append(
            f"Google sampled this report ({read} of {space} events read), so the numbers are "
            "estimates."
        )
    if meta.get("subjectToThresholding") is True:
        notes.append(
            "This report is subject to Google's privacy thresholds: rows with few users may "
            "be left out, so these numbers may be lower than the real ones."
        )
    if meta.get("dataLossFromOtherRow") is True:
        notes.append(
            'Some values are grouped as "(other)" because the property has more distinct '
            "values than Google keeps."
        )
    restricted = meta.get("schemaRestrictionResponse")
    limits = cast(dict[str, object], restricted) if isinstance(restricted, dict) else {}
    for metric in api.items(limits.get("activeMetricRestrictions")):
        kinds = metric.get("restrictedMetricTypes")
        kinds = cast(list[object], kinds) if isinstance(kinds, list) else []
        named = [RESTRICTED.get(str(k), str(k)) for k in kinds]
        what = f" ({', '.join(named)})" if named else ""
        notes.append(
            f"Google withholds {metric.get('metricName')}{what} from this account, so it "
            "doesn't show its real value."
        )
    if not rows:
        why = meta.get("emptyReason")
        said = " ".join(why.split())[:300] if isinstance(why, str) else ""
        notes.append(f"Google says: {said}" if said else EMPTY)
    return notes


class _Report(TypedDict):
    title: str
    columns: list[str]
    rows: list[list[JsonValue]]
    total: int | None
    next_offset: int | None
    note: str | None


async def _ga(
    call: api.Call,
    dimensions: Sequence[str],
    metrics: Sequence[str],
    start: str,
    end: str,
    limit: int,
    offset: int,
    site: str | None,
    title: str,
) -> _Report:
    """A GA4 report's table fields, from the property `site` names or the usual one."""
    if not 1 <= len(dimensions) <= MOST_NAMES or not 1 <= len(metrics) <= MOST_NAMES:
        raise ToolError(
            f"Ask for 1 to {MOST_NAMES} dimensions and 1 to {MOST_NAMES} metrics. Nothing was read."
        )
    found = await api.site(call, site, "property")
    body = await api.read(
        call,
        api.DATA,
        f"/v1beta/properties/{found}:runReport",
        body={
            "dimensions": [{"name": d} for d in dimensions],
            "metrics": [{"name": m} for m in metrics],
            "dateRanges": [{"startDate": start, "endDate": end}],
            "orderBys": _order(dimensions, metrics),
            "limit": limit,
            "offset": offset,
        },
    )
    rows = [
        [
            _value(v.get("value"))
            for v in (*api.items(r.get("dimensionValues")), *api.items(r.get("metricValues")))
        ]
        for r in api.items(body.get("rows"))[:limit]
    ]
    total = body.get("rowCount")
    total = total if isinstance(total, int) else None
    end_at = offset + len(rows)
    return {
        "title": title,
        "columns": [*dimensions, *metrics],
        "rows": rows,
        "total": total,
        "next_offset": end_at if rows and total is not None and end_at < total else None,
        "note": " ".join(
            [f"Google Analytics property {found}.", *_ga_notes(body, start, end, len(rows))]
        ),
    }


def register(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(annotations=_host.tool_annotations("site_stats_ga_report"))
    async def site_stats_ga_report(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        dimensions: Annotated[
            Names, Field(description="GA4 dimension names, e.g. date, sessionSourceMedium.")
        ],
        metrics: Annotated[
            Names, Field(description="GA4 metric names, e.g. sessions, activeUsers.")
        ],
        start_date: GaDate,
        end_date: GaDate,
        limit: Rows = MOST_ROWS,
        offset: Offset = 0,
        site: Site = None,
    ) -> Table:
        """A Google Analytics 4 report on a website with any GA4 dimensions and metrics:
        one row per combination of the dimensions, each value as Google gives it, ordered
        by the first metric, most first, then by the dimensions. The note gives the period,
        its time zone and Google's notices on the numbers. For you, not to pass on: for the
        usual questions, site_stats_ga_traffic or site_stats_ga_pages are simpler."""
        given = {"dimensions": dimensions, "metrics": metrics, "start_date": start_date,
                 "end_date": end_date, "limit": limit, "offset": offset, "site": site}  # fmt: skip
        use = await _host.begin(runtime, ctx, SITE_STATS, "site_stats_ga_report", given)
        call = api.Call(runtime, use)
        _days(start_date, end_date, GA_DAY)
        async with _deadline():
            found = await _ga(
                call,
                dimensions,
                metrics,
                start_date,
                end_date,
                limit,
                offset,
                site,
                "Google Analytics report",
            )
        return Table(**found)

    @mcp.tool(annotations=_host.tool_annotations("site_stats_ga_traffic"))
    async def site_stats_ga_traffic(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        start_date: GaDate,
        end_date: GaDate,
        limit: Rows = 25,
        offset: Offset = 0,
        site: Site = None,
    ) -> Table:
        """Where a website's visits come from, from Google Analytics: sessions, active
        users, bounce rate and engagement rate by channel and source / medium, most
        sessions first. For you, not to pass on: for campaign names with key events and
        revenue, use site_stats_ga_campaigns."""
        given = {"start_date": start_date, "end_date": end_date, "limit": limit,
                 "offset": offset, "site": site}  # fmt: skip
        use = await _host.begin(runtime, ctx, SITE_STATS, "site_stats_ga_traffic", given)
        call = api.Call(runtime, use)
        _days(start_date, end_date, GA_DAY)
        async with _deadline():
            found = await _ga(
                call,
                *PRESETS["traffic"],
                start_date,
                end_date,
                limit,
                offset,
                site,
                "Where visits came from",
            )
        return Table(**found)

    @mcp.tool(annotations=_host.tool_annotations("site_stats_ga_pages"))
    async def site_stats_ga_pages(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        start_date: GaDate,
        end_date: GaDate,
        limit: Rows = 25,
        offset: Offset = 0,
        site: Site = None,
    ) -> Table:
        """A website's most viewed pages, from Google Analytics: path, title, views, active
        users and engagement time, most views first. For you, not to pass on: for any other
        breakdown, use site_stats_ga_report."""
        given = {"start_date": start_date, "end_date": end_date, "limit": limit,
                 "offset": offset, "site": site}  # fmt: skip
        use = await _host.begin(runtime, ctx, SITE_STATS, "site_stats_ga_pages", given)
        call = api.Call(runtime, use)
        _days(start_date, end_date, GA_DAY)
        async with _deadline():
            found = await _ga(
                call,
                *PRESETS["pages"],
                start_date,
                end_date,
                limit,
                offset,
                site,
                "Most viewed pages",
            )
        return Table(**found)

    @mcp.tool(annotations=_host.tool_annotations("site_stats_ga_campaigns"))
    async def site_stats_ga_campaigns(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        start_date: GaDate,
        end_date: GaDate,
        limit: Rows = 25,
        offset: Offset = 0,
        site: Site = None,
    ) -> Table:
        """How a website's campaigns did, from Google Analytics: sessions, active users,
        key events and revenue by campaign name and source / medium, most sessions first.
        For you, not to pass on: for the mix of visits without campaigns, use
        site_stats_ga_traffic."""
        given = {"start_date": start_date, "end_date": end_date, "limit": limit,
                 "offset": offset, "site": site}  # fmt: skip
        use = await _host.begin(runtime, ctx, SITE_STATS, "site_stats_ga_campaigns", given)
        call = api.Call(runtime, use)
        _days(start_date, end_date, GA_DAY)
        async with _deadline():
            found = await _ga(
                call, *PRESETS["campaigns"], start_date, end_date, limit, offset, site,
                "Campaigns",
            )  # fmt: skip
        return Table(**found)

    @mcp.tool(annotations=_host.tool_annotations("site_stats_gsc_search"))
    async def site_stats_gsc_search(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        start_date: GscDate,
        end_date: GscDate,
        dimensions: Annotated[
            list[Literal["query", "page", "country", "device", "date", "searchAppearance"]],
            Field(max_length=5, description="What to break the figures down by, 1-5."),
        ],
        filters: Annotated[
            list[SearchFilter] | None,
            Field(max_length=10, description="Filters; every one must match."),
        ] = None,
        row_limit: Rows = MOST_ROWS,
        offset: Offset = 0,
        search_type: Literal["web", "image", "video", "news", "discover", "googleNews"] = "web",
        site: Site = None,
    ) -> Table:
        """A website's Google search results from Search Console: clicks, impressions,
        click-through rate and average position by the dimensions asked, final data only
        (it runs 2-3 days behind). Days are Pacific time, and Search Console returns only
        its top rows: oldest date first when grouped by date, else most clicks first, with
        ties in no fixed order. For you, not to pass on: it reads any Search
        Console site the service account can see; for visits on the website itself, use
        the site_stats_ga tools."""
        given = {"start_date": start_date, "end_date": end_date, "dimensions": dimensions,
                 "filters": None if filters is None else [f.model_dump() for f in filters],
                 "row_limit": row_limit, "offset": offset, "search_type": search_type,
                 "site": site}  # fmt: skip
        use = await _host.begin(runtime, ctx, SITE_STATS, "site_stats_gsc_search", given)
        call = api.Call(runtime, use)
        _days(start_date, end_date, GSC_DAY)
        if not dimensions:
            raise ToolError("Name at least one dimension to break the figures down by.")
        async with _deadline():
            found = await api.site(call, site, "gsc")
            query: dict[str, object] = {
                "startDate": start_date, "endDate": end_date, "dimensions": list(dimensions),
                "type": search_type, "rowLimit": row_limit, "startRow": offset,
                "dataState": "final",
            }  # fmt: skip
            if filters:
                query["dimensionFilterGroups"] = [{"filters": [f.model_dump() for f in filters]}]
            body = await api.read(
                call, api.WEBMASTERS, api.gsc_path(found, "/searchAnalytics/query"), body=query
            )
        rows: list[list[JsonValue]] = []
        for r in api.items(body.get("rows"))[:row_limit]:
            keys = r.get("keys")
            named = [_value(k) for k in cast(list[object], keys)] if isinstance(keys, list) else []
            rows.append([*named, *(_value(r.get(f)) for f in GSC_FIGURES)])
        end_at = offset + len(rows)
        return Table(
            title="Google search results",
            columns=[*dimensions, *GSC_FIGURES],
            rows=rows,
            # Search Console gives no total: a full page may have more after it.
            next_offset=end_at if len(rows) >= row_limit else None,
            note=" ".join(
                [
                    f"Search Console site {found}, {start_date} to {end_date}.",
                    GSC_NOTE,
                    GSC_BY_DATE if "date" in dimensions else GSC_BY_CLICKS,
                ]
                + ([] if rows else [EMPTY])
            ),
        )

    @mcp.tool(annotations=_host.tool_annotations("site_stats_gsc_sites"))
    async def site_stats_gsc_sites(ctx: Context) -> Table:  # pyright: ignore[reportUnusedFunction]
        """The websites the site statistics account can read: each one's GA4 property ids
        and Search Console sites with the account's permission on each, all of them in one
        answer (no 50-row limit; at most 50 GA4 properties and 10 pages of each Google
        list are read). Works before a usual website is set. For you, not to pass on: name
        a website, a GA4 property id or a Search Console site from here in the other
        site_stats tools' site."""
        use = await _host.begin(runtime, ctx, SITE_STATS, "site_stats_gsc_sites", {})
        call = api.Call(runtime, use)
        notes: list[str] = []
        async with _deadline():
            try:
                ga = await api.ga_sites(call)
            except api.GoogleRefused as failed:
                ga = api.Found({}, True)
                notes.append(f"Google Analytics not listed: {failed}")
            try:
                entries = await api.gsc_entries(call)
            except api.GoogleRefused as failed:
                entries = []
                notes.append(f"Search Console not listed: {failed}")
        gsc: dict[str, list[str]] = {}
        for entry in entries:
            site_url, level = entry.get("siteUrl"), entry.get("permissionLevel")
            if isinstance(site_url, str) and api.SITE.fullmatch(site_url):
                shown = f"{site_url} ({level})" if isinstance(level, str) and level else site_url
                gsc.setdefault(api.host(site_url), []).append(shown)
        if not ga.complete:
            notes.append(
                f"Google Analytics has more than Daimon reads in one call ({api.MOST_PROPERTIES} "
                f"properties, {api.MOST_PAGES} pages of a list); some websites may be missing."
            )
        rows: list[list[JsonValue]] = [
            [h, ", ".join(ga.by_host.get(h, [])), ", ".join(gsc.get(h, []))]
            for h in sorted(ga.by_host.keys() | gsc.keys())
        ]
        return Table(
            title="Websites the site statistics account reads",
            columns=["website", "ga4_properties", "search_console_sites"],
            rows=rows,
            total=len(rows),
            note=" ".join(notes) or (None if rows else "Google shares no website with it."),
        )


__all__ = ["SITE_STATS", "register"]
