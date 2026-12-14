"""Dub: list the team's short links, read their analytics, and make a new one.

`dub_create` is the one write: every call waits for the person's Approve, or, in a
routine's run, for the routine's approval (`_host.begin`).
"""

from __future__ import annotations

from typing import Annotated, Final, Literal, cast

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.integrations import _host
from daimon.adapters.mcp.tools.integrations.dub import api, rules
from daimon.core.integration_registry import listed_items
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, Field, JsonValue

DUB: Final = _host.Family("dub", "Dub")
PAGE_MAX: Final = 100

Group = Literal[
    "count", "timeseries", "top_links", "countries", "cities", "regions", "continents",
    "devices", "browsers", "os", "referers", "referer_urls", "utm_sources", "utm_mediums",
    "utm_campaigns", "utm_terms", "utm_contents",
]  # fmt: skip
#: Analytics arguments Dub names otherwise; every other goes by its own name.
_ANALYTICS_NAMES: Final = {"group_by": "groupBy", "link_id": "linkId", "tag_id": "tagId"}
UNKNOWN_LINK: Final = _host.refusal(
    "Dub shows nothing for a link it doesn't know, too, so this link may not exist.",
    agent="check the link's id with dub_links before saying it had no clicks.",
)
CREATED: Final = "Made this short link. Anyone who has it is sent on to its destination."


class DubLink(BaseModel):
    id: str
    key: str | None = None
    domain: str | None = None
    short_link: str | None = None
    url: str | None = None
    utm_source: str | None = None
    utm_medium: str | None = None
    utm_campaign: str | None = None
    utm_content: str | None = None
    utm_term: str | None = None
    tags: list[str] = Field(default_factory=list)
    clicks: int | None = None
    leads: int | None = None
    sales: int | None = None


class DubLinks(_host.Answer):
    links: list[DubLink]
    page: int
    next_page: int | None = None
    """Call again with this page for more; None when this page was the last."""


class DubAnalytics(_host.Answer):
    group_by: str
    totals: dict[str, JsonValue] | None = None
    """The totals per event, when not grouped."""
    records: list[dict[str, JsonValue]] = Field(default_factory=list[dict[str, JsonValue]])
    note: str | None = None


class DubCreated(_host.Answer):
    done: str
    link: DubLink


def _text(value: object) -> str | None:
    return None if value is None else str(value)


def _count(value: object) -> int | None:
    if value is None:
        return None
    try:
        return int(float(str(value)))
    except ValueError:
        return None


def _link(raw: object, method: str = "GET") -> DubLink:
    if not isinstance(raw, dict) or not cast(dict[str, object], raw).get("id"):
        raise ToolError(api.unreadable(method))
    row = cast(dict[str, object], raw)
    tags = row.get("tags")
    names = [
        str(cast(dict[str, object], t).get("name", ""))
        for t in (cast(list[object], tags) if isinstance(tags, list) else [])
        if isinstance(t, dict)
    ]
    return DubLink(
        id=str(row["id"]),
        key=_text(row.get("key")),
        domain=_text(row.get("domain")),
        short_link=_text(row.get("shortLink")),
        url=_text(row.get("url")),
        utm_source=_text(row.get("utm_source")),
        utm_medium=_text(row.get("utm_medium")),
        utm_campaign=_text(row.get("utm_campaign")),
        utm_content=_text(row.get("utm_content")),
        utm_term=_text(row.get("utm_term")),
        tags=names,
        clicks=_count(row.get("clicks")),
        leads=_count(row.get("leads")),
        sales=_count(row.get("sales")),
    )


def _records(body: object) -> list[dict[str, JsonValue]]:
    if not isinstance(body, list) or not all(isinstance(x, dict) for x in cast(list[object], body)):
        raise ToolError(api.unreadable("GET"))
    return cast(list[dict[str, JsonValue]], body)


def register(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(annotations=_host.tool_annotations("dub_links"))
    async def dub_links(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        search: Annotated[
            str | None, Field(description="Part of a slug or destination URL.")
        ] = None,
        domain: Annotated[str | None, Field(description="Only links on this short domain.")] = None,
        tag_names: Annotated[str | None, Field(description="Only links with this tag.")] = None,
        sort_by: Literal["createdAt", "clicks", "saleAmount", "lastClicked"] | None = None,
        sort_order: Literal["asc", "desc"] | None = None,
        page: Annotated[int, Field(ge=1, description="Page number, from 1.")] = 1,
        page_size: Annotated[
            int, Field(ge=1, le=PAGE_MAX, description="Links per page, at most 100.")
        ] = PAGE_MAX,
    ) -> DubLinks:
        """List the team's Dub short links with their UTM values, tags and totals (clicks,
        leads, sales). Use it to find a link, check its UTM values, or see the best ones."""
        given = {
            "page": page, "pageSize": page_size, "search": search, "domain": domain,
            "tagNames": tag_names, "sortBy": sort_by, "sortOrder": sort_order,
        }  # fmt: skip
        use = await _host.begin(runtime, ctx, DUB, "dub_links", given)
        params = {k: v for k, v in given.items() if v is not None}
        body = await api.call(runtime, use, "GET", "/links", params=params)
        if not isinstance(body, list):
            raise ToolError(api.unreadable("GET"))
        links = [_link(x) for x in cast(list[object], body)]
        more = len(links) >= page_size
        return DubLinks(links=links, page=page, next_page=page + 1 if more else None)

    @mcp.tool(annotations=_host.tool_annotations("dub_analytics"))
    async def dub_analytics(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        event: Literal["clicks", "leads", "sales", "composite"] | None = None,
        group_by: Annotated[
            Group | None, Field(description="How to group; a total when left out.")
        ] = None,
        link_id: Annotated[str | None, Field(description="One link's id, from dub_links.")] = None,
        domain: str | None = None,
        interval: Annotated[
            str | None, Field(description="24h, 7d, 30d, 90d, 1y, mtd, qtd, ytd or all.")
        ] = None,
        start: Annotated[
            str | None, Field(description="Start date, ISO 8601; wins over interval.")
        ] = None,
        end: Annotated[
            str | None, Field(description="End date, ISO 8601; wins over interval.")
        ] = None,
        timezone: Annotated[
            str | None, Field(description="IANA time zone; UTC when left out.")
        ] = None,
        country: Annotated[str | None, Field(description="2-letter ISO country code.")] = None,
        city: str | None = None,
        device: str | None = None,
        browser: str | None = None,
        os: str | None = None,
        referer: Annotated[str | None, Field(description="The referring host name.")] = None,
        url: Annotated[str | None, Field(description="The destination URL.")] = None,
        tag_id: str | None = None,
        utm_source: str | None = None,
        utm_medium: str | None = None,
        utm_campaign: str | None = None,
        utm_term: str | None = None,
        utm_content: str | None = None,
    ) -> DubAnalytics:
        """Analytics for the team's Dub links: a total, or records grouped by time, place,
        device, browser, UTM value, referrer and more. Filter by link, domain, dates or any
        of these. Use it after dub_links to look closer at a link."""
        given = {
            "event": event, "group_by": group_by, "link_id": link_id, "domain": domain,
            "interval": interval, "start": start, "end": end, "timezone": timezone,
            "country": country, "city": city, "device": device, "browser": browser, "os": os,
            "referer": referer, "url": url, "tag_id": tag_id, "utm_source": utm_source,
            "utm_medium": utm_medium, "utm_campaign": utm_campaign, "utm_term": utm_term,
            "utm_content": utm_content,
        }  # fmt: skip
        use = await _host.begin(runtime, ctx, DUB, "dub_analytics", given)
        params = {_ANALYTICS_NAMES.get(k, k): str(v) for k, v in given.items() if v is not None}
        body = await api.call(runtime, use, "GET", "/analytics", params=params)
        grouped = group_by or "count"
        if isinstance(body, dict):
            totals = cast(dict[str, JsonValue], body)
            unknown = link_id is not None and not any(totals.values())
            note = UNKNOWN_LINK if unknown else None
            return DubAnalytics(group_by=grouped, totals=totals, note=note)
        return DubAnalytics(group_by=grouped, records=_records(body))

    @mcp.tool(
        annotations=_host.tool_annotations("dub_create"),
        description=_host.write_description(
            "Make a new Dub short link, with UTM values and tags if given: a public redirect "
            "anyone with it can follow. Each one waits for a person's approval first. There "
            "is no tool to change a link afterwards, so settle the values before making "
            "several.",
            "After an error, call dub_links with search set to the URL or slug before trying "
            "again: the link may already exist.",
        ),
    )
    async def dub_create(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        url: Annotated[str, Field(description="The destination URL to shorten.")],
        key: Annotated[
            str | None, Field(description="The slug, such as my-campaign; random when left out.")
        ] = None,
        domain: Annotated[
            str | None, Field(description="The short domain; the team's default when left out.")
        ] = None,
        tag_names: Annotated[
            str | None,
            Field(
                description=(
                    "Tag names, comma-separated. Each must already exist in Dub; dub_links "
                    "shows the tags in use."
                )
            ),
        ] = None,
        comments: Annotated[
            str | None, Field(description="A note on the link for the team.")
        ] = None,
        utm_source: str | None = None,
        utm_medium: str | None = None,
        utm_campaign: str | None = None,
        utm_term: str | None = None,
        utm_content: str | None = None,
    ) -> DubCreated:
        # The tags the card lists, each as it reads there (`listed_items`); none for none.
        tags = listed_items(tag_names, ",") or None
        given = {
            "url": url, "key": key, "domain": domain, "tag_names": tag_names,
            "comments": comments, "utm_source": utm_source, "utm_medium": utm_medium,
            "utm_campaign": utm_campaign, "utm_term": utm_term, "utm_content": utm_content,
        }  # fmt: skip
        use = await _host.begin(runtime, ctx, DUB, "dub_create", given)
        link = rules.Link(url, utm_campaign, utm_source, utm_medium, utm_content, utm_term, tags)
        try:
            rules.apply(rules.saved(use.key.values), link)
        except rules.Unreadable as exc:
            raise ToolError(
                _host.refusal(rules.UNREADABLE, agent=f"what an admin must fix: {exc}")
            ) from None
        except rules.Refused as exc:
            raise ToolError(f"No link was made: {exc}") from None
        body = {
            "url": url, "key": key, "domain": domain, "tagNames": tags, "comments": comments,
            "utm_source": utm_source, "utm_medium": utm_medium, "utm_campaign": utm_campaign,
            "utm_term": utm_term, "utm_content": utm_content,
        }  # fmt: skip
        taken = (
            f"No link was made: the short name {key} is already used on "
            f"{domain or 'the usual short domain'}. Choose another, or leave it out for a "
            "random one."
        )
        made = await api.call(
            runtime,
            use,
            "POST",
            "/links",
            # What the card shows: a value left empty is left out of both.
            body={k: v for k, v in body.items() if v is not None and v != ""},
            conflict=taken,
        )
        return DubCreated(done=CREATED, link=_link(made, "POST"))


__all__ = ["DUB", "DubAnalytics", "DubCreated", "DubLink", "DubLinks", "register"]
