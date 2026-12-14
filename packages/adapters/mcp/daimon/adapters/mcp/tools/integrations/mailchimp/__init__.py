"""Mailchimp: audiences, their members and segments, a member search, campaigns with one
campaign's report and body, and automations with their emails. Reads only.

Every result is a table (`_host.Table`) with Mailchimp's ids and total, paged with
`offset`, except one campaign's report (`MailchimpCampaign`).
"""

from __future__ import annotations

from typing import Annotated, Final, Literal, TypedDict, cast

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.integrations import _host
from daimon.adapters.mcp.tools.integrations._host import Table
from daimon.adapters.mcp.tools.integrations.mailchimp import api
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import Field, JsonValue

MAILCHIMP: Final = _host.Family("mailchimp", "Mailchimp")
MAX: Final = 1000
MAX_CAMPAIGNS: Final = 50

Kind = Literal["str", "int", "float", "tags"]
Column = tuple[str, str, Kind]
"""A column's name, the path to its value in Mailchimp's object, and its type."""

AUDIENCE: Final[list[Column]] = [
    ("id", "id", "str"), ("name", "name", "str"), ("date_created", "date_created", "str"),
    ("member_count", "stats.member_count", "int"),
    ("unsubscribe_count", "stats.unsubscribe_count", "int"),
    ("cleaned_count", "stats.cleaned_count", "int"), ("open_rate", "stats.open_rate", "float"),
    ("click_rate", "stats.click_rate", "float"),
]  # fmt: skip
MEMBER: Final[list[Column]] = [
    ("id", "id", "str"), ("email", "email_address", "str"), ("status", "status", "str"),
    ("avg_open_rate", "stats.avg_open_rate", "float"),
    ("avg_click_rate", "stats.avg_click_rate", "float"),
    ("last_changed", "last_changed", "str"), ("tags", "tags", "tags"),
]  # fmt: skip
FOUND: Final[list[Column]] = [
    ("match", "match", "str"),
    MEMBER[0],
    ("list_id", "list_id", "str"),
    *MEMBER[1:],
]
SEGMENT: Final[list[Column]] = [
    ("id", "id", "int"), ("name", "name", "str"), ("type", "type", "str"),
    ("member_count", "member_count", "int"), ("created_at", "created_at", "str"),
    ("updated_at", "updated_at", "str"),
]  # fmt: skip
CAMPAIGN: Final[list[Column]] = [
    ("id", "id", "str"), ("title", "settings.title", "str"),
    ("subject_line", "settings.subject_line", "str"), ("from_name", "settings.from_name", "str"),
    ("status", "status", "str"), ("type", "type", "str"), ("send_time", "send_time", "str"),
    ("emails_sent", "emails_sent", "int"), ("list_id", "recipients.list_id", "str"),
    ("list_name", "recipients.list_name", "str"),
    ("recipient_count", "recipients.recipient_count", "int"),
]  # fmt: skip
REPORT: Final[list[Column]] = [
    ("title", "campaign_title", "str"), ("subject_line", "subject_line", "str"),
    ("list_id", "list_id", "str"), ("list_name", "list_name", "str"),
    ("send_time", "send_time", "str"), ("emails_sent", "emails_sent", "int"),
    ("abuse_reports", "abuse_reports", "int"), ("unsubscribed", "unsubscribed", "int"),
    ("bounces_hard", "bounces.hard_bounces", "int"),
    ("bounces_soft", "bounces.soft_bounces", "int"),
    ("bounces_syntax_errors", "bounces.syntax_errors", "int"),
    ("opens_total", "opens.opens_total", "int"), ("opens_unique", "opens.unique_opens", "int"),
    ("open_rate", "opens.open_rate", "float"), ("last_open", "opens.last_open", "str"),
    ("clicks_total", "clicks.clicks_total", "int"),
    ("clicks_unique", "clicks.unique_clicks", "int"), ("click_rate", "clicks.click_rate", "float"),
    ("last_click", "clicks.last_click", "str"),
]  # fmt: skip
SUMMARY: Final[list[Column]] = [
    ("opens", "report_summary.opens", "int"),
    ("unique_opens", "report_summary.unique_opens", "int"),
    ("open_rate", "report_summary.open_rate", "float"),
    ("clicks", "report_summary.clicks", "int"),
]
AUTOMATION: Final[list[Column]] = [
    ("id", "id", "str"), ("title", "settings.title", "str"), ("status", "status", "str"),
    ("workflow_type", "trigger_settings.workflow_type", "str"),
    ("emails_sent", "emails_sent", "int"), ("create_time", "create_time", "str"),
    ("start_time", "start_time", "str"), ("list_id", "recipients.list_id", "str"),
    ("list_name", "recipients.list_name", "str"), *SUMMARY,
    ("subscriber_clicks", "report_summary.subscriber_clicks", "int"),
    ("click_rate", "report_summary.click_rate", "float"),
]  # fmt: skip
EMAIL: Final[list[Column]] = [
    ("id", "id", "str"), ("position", "position", "int"),
    ("subject_line", "settings.subject_line", "str"), ("status", "status", "str"),
    ("emails_sent", "emails_sent", "int"), ("send_time", "send_time", "str"), *SUMMARY,
    ("click_rate", "report_summary.click_rate", "float"),
]  # fmt: skip

LOOSE: Final = (
    "Nobody matches exactly: these are Mailchimp's loose matches, which may not be the person."
)
NO_REPORT: Final = "Mailchimp keeps a report only for a campaign that was sent."


class MailchimpCampaign(_host.Answer):
    """One campaign's report, and its body when asked for."""

    campaign_id: str
    report: dict[str, JsonValue]
    content: str | None = None
    note: str | None = None


def _value(row: object, path: str, kind: Kind) -> JsonValue:
    found: object = row
    for part in path.split("."):
        found = cast(dict[str, object], found).get(part) if isinstance(found, dict) else None
    if kind == "tags":
        tags = cast(list[object], found) if isinstance(found, list) else []
        names = (cast(dict[str, object], t).get("name") for t in tags if isinstance(t, dict))
        return [str(n) for n in names if n]
    if found is None:
        return None
    try:
        if kind == "int":
            return int(cast(float, found))
        if kind == "float":
            return float(cast(float, found))
    except (TypeError, ValueError):
        return str(found)
    return " ".join(str(found).split())


def _rows(columns: list[Column], items: object) -> list[list[JsonValue]]:
    found = cast(list[object], items) if isinstance(items, list) else []
    return [[_value(row, path, kind) for _, path, kind in columns] for row in found]


class Page(TypedDict):
    title: str
    columns: list[str]
    rows: list[list[JsonValue]]
    total: int | None
    next_offset: int | None


def _page(
    title: str, columns: list[Column], body: dict[str, object], key: str, offset: int
) -> Page:
    """A table's fields for one page of Mailchimp's list in `body[key]`."""
    rows = _rows(columns, body.get(key))
    found = body.get("total_items")
    total = found if isinstance(found, int) else None
    end = offset + len(rows)
    return {
        "title": title,
        "columns": [name for name, _, _ in columns],
        "rows": rows,
        "total": total,
        "next_offset": end if rows and total is not None and end < total else None,
    }


def _content(body: dict[str, object], form: str) -> str:
    """A campaign's body, each A/B variant labelled."""

    def parts(c: dict[str, object]) -> list[str]:
        kinds = (("plain_text", "Plain text"), ("html", "HTML"))
        return [f"{label}:\n{c[k]}" for k, label in kinds if form in (k, "both") and c.get(k)]

    variants = body.get("variate_contents")
    if isinstance(variants, list) and variants:
        return "\n\n".join(
            f"Variant {cast(dict[str, object], v).get('content_label', '')}\n"
            + ("\n\n".join(parts(cast(dict[str, object], v))) or "No content in this form.")
            for v in cast(list[object], variants)
            if isinstance(v, dict)
        )
    return "\n\n".join(parts(body)) or "This campaign has no content in this form yet."


Offset = Annotated[
    int, Field(ge=0, description="Row offset for the next page: the next_offset of a result.")
]
ListId = Annotated[str, Field(description="The audience's id: its list_id in the audience list.")]


def register(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(annotations=_host.tool_annotations("mailchimp_audiences"))
    async def mailchimp_audiences(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        count: Annotated[int, Field(ge=1, le=MAX, description="Audiences per call, 1-1000.")] = 10,
        offset: Offset = 0,
    ) -> Table:
        """Mailchimp audiences (formerly lists) with growth and engagement: member,
        unsubscribe and cleaned counts, open and click rate. For you, not to pass on: each
        row's id is the list_id the other mailchimp tools take."""
        given = {"count": count, "offset": offset}
        use = await _host.begin(runtime, ctx, MAILCHIMP, "mailchimp_audiences", given)
        body = await api.get(runtime, use, "/lists", given)
        return Table(**_page("Audiences", AUDIENCE, body, "lists", offset))

    @mcp.tool(annotations=_host.tool_annotations("mailchimp_members"))
    async def mailchimp_members(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        list_id: ListId,
        count: Annotated[int, Field(ge=1, le=MAX, description="Members per call, 1-1000.")] = 20,
        offset: Offset = 0,
        status: Annotated[
            Literal["subscribed", "unsubscribed", "cleaned", "pending"] | None,
            Field(description="Only members with this status."),
        ] = None,
        segment_id: Annotated[
            int | None, Field(description="Only this segment's members: its id in the segments.")
        ] = None,
    ) -> Table:
        """The members of one known Mailchimp audience, or of one of its segments: email,
        status, average open and click rate, last change and tags. A segment lists everyone
        in it, or only its subscribed members. For you, not to pass on: to find one person
        by email or name when the audience is unknown, use mailchimp_search; a segment's id
        comes from mailchimp_segments."""
        given = {"list_id": list_id, "count": count, "offset": offset, "status": status,
                 "segment_id": segment_id}  # fmt: skip
        use = await _host.begin(runtime, ctx, MAILCHIMP, "mailchimp_members", given)
        audience = f"/lists/{api.segment(list_id)}"
        if segment_id is None:
            params = {"count": count, "offset": offset, "status": status}
            body = await api.get(runtime, use, f"{audience}/members", params)
            return Table(**_page("Members of the audience", MEMBER, body, "members", offset))
        path = f"{audience}/segments/{api.segment(str(segment_id))}/members"
        body = await api.get(runtime, use, path, {"count": count, "offset": offset,
                                             **_segment_statuses(status)})  # fmt: skip
        return Table(**_page("Members of the segment", MEMBER, body, "members", offset))

    @mcp.tool(annotations=_host.tool_annotations("mailchimp_search"))
    async def mailchimp_search(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        query: Annotated[
            str, Field(min_length=1, description="Email address, part of one, or a name.")
        ],
        list_id: Annotated[str | None, Field(description="Search one audience only.")] = None,
    ) -> Table:
        """Find Mailchimp members by email address or name across every audience, or one:
        exact matches first, then loose ones. For you, not to pass on: to list everyone in
        a known audience, use mailchimp_members."""
        given = {"query": query, "list_id": list_id}
        use = await _host.begin(runtime, ctx, MAILCHIMP, "mailchimp_search", given)
        body = await api.get(runtime, use, "/search-members", given)
        exact = cast(dict[str, object], body.get("exact_matches") or {}).get("members")
        loose = cast(dict[str, object], body.get("full_search") or {}).get("members")
        rows: list[object] = [
            *({**cast(dict[str, object], m), "match": "exact"} for m in _items(exact)),
            *({**cast(dict[str, object], m), "match": "loose"} for m in _items(loose)),
        ]
        note = None if _items(exact) or not rows else LOOSE
        return Table(
            title=f"Members matching {' '.join(query.split())}",
            columns=[name for name, _, _ in FOUND],
            rows=_rows(FOUND, rows),
            total=len(rows),
            note=note,
        )

    @mcp.tool(annotations=_host.tool_annotations("mailchimp_segments"))
    async def mailchimp_segments(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        list_id: ListId,
        count: Annotated[int, Field(ge=1, le=MAX, description="Segments per call, 1-1000.")] = 10,
        offset: Offset = 0,
    ) -> Table:
        """The segments of a Mailchimp audience: id, name, type (saved, static, fuzzy) and
        member count. For you, not to pass on: pass a segment's id to mailchimp_members to
        list its members."""
        given = {"list_id": list_id, "count": count, "offset": offset}
        use = await _host.begin(runtime, ctx, MAILCHIMP, "mailchimp_segments", given)
        params = {"count": count, "offset": offset}
        body = await api.get(runtime, use, f"/lists/{api.segment(list_id)}/segments", params)
        return Table(**_page("Segments of the audience", SEGMENT, body, "segments", offset))

    @mcp.tool(annotations=_host.tool_annotations("mailchimp_campaigns"))
    async def mailchimp_campaigns(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        count: Annotated[
            int, Field(ge=1, le=MAX_CAMPAIGNS, description="Campaigns per call, 1-50.")
        ] = 10,
        offset: Offset = 0,
        status: Annotated[
            Literal["save", "paused", "schedule", "sending", "sent"] | None,
            Field(description="Only campaigns with this status."),
        ] = None,
        list_id: Annotated[
            str | None, Field(description="Only campaigns to this audience.")
        ] = None,
        since_send_time: Annotated[
            str | None, Field(description="Sent at or after this time, ISO 8601.")
        ] = None,
        before_send_time: Annotated[
            str | None, Field(description="Sent before this time, ISO 8601.")
        ] = None,
    ) -> Table:
        """Mailchimp campaigns: title, subject line, sender name, status, type, send time,
        emails sent, audience and recipient count, filtered by status, audience or send
        time. For you, not to pass on: for one campaign's report or body, use
        mailchimp_campaign."""
        given = {
            "count": count, "offset": offset, "status": status, "list_id": list_id,
            "since_send_time": since_send_time, "before_send_time": before_send_time,
        }  # fmt: skip
        use = await _host.begin(runtime, ctx, MAILCHIMP, "mailchimp_campaigns", given)
        body = await api.get(runtime, use, "/campaigns", given)
        return Table(**_page("Campaigns", CAMPAIGN, body, "campaigns", offset))

    @mcp.tool(annotations=_host.tool_annotations("mailchimp_campaign"))
    async def mailchimp_campaign(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        campaign_id: Annotated[str, Field(description="The campaign's id in the campaign list.")],
        include_content: Annotated[
            bool, Field(description="Also return the campaign's body, in `format`.")
        ] = False,
        format: Annotated[
            Literal["html", "plain_text", "both"],
            Field(description="The body's form: plain_text (smaller), html or both."),
        ] = "plain_text",
    ) -> MailchimpCampaign:
        """One Mailchimp campaign's report: emails sent, abuse reports, unsubscribes,
        bounces, opens and clicks; with include_content, also its body (A/B variants
        labelled). Mailchimp keeps reports only for sent campaigns."""
        given = {"campaign_id": campaign_id, "include_content": include_content,
                 "format": format}  # fmt: skip
        use = await _host.begin(runtime, ctx, MAILCHIMP, "mailchimp_campaign", given)
        report = await api.get(runtime, use, f"/reports/{api.segment(campaign_id)}")
        content = None
        if include_content:
            body = await api.get(runtime, use, f"/campaigns/{api.segment(campaign_id)}/content")
            content = _content(body, format)
        return MailchimpCampaign(
            campaign_id=campaign_id,
            report={name: _value(report, path, kind) for name, path, kind in REPORT},
            content=content,
            note=None if report.get("emails_sent") else NO_REPORT,
        )

    @mcp.tool(annotations=_host.tool_annotations("mailchimp_automations"))
    async def mailchimp_automations(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        count: Annotated[
            int, Field(ge=1, le=MAX, description="Automations per call, 1-1000.")
        ] = 10,
        offset: Offset = 0,
    ) -> Table:
        """Mailchimp automation workflows with their report summary (opens, clicks, rates).
        For you, not to pass on: for each email of one workflow, use
        mailchimp_automation_emails."""
        given = {"count": count, "offset": offset}
        use = await _host.begin(runtime, ctx, MAILCHIMP, "mailchimp_automations", given)
        body = await api.get(runtime, use, "/automations", given)
        return Table(**_page("Automations", AUTOMATION, body, "automations", offset))

    @mcp.tool(annotations=_host.tool_annotations("mailchimp_automation_emails"))
    async def mailchimp_automation_emails(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        workflow_id: Annotated[
            str, Field(description="The automation's (workflow's) id in the automation list.")
        ],
    ) -> Table:
        """Each email of one Mailchimp automation workflow in order: position, subject,
        status, emails sent, opens, clicks and rates, to find the step that does worst."""
        given = {"workflow_id": workflow_id}
        use = await _host.begin(runtime, ctx, MAILCHIMP, "mailchimp_automation_emails", given)
        body = await api.get(runtime, use, f"/automations/{api.segment(workflow_id)}/emails")
        emails = sorted(
            _items(body.get("emails")),
            key=lambda e: _order(cast(dict[str, object], e).get("position")),
        )
        title = "Emails of the automation"
        return Table(**_page(title, EMAIL, {**body, "emails": emails}, "emails", 0))


def _segment_statuses(status: str | None) -> dict[str, str]:
    """A segment's own filters: everyone in it, or (Mailchimp's default) its subscribed
    members; it can't list only another status."""
    if status is None:
        return {"include_cleaned": "true", "include_transactional": "true",
                "include_unsubscribed": "true"}  # fmt: skip
    if status == "subscribed":
        return {}
    raise ToolError(
        _host.refusal(
            f"Mailchimp lists a segment's subscribed members or everyone in it, not only its "
            f"{status} members. Nothing was looked up.",
            agent="leave the status out and read each row's status, or list the whole audience "
            "with that status.",
        )
    )


def _items(value: object) -> list[object]:
    return (
        [x for x in cast(list[object], value) if isinstance(x, dict)]
        if isinstance(value, list)
        else []
    )


def _order(value: object) -> int:
    return value if isinstance(value, int) else 0


__all__ = ["MAILCHIMP", "MailchimpCampaign", "register"]
