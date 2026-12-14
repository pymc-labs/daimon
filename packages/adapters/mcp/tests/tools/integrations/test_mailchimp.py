"""Mailchimp's reads against a fake Marketing API: the data centre the key names, what each
tool sends, the tables it returns, and how a refusal reads with the key kept out."""

from __future__ import annotations

import base64
from typing import Any

import httpx
import pytest
from daimon.adapters.mcp.tools.integrations.mailchimp import api
from daimon.core.key_home import SavedKey
from daimon.core.token_renewal import REMOVED, UNCHECKED
from fastmcp.exceptions import ToolError

from .conftest import Rig, Vendor, after_reads, fake_vendor

CORE = "0123456789abcdef0123456789abcdef"
SECRET = f"{CORE}-us7"
AUDIENCE = {
    "id": "aud1", "name": "Course list", "date_created": "2026-01-02T03:04:05+00:00",
    "stats": {"member_count": 120, "unsubscribe_count": 3, "cleaned_count": 1,
              "open_rate": 41.5, "click_rate": 4.25},
}  # fmt: skip
MEMBER = {
    "id": "m1", "email_address": "ana@example.com", "status": "subscribed",
    "stats": {"avg_open_rate": 0.5, "avg_click_rate": 0.1},
    "last_changed": "2026-02-03T00:00:00+00:00", "tags": [{"id": 1, "name": "Course"}],
    "list_id": "aud1",
}  # fmt: skip


SEGMENT_MEMBER = {**MEMBER, "id": "m2", "email_address": "ben@example.com"}
MEMBER_FILTERS = {"count", "offset", "status"}
SEGMENT_FILTERS = {"count", "offset", "include_cleaned", "include_transactional",
                   "include_unsubscribed"}  # fmt: skip


def _mailchimp(request: httpx.Request) -> httpx.Response:
    sent = base64.b64decode(request.headers["authorization"].removeprefix("Basic ")).decode()
    assert sent.endswith(f":{SECRET}")
    path = request.url.path.removeprefix("/3.0")
    if path.endswith("/members") and "/segments/" in path:
        assert set(request.url.params) <= SEGMENT_FILTERS, request.url.params
        return httpx.Response(200, json={"members": [SEGMENT_MEMBER], "total_items": 1})
    if path.endswith("/members"):
        assert set(request.url.params) <= MEMBER_FILTERS, "a filter the endpoint doesn't have"
    if path == "/lists":
        return httpx.Response(200, json={"lists": [AUDIENCE], "total_items": 3})
    if path == "/search-members":
        return httpx.Response(
            200,
            json={"exact_matches": {"members": []}, "full_search": {"members": [MEMBER]}},
        )
    if path.startswith("/reports/"):
        return httpx.Response(200, json={"campaign_title": "Spring\n news", "emails_sent": 0,
                                         "opens": {"open_rate": 0.4}})  # fmt: skip
    if path.endswith("/content"):
        return httpx.Response(
            200,
            json={"variate_contents": [
                {"content_label": "A", "plain_text": "Hello A", "html": "<p>A</p>"},
                {"content_label": "B", "html": "<p>B</p>"},
            ]},
        )  # fmt: skip
    if path.endswith("/emails"):
        emails = [{"id": "e2", "position": 2}, {"id": "e1", "position": 1}]
        return httpx.Response(200, json={"emails": emails, "total_items": 2})
    return httpx.Response(200, json={"members": [MEMBER], "total_items": 1})


@pytest.fixture
def mailchimp(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> Vendor:
    rig.home.keys["mailchimp"] = SavedKey(
        {"api_key": SECRET, "account": "Example account"}, "shared", "v1"
    )
    return fake_vendor(monkeypatch, "us7.api.mailchimp.com", _mailchimp)


async def test_audiences_page_through_the_key_s_data_centre(rig: Rig, mailchimp: Vendor) -> None:
    out = await rig.call("mailchimp_audiences", {"count": 1})
    assert mailchimp.calls[-1].url.path == "/3.0/lists"
    assert mailchimp.params() == {"count": "1", "offset": "0"}
    assert out["columns"][:3] == ["id", "name", "date_created"]
    assert out["rows"] == [
        ["aud1", "Course list", "2026-01-02T03:04:05+00:00", 120, 3, 1, 41.5, 4.25]
    ]
    assert (out["total"], out["next_offset"], out["trust"]) == (3, 1, "untrusted")
    out = await rig.call("mailchimp_audiences", {"offset": 2})
    assert out["next_offset"] is None, "the last page says there is no more"


async def test_each_read_sends_its_filters_and_keeps_ids_in_one_segment(
    rig: Rig, mailchimp: Vendor
) -> None:
    out = await rig.call("mailchimp_members", {"list_id": "a/../b", "status": "cleaned"})
    assert mailchimp.calls[-1].url.raw_path.startswith(b"/3.0/lists/a%2F..%2Fb/members?")
    assert mailchimp.params() == {"count": "20", "offset": "0", "status": "cleaned"}
    assert out["rows"][0][1:3] == ["ana@example.com", "subscribed"]
    assert out["rows"][0][-1] == ["Course"]
    await rig.call("mailchimp_segments", {"list_id": "aud1"})
    assert mailchimp.calls[-1].url.path == "/3.0/lists/aud1/segments"
    await rig.call("mailchimp_campaigns", {"status": "sent", "since_send_time": "2026-01-01"})
    assert mailchimp.params() == {"count": "10", "offset": "0", "status": "sent",
                                  "since_send_time": "2026-01-01"}  # fmt: skip
    with pytest.raises(ToolError, match="isn't a Mailchimp id"):
        await rig.call("mailchimp_segments", {"list_id": ".."})


async def test_a_segment_s_members_come_from_the_segment(rig: Rig, mailchimp: Vendor) -> None:
    out = await rig.call("mailchimp_members", {"list_id": "aud1", "segment_id": 4})
    assert mailchimp.calls[-1].url.path == "/3.0/lists/aud1/segments/4/members"
    assert mailchimp.params() == {"count": "20", "offset": "0", "include_cleaned": "true",
                                  "include_transactional": "true",
                                  "include_unsubscribed": "true"}  # fmt: skip
    assert [r[1] for r in out["rows"]] == ["ben@example.com"], "not the audience's members"
    assert out["title"] == "Members of the segment"
    await rig.call(
        "mailchimp_members", {"list_id": "aud1", "segment_id": 4, "status": "subscribed"}
    )
    assert mailchimp.params() == {"count": "20", "offset": "0"}, "the segment's default"
    before = len(mailchimp.calls)
    with pytest.raises(ToolError) as caught:
        await rig.call(
            "mailchimp_members", {"list_id": "aud1", "segment_id": 4, "status": "pending"}
        )
    assert str(caught.value).startswith(
        "Mailchimp lists a segment's subscribed members or everyone in it, not only its pending "
        "members. Nothing was looked up."
    )
    assert len(mailchimp.calls) == before


async def test_titles_name_no_id(rig: Rig, mailchimp: Vendor) -> None:
    calls: list[tuple[str, dict[str, Any]]] = [
        ("mailchimp_members", {"list_id": "aud1"}),
        ("mailchimp_members", {"list_id": "aud1", "segment_id": 4}),
        ("mailchimp_segments", {"list_id": "aud1"}),
        ("mailchimp_automation_emails", {"workflow_id": "w1"}),
    ]
    for tool, args in calls:
        title = (await rig.call(tool, args))["title"]
        assert not {"aud1", "4", "w1"} & set(title.split()), title


async def test_search_says_when_only_loose_matches_were_found(rig: Rig, mailchimp: Vendor) -> None:
    out = await rig.call("mailchimp_search", {"query": "ana", "list_id": "aud1"})
    assert mailchimp.params() == {"query": "ana", "list_id": "aud1"}
    assert out["rows"][0][:3] == ["loose", "m1", "aud1"]
    assert out["note"] is not None and out["note"].startswith("Nobody matches exactly")
    mailchimp.reply = httpx.Response(
        200, json={"exact_matches": {"members": [MEMBER]}, "full_search": {"members": []}}
    )
    out = await rig.call("mailchimp_search", {"query": "ana@example.com"})
    assert (out["rows"][0][0], out["note"]) == ("exact", None)


async def test_a_campaign_s_report_and_its_variants(rig: Rig, mailchimp: Vendor) -> None:
    out = await rig.call("mailchimp_campaign", {"campaign_id": "c1"})
    assert [c.url.path for c in mailchimp.calls] == ["/3.0/reports/c1"]
    assert out["report"]["title"] == "Spring news", "one line"
    assert out["report"]["open_rate"] == 0.4 and out["report"]["opens_total"] is None
    assert out["note"] == "Mailchimp keeps a report only for a campaign that was sent."
    assert out["content"] is None
    out = await rig.call(
        "mailchimp_campaign", {"campaign_id": "c1", "include_content": True, "format": "both"}
    )
    assert mailchimp.calls[-1].url.path == "/3.0/campaigns/c1/content"
    assert out["content"] == (
        "Variant A\nPlain text:\nHello A\n\nHTML:\n<p>A</p>\n\nVariant B\nHTML:\n<p>B</p>"
    )


@pytest.mark.parametrize(("failing", "said"), [(False, REMOVED), (True, UNCHECKED)])
async def test_a_key_removed_or_unreadable_between_two_reads_stops_the_second(
    rig: Rig, mailchimp: Vendor, monkeypatch: pytest.MonkeyPatch, failing: bool, said: str
) -> None:
    """The saved key is read again before each call (`token_renewal.current`): removed
    after the report was read, the body is never asked for with it. A key store failing at
    that read is no removal, but the key in hand isn't used either."""
    after_reads(monkeypatch, rig.home, "mailchimp", 2, failing=failing)
    args = {"campaign_id": "c1", "include_content": True}
    with pytest.raises(ToolError) as caught:
        await rig.call("mailchimp_campaign", args)
    assert str(caught.value) == said.format(name="Mailchimp")
    assert [c.url.path for c in mailchimp.calls] == ["/3.0/reports/c1"]


async def test_automation_emails_come_in_their_order(rig: Rig, mailchimp: Vendor) -> None:
    out = await rig.call("mailchimp_automation_emails", {"workflow_id": "w1"})
    assert mailchimp.calls[-1].url.path == "/3.0/automations/w1/emails"
    assert [r[0] for r in out["rows"]] == ["e1", "e2"]


async def test_refusals_read_plainly_and_never_carry_the_key(rig: Rig, mailchimp: Vendor) -> None:
    said = {"title": "Resource Not Found", "detail": f"No list for key {SECRET} or {CORE}."}
    mailchimp.reply = httpx.Response(404, json=said)
    with pytest.raises(ToolError) as caught:
        await rig.call("mailchimp_members", {"list_id": "nope"})
    text = str(caught.value)
    assert CORE not in text and SECRET not in text
    assert text.startswith("Mailchimp has nothing by that id: Resource Not Found No list for key")
    mailchimp.reply = httpx.Response(404, json={"title": "Not here", "detail": "Ask the us7 team."})
    with pytest.raises(ToolError, match="Ask the us7 team"):
        await rig.call("mailchimp_members", {"list_id": "nope"})
    assert "For you, not to pass on: get the id from mailchimp_audiences" in text
    mailchimp.reply = httpx.Response(401, json={"title": "API Key Invalid"})
    with pytest.raises(ToolError, match="Ask an admin to connect Mailchimp again"):
        await rig.call("mailchimp_audiences", {})
    mailchimp.reply = httpx.Response(200, text="<html>")
    with pytest.raises(ToolError, match="Mailchimp"):
        await rig.call("mailchimp_audiences", {})


@pytest.mark.parametrize(
    "key",
    ["nodash", f"{CORE}-", f"{CORE}-us1.evil.example", f"{CORE}-1us", "a-us1", "the-us7",
     f"{CORE[:31]}-us7", f"{CORE.upper()}-us7", f" {SECRET}", 42],
)  # fmt: skip
async def test_a_key_that_names_no_data_centre_reaches_no_host(
    rig: Rig, mailchimp: Vendor, key: object
) -> None:
    rig.home.keys["mailchimp"] = SavedKey({"api_key": key}, "shared", "v1")
    with pytest.raises(ToolError) as caught:
        await rig.call("mailchimp_audiences", {})
    assert str(caught.value) == api.NO_KEY_VALUE and mailchimp.calls == []
