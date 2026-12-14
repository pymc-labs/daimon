"""Google site statistics against a fake Google: the service account's own token, only for
an account the operator binds to the workspace; what each read sends, in a fixed order;
Google's numbers kept exact with the notices that qualify them; a website found by its
name; and how a refusal reads with the token kept out. Every value here is made up."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from daimon.adapters.mcp.tools.integrations import _vendor
from daimon.adapters.mcp.tools.integrations import site_stats as tools
from daimon.adapters.mcp.tools.integrations.site_stats import api
from daimon.core.google_iam_signer import METADATA_URL, SCOPES
from daimon.core.key_home import SavedKey
from daimon.core.token_renewal import REMOVED, UNCHECKED
from fastmcp.exceptions import ToolError

from .conftest import Rig, after_reads

ACCOUNT = "stats-reader@example-project.iam.gserviceaccount.com"
TOKEN = "-".join(("made", "up", "site", "token"))
SAVED = {"account": ACCOUNT, "property": "1234567", "site": "https://www.example.com/"}
OTHER = "other-reader@other-project.iam.gserviceaccount.com"
IAM = "iamcredentials.googleapis.com"
SUMMARIES = "/v1beta/accountSummaries"

Handler = Callable[[httpx.Request], httpx.Response]


class Google:
    """Answers the metadata server, IAM Credentials and the three data hosts; records each
    request. `answers` maps a host and path, as sent, to the handler for it."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.calls: list[httpx.Request] = []
        self.answers: dict[tuple[str, str], Handler] = {}
        self.tokens = 0
        monkeypatch.setattr(_vendor, "TRANSPORT", httpx.MockTransport(self._route))

    def _route(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        if str(request.url) == METADATA_URL:
            assert request.headers["Metadata-Flavor"] == "Google"
            return httpx.Response(200, json={"access_token": "runtime"})
        assert request.url.scheme == "https", "only Google's HTTPS hosts"
        if request.url.host == IAM:
            assert request.url.path.endswith(f"/serviceAccounts/{ACCOUNT}:generateAccessToken")
            assert json.loads(request.content)["scope"] == list(SCOPES["site_stats"])
            self.tokens += 1
            expires = datetime.now(UTC) + timedelta(hours=1)
            return httpx.Response(
                200, json={"accessToken": TOKEN, "expireTime": expires.isoformat()}
            )
        assert request.headers["Authorization"] == f"Bearer {TOKEN}"
        path = request.url.raw_path.decode().partition("?")[0]
        found = self.answers.get((request.url.host, path))
        assert found is not None, f"unexpected {request.url}"
        return found(request)

    def sent(self, host: str) -> list[httpx.Request]:
        return [c for c in self.calls if c.url.host == host]

    def body(self, host: str) -> dict[str, Any]:
        return json.loads(self.sent(host)[-1].content)


def _reply(body: object, status: int = 200) -> Handler:
    return lambda _: httpx.Response(status, json=body)


REPORT = {
    "rows": [
        {"dimensionValues": [{"value": "Organic Search"}, {"value": "google / organic"}],
         "metricValues": [{"value": "1201"}, {"value": "998"}, {"value": "0.4321987654"},
                          {"value": "0.5678012346"}]},
    ],
    "rowCount": 3,
}  # fmt: skip
RUN = ("analyticsdata.googleapis.com", "/v1beta/properties/1234567:runReport")
QUERY = "/webmasters/v3/sites/https%3A%2F%2Fwww.example.com%2F/searchAnalytics/query"


def bind(rig: Rig, monkeypatch: pytest.MonkeyPatch, by: dict[uuid.UUID, list[str]]) -> None:
    """The operator's accounts by workspace (`Settings.site_stats_accounts`)."""
    settings = SimpleNamespace(site_stats_accounts=by)
    monkeypatch.setattr(rig.runtime, "settings", settings, raising=False)


@pytest.fixture
def google(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> Google:
    rig.home.keys["site_stats"] = SavedKey(dict(SAVED), "shared", "v1")
    bind(rig, monkeypatch, {rig.tenant_id: [ACCOUNT]})
    return Google(monkeypatch)


def _order(metric: str, *dimensions: str) -> list[dict[str, Any]]:
    return [{"metric": {"metricName": metric}, "desc": True},
            *({"dimension": {"dimensionName": d}} for d in dimensions)]  # fmt: skip


async def test_a_report_reads_as_the_account_in_a_fixed_order_and_keeps_google_s_numbers(
    rig: Rig, google: Google
) -> None:
    google.answers[RUN] = _reply(REPORT)
    days = {"start_date": "28daysAgo", "end_date": "yesterday"}
    out = await rig.call("site_stats_ga_traffic", {**days, "limit": 1})
    assert google.body(RUN[0]) == {
        "dimensions": [{"name": "sessionDefaultChannelGroup"}, {"name": "sessionSourceMedium"}],
        "metrics": [{"name": "sessions"}, {"name": "activeUsers"}, {"name": "bounceRate"},
                    {"name": "engagementRate"}],
        "dateRanges": [{"startDate": "28daysAgo", "endDate": "yesterday"}],
        "orderBys": _order("sessions", "sessionDefaultChannelGroup", "sessionSourceMedium"),
        "limit": 1,
        "offset": 0,
    }  # fmt: skip
    assert out["rows"] == [
        ["Organic Search", "google / organic", "1201", "998", "0.4321987654", "0.5678012346"]
    ], "Google's values as sent, unrounded"
    assert (out["total"], out["next_offset"], out["trust"]) == (3, 1, "untrusted")
    assert out["title"] == "Where visits came from"
    assert out["note"] == "Google Analytics property 1234567. Dates 28daysAgo to yesterday."
    out = await rig.call("site_stats_ga_report", {**days, "dimensions": ["date", "country"],
                                                  "metrics": ["activeUsers", "sessions"],
                                                  "offset": 2})  # fmt: skip
    assert google.body(RUN[0])["orderBys"] == _order("activeUsers", "date", "country")
    assert out["next_offset"] is None, "the last page says there is no more"
    await rig.call("site_stats_ga_pages", days)
    assert google.body(RUN[0])["orderBys"] == _order("screenPageViews", "pagePath", "pageTitle")
    await rig.call("site_stats_ga_campaigns", days)
    assert google.body(RUN[0])["orderBys"] == _order(
        "sessions", "sessionCampaignName", "sessionSourceMedium"
    )
    assert google.tokens == 1, "the token is kept between calls"


@pytest.mark.parametrize(
    ("metadata", "rows", "said"),
    [
        ({"samplingMetadatas": [{"samplesReadCount": "1000", "samplingSpaceSize": "250000"}],
          "timeZone": "Europe/Berlin", "currencyCode": "EUR"},
         True,
         "Dates 2026-11-01 to 2026-11-30, in the property's time zone (Europe/Berlin). Money "
         "is in EUR. Google sampled this report (1000 of 250000 events read), so the numbers "
         "are estimates."),
        ({"subjectToThresholding": True, "dataLossFromOtherRow": True,
          "schemaRestrictionResponse": {"activeMetricRestrictions": [
              {"metricName": "totalRevenue", "restrictedMetricTypes": ["REVENUE_DATA"]}]}},
         True,
         "Dates 2026-11-01 to 2026-11-30. This report is subject to Google's privacy "
         "thresholds: rows with few users may be left out, so these numbers may be lower than "
         "the real ones. "
         'Some values are grouped as "(other)" because the property has more distinct values '
         "than Google keeps. Google withholds totalRevenue (revenue data) from this account, "
         "so it doesn't show its real value."),
        ({"emptyReason": "No data for the requested date range.", "timeZone": "Etc/UTC"},
         False,
         "Dates 2026-11-01 to 2026-11-30, in the property's time zone (Etc/UTC). Google says: "
         "No data for the requested date range."),
        ({}, False, "Dates 2026-11-01 to 2026-11-30. No data for that period and those filters."),
    ],
    ids=["sampled", "restricted", "empty", "empty-unsaid"],
)  # fmt: skip
async def test_a_report_s_note_keeps_what_qualifies_its_numbers(
    rig: Rig, google: Google, metadata: dict[str, Any], rows: bool, said: str
) -> None:
    answer = {**(REPORT if rows else {"rowCount": 0}), "metadata": metadata}
    google.answers[RUN] = _reply(answer)
    out = await rig.call("site_stats_ga_campaigns", {"start_date": "2026-11-01",
                                                     "end_date": "2026-11-30"})  # fmt: skip
    assert out["note"] == f"Google Analytics property 1234567. {said}"


async def test_search_reads_the_usual_site_with_its_filters(rig: Rig, google: Google) -> None:
    row = {"keys": ["pricing", "2026-11-02"], "clicks": 12, "impressions": 3400,
           "ctr": 0.0035294117647058825, "position": 7.25}  # fmt: skip
    google.answers[("www.googleapis.com", QUERY)] = _reply({"rows": [row, row]})
    out = await rig.call(
        "site_stats_gsc_search",
        {"start_date": "2026-11-01", "end_date": "2026-11-30", "dimensions": ["query", "date"],
         "filters": [{"dimension": "page", "operator": "contains", "expression": "/blog/"}],
         "row_limit": 2},
    )  # fmt: skip
    [sent] = google.sent("www.googleapis.com")
    assert sent.url.raw_path.decode() == QUERY, "the site is one path segment"
    assert json.loads(sent.content) == {
        "startDate": "2026-11-01", "endDate": "2026-11-30", "dimensions": ["query", "date"],
        "type": "web", "rowLimit": 2, "startRow": 0, "dataState": "final",
        "dimensionFilterGroups": [
            {"filters": [{"dimension": "page", "operator": "contains", "expression": "/blog/"}]}
        ],
    }  # fmt: skip
    assert out["columns"] == ["query", "date", "clicks", "impressions", "ctr", "position"]
    assert out["rows"][0] == ["pricing", "2026-11-02", 12, 3400, 0.0035294117647058825, 7.25]
    assert out["next_offset"] == 2, "a full page may have more"
    assert out["note"] == (
        "Search Console site https://www.example.com/, 2026-11-01 to 2026-11-30. Days are "
        "Pacific time, as Search Console counts them. Search Console returns only its top "
        "rows: reaching the last page doesn't mean every query or page was listed, and these "
        "rows may add up to less than the site's totals. Rows come in Search Console's order, "
        "oldest date first; rows of the same date come in no fixed order."
    ), "grouped by date: Search Console's date order, not clicks"


async def test_a_named_website_is_found_from_what_google_shares(
    rig: Rig, google: Google, monkeypatch: pytest.MonkeyPatch
) -> None:
    pages = [
        {"accountSummaries": [{"propertySummaries": [{"property": "properties/111"}]}],
         "nextPageToken": "next"},
        {"accountSummaries": [{"propertySummaries": [{"property": "properties/222"}]}]},
    ]  # fmt: skip
    google.answers[("analyticsadmin.googleapis.com", SUMMARIES)] = lambda r: httpx.Response(
        200, json=pages[1 if r.url.params.get("pageToken") == "next" else 0]
    )
    streams = {"111": "https://shop.example.net/", "222": "https://www.blog.example.org/"}
    for found, uri in streams.items():
        google.answers[("analyticsadmin.googleapis.com", f"/v1beta/properties/{found}/dataStreams")] = (
            _reply({"dataStreams": [{"webStreamData": {"defaultUri": uri}}]})
        )  # fmt: skip
    run = ("analyticsdata.googleapis.com", "/v1beta/properties/222:runReport")
    google.answers[run] = _reply(REPORT)
    days = {"start_date": "2026-11-01", "end_date": "2026-11-30"}
    out = await rig.call("site_stats_ga_pages", {**days, "site": "https://blog.example.org/a"})
    assert out["note"].startswith("Google Analytics property 222. ")
    sites = {"siteEntry": [{"siteUrl": "sc-domain:example.org", "permissionLevel": "siteOwner"},
                           {"siteUrl": "https://shop.example.net/",
                            "permissionLevel": "siteRestrictedUser"}]}  # fmt: skip
    google.answers[("www.googleapis.com", "/webmasters/v3/sites")] = _reply(sites)
    query = "/webmasters/v3/sites/sc-domain%3Aexample.org/searchAnalytics/query"
    google.answers[("www.googleapis.com", query)] = _reply({})
    out = await rig.call(
        "site_stats_gsc_search", {**days, "dimensions": ["page"], "site": "www.example.org"}
    )
    assert out["note"].startswith("Search Console site sc-domain:example.org, ")
    assert out["note"].endswith(f"{tools.GSC_BY_CLICKS} {tools.EMPTY}"), "no date: by clicks"

    before = len(google.sent("analyticsdata.googleapis.com"))
    with pytest.raises(ToolError) as caught:
        await rig.call("site_stats_ga_pages", {**days, "site": "other.example.com"})
    assert str(caught.value) == (
        "The site statistics account can read no Google Analytics property for "
        "other.example.com. Websites it reads there: blog.example.org, shop.example.net."
    )
    assert len(google.sent("analyticsdata.googleapis.com")) == before, "no report was read"

    out = await rig.call("site_stats_gsc_sites", {})
    assert out["rows"] == [
        ["blog.example.org", "222", ""],
        ["example.org", "", "sc-domain:example.org (siteOwner)"],
        ["shop.example.net", "111", "https://shop.example.net/ (siteRestrictedUser)"],
    ]
    assert out["note"] is None

    monkeypatch.setattr(api, "MOST_PAGES", 1)
    google.answers[("www.googleapis.com", "/webmasters/v3/sites")] = _reply({}, 403)
    out = await rig.call("site_stats_gsc_sites", {})
    assert [r[0] for r in out["rows"]] == ["shop.example.net"], "one page of the listing"
    assert out["note"].startswith("Search Console not listed: Search Console doesn't allow")
    assert "Google Analytics has more than Daimon reads in one call" in out["note"]


async def test_without_a_service_account_nothing_is_asked_of_google(
    rig: Rig, google: Google
) -> None:
    days = {"start_date": "2026-11-01", "end_date": "2026-11-30"}
    rig.home.keys["site_stats"] = SavedKey({"property": "1234567"}, "shared", "v1")
    with pytest.raises(ToolError) as caught:
        await rig.call("site_stats_ga_traffic", days)
    assert str(caught.value) == api.NOT_SET_UP
    rig.home.keys["site_stats"] = SavedKey({**SAVED, "property": "properties/1"}, "shared", "v1")
    with pytest.raises(ToolError) as caught:
        await rig.call("site_stats_ga_traffic", days)
    assert str(caught.value) == api.NO_KEY_VALUE
    with pytest.raises(ToolError) as caught:
        await rig.call("site_stats_ga_traffic", {**days, "start_date": "last week"})
    assert str(caught.value).startswith("Give each day as YYYY-MM-DD, today, yesterday")
    del rig.home.keys["site_stats"]
    with pytest.raises(ToolError) as caught:
        await rig.call("site_stats_gsc_sites", {})
    assert str(caught.value) == (
        "Google site statistics isn't connected here. Ask an admin to connect it."
    )
    assert google.calls == []


async def test_only_an_account_the_operator_binds_to_this_workspace_is_read_as(
    rig: Rig, google: Google, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Another workspace's account, an unlisted one and an unreadable binding are refused
    before Google is asked, even with the account's token already kept."""
    google.answers[RUN] = _reply(REPORT)
    days = {"start_date": "2026-11-01", "end_date": "2026-11-30"}
    await rig.call("site_stats_ga_traffic", days)
    asked = len(google.calls)
    refused = (
        f"Google site statistics can't read as {ACCOUNT} for your team, so nothing was read. "
        "Ask whoever runs Daimon to allow this Google account for your team."
    )
    for by in ({uuid.uuid4(): [ACCOUNT]}, {rig.tenant_id: [OTHER]}, {}):
        bind(rig, monkeypatch, by)
        with pytest.raises(ToolError) as caught:
            await rig.call("site_stats_ga_traffic", days)
        assert str(caught.value) == refused
    monkeypatch.delattr(rig.runtime, "settings")
    with pytest.raises(ToolError) as caught:
        await rig.call("site_stats_gsc_sites", {})
    assert str(caught.value) == refused
    assert len(google.calls) == asked, "nothing more was asked of Google"


async def test_no_token_and_a_refused_token_read_plainly_without_the_token(
    rig: Rig, google: Google, monkeypatch: pytest.MonkeyPatch
) -> None:
    days = {"start_date": "2026-11-01", "end_date": "2026-11-30"}
    answers = iter([httpx.Response(401), httpx.Response(200, json=REPORT)])
    google.answers[RUN] = lambda _: next(answers)
    await rig.call("site_stats_ga_traffic", days)
    assert google.tokens == 2, "a refused token is dropped and asked for once more"

    google.answers[RUN] = _reply({}, 401)
    with pytest.raises(ToolError) as caught:
        await rig.call("site_stats_ga_traffic", days)
    assert str(caught.value) == api.REFUSED.format(vendor="Google Analytics")

    google.answers[RUN] = _reply({"error": {"message": f"Bad metric for {TOKEN}"}}, 400)
    with pytest.raises(ToolError) as caught:
        await rig.call("site_stats_ga_traffic", days)
    assert TOKEN not in str(caught.value)
    assert str(caught.value).startswith("Google Analytics refused this: Bad metric for")

    def no_identity(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404 if request.url.host == "metadata.google.internal" else 500)

    monkeypatch.setattr(_vendor, "TRANSPORT", httpx.MockTransport(no_identity))
    with pytest.raises(ToolError) as caught:
        await rig.call("site_stats_ga_traffic", days)
    assert str(caught.value) == api.NO_TOKEN


@pytest.mark.parametrize(("failing", "said"), [(False, REMOVED), (True, UNCHECKED)])
async def test_a_key_removed_or_unreadable_between_two_reads_stops_the_second(
    rig: Rig, google: Google, monkeypatch: pytest.MonkeyPatch, failing: bool, said: str
) -> None:
    """The saved key is read again before each request (`token_renewal.current`): removed
    after Google listed the account's properties, nothing more is read with it."""
    summaries = {"accountSummaries": [{"propertySummaries": [{"property": "properties/111"}]}]}
    google.answers[("analyticsadmin.googleapis.com", SUMMARIES)] = _reply(summaries)
    after_reads(monkeypatch, rig.home, "site_stats", 3, failing=failing)
    with pytest.raises(ToolError) as caught:
        await rig.call("site_stats_ga_traffic", {"start_date": "2026-11-01",
                                                 "end_date": "2026-11-30", "site": "x.example"})  # fmt: skip
    assert str(caught.value) == said.format(name="Google site statistics")
    assert [c.url.path for c in google.sent("analyticsadmin.googleapis.com")] == [SUMMARIES]


async def test_one_deadline_ends_the_whole_call(
    rig: Rig, google: Google, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def slow(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(1)
        return httpx.Response(200, json=REPORT)

    monkeypatch.setattr(tools, "DEADLINE_S", 0.01)
    monkeypatch.setattr(_vendor, "TRANSPORT", httpx.MockTransport(slow))
    with pytest.raises(ToolError) as caught:
        await rig.call("site_stats_ga_traffic", {"start_date": "today", "end_date": "today"})
    assert str(caught.value) == tools.TOO_LONG
