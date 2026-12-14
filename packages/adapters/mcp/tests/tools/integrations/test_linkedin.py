"""LinkedIn against a fake REST API and token endpoint: what each read and write sends, the
checks that refuse before a write, the cards, a renewal saved over the copy it renewed, and a
write whose outcome is unknown never being sent again by Daimon."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any, cast
from urllib.parse import parse_qs, unquote

import httpx
import pytest
from daimon.adapters.mcp.tools.integrations import _host, _vendor
from daimon.adapters.mcp.tools.integrations.linkedin import UNCONFIRMED, auth, little, shown
from daimon.adapters.mcp.tools.integrations.linkedin.api import CHECK
from daimon.core import token_renewal
from daimon.core.confirmation import TOO_LONG_FOR_CARD, CardRefusal, integration_card
from daimon.core.key_home import SavedKey
from daimon.testing.integration_cards import MULTI_LINE, MULTI_LINE_SHOWN
from fastmcp.exceptions import ToolError

from .conftest import Rig, after_reads

TOKEN, NEW = "AQV-access-0123456789", "AQV-renewed-9876543210"
GRANT = {"client_id": "cid0123", "client_secret": "csecret-0123", "refresh_token": "AQX-refresh-0123456789"}  # fmt: skip
ORG = "urn:li:organization:42"
COMPANY = "Example Co"
POST: dict[str, Any] = {
    "id": "urn:li:share:11", "author": ORG, "visibility": "PUBLIC",
    "lifecycleState": "PUBLISHED", "createdAt": 1767225600000,
    "lastModifiedAt": 1767229200000, "commentary": "Hello from @[Ana](urn:li:person:7) \\(us\\)",
}  # fmt: skip
SAID = "Hello from Ana (us)"
GONE = {"error": "invalid_request",
        "error_description": "The provided authorization grant or refresh token is invalid, "
                             "expired or revoked"}  # fmt: skip


class LinkedIn:
    """The REST API and the token endpoint. `replies` answers a (method, path) instead of
    the default; `token` answers the token endpoint."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.calls: list[httpx.Request] = []
        self.token_calls: list[httpx.Request] = []
        self.good = {TOKEN}
        self.replies: dict[tuple[str, str], httpx.Response | Exception] = {}
        self.listing: dict[str, Any] = {"elements": [POST], "paging": {"links": []}}
        self.token: httpx.Response | None = None
        self.gate: asyncio.Event | None = None
        monkeypatch.setattr(_vendor, "TRANSPORT", httpx.MockTransport(self._route))

    async def _route(self, request: httpx.Request) -> httpx.Response:
        if request.url.host == "www.linkedin.com":
            return await self._token(request)
        assert request.url.host == "api.linkedin.com", f"a call to {request.url.host}"
        self.calls.append(request)
        return self._api(request)

    def _api(self, request: httpx.Request) -> httpx.Response:
        assert request.headers["linkedin-version"] == "202611"
        assert request.headers["x-restli-protocol-version"] == "2.0.0"
        if request.headers["authorization"].removeprefix("Bearer ") not in self.good:
            return httpx.Response(401, json={"message": "Expired token"})
        path = request.url.path
        if (found := self.replies.get((request.method, path))) is not None:
            if isinstance(found, Exception):
                raise found
            return found
        if path == "/rest/organizationsLookup":
            return httpx.Response(200, json={"results": {"42": {"localizedName": COMPANY}}})
        if path == "/rest/posts" and request.method == "GET":
            return httpx.Response(200, json=self.listing)
        if path == "/rest/posts":
            return httpx.Response(201, headers={"x-restli-id": "urn:li:share:99"})
        if path.startswith("/rest/posts/") and request.method == "GET":
            return httpx.Response(200, json=POST)
        if path.startswith("/rest/posts/"):
            return httpx.Response(204)
        return httpx.Response(200, json={"elements": [], "paging": {"links": []}})

    async def _token(self, request: httpx.Request) -> httpx.Response:
        assert (request.method, request.url.path) == ("POST", "/oauth/v2/accessToken")
        self.token_calls.append(request)
        if self.gate is not None:  # both renewals in flight before either answers
            if len(self.token_calls) == 2:
                self.gate.set()
            await asyncio.wait_for(self.gate.wait(), 1)
        if self.token is not None:
            return self.token
        fresh = f"{NEW}-{len(self.token_calls)}"
        self.good.add(fresh)
        return httpx.Response(200, json={"access_token": fresh, "expires_in": 3600})

    def sent(self, method: str) -> list[httpx.Request]:
        return [c for c in self.calls if c.method == method]


@pytest.fixture
def linkedin(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> LinkedIn:
    rig.home.keys["linkedin"] = SavedKey(
        {"organization": "42", "access_token": TOKEN}, "shared", "v1"
    )
    return LinkedIn(monkeypatch)


def _url(request: httpx.Request) -> str:
    return unquote(str(request.url))


def _granted(rig: Rig, **values: Any) -> SavedKey:
    saved = SavedKey({"organization": "42", **GRANT, **values}, "shared", "v1")
    rig.home.keys["linkedin"] = saved
    return saved


UPDATE = {"post_urn": "urn:li:ugcPost:5", "page_name": COMPANY, "current_text": SAID,
          "commentary": "New *text* #news"}  # fmt: skip
DELETE = {"post_urn": "urn:li:share:5", "page_name": "example  co", "current_text": SAID}


def test_post_text_reads_as_written_and_is_sent_escaped() -> None:
    assert shown(POST["commentary"]) == SAID, "a mention shows its name, never its id"
    assert shown("{hashtag|\\#|spring} \\* a") == "#spring * a"
    plain = "Spring (2026) *new* a_b @team #news # x \\"
    assert little(plain) == "Spring \\(2026\\) \\*new\\* a\\_b \\@team #news \\# x \\\\"
    assert shown(little(plain)) == plain


async def test_posts_name_the_page_and_page_by_linkedin_s_link(
    rig: Rig, linkedin: LinkedIn
) -> None:
    linkedin.listing = {"elements": [POST], "paging": {"start": 0, "count": 2, "links": [
        {"rel": "next", "type": "application/json",
         "href": "/rest/posts?author=x&count=2&q=author&start=2"}]}}  # fmt: skip
    out = await rig.call("linkedin_posts", {"count": 2})
    lookup, finder = linkedin.calls
    assert _url(lookup) == "https://api.linkedin.com/rest/organizationsLookup?ids=List(42)"
    assert _url(finder) == (
        f"https://api.linkedin.com/rest/posts?q=author&author={ORG}&count=2&start=0"
        "&sortBy=LAST_MODIFIED"
    )
    assert finder.headers["x-restli-method"] == "FINDER"
    assert out["title"] == f"Posts on the {COMPANY} LinkedIn page, last changed first"
    assert out["rows"] == [
        ["urn:li:share:11", "PUBLIC", "PUBLISHED", False, "2026-01-01 00:00",
         "2026-01-01 01:00", SAID]
    ]  # fmt: skip
    assert (out["next_offset"], out["note"], out["trust"]) == (2, None, "untrusted"), (
        "one post of two asked, and LinkedIn's link says the next page starts at 2"
    )
    linkedin.listing = {"elements": [POST] * 2, "paging": {"links": []}}
    out = await rig.call("linkedin_posts", {"count": 2})
    assert (out["next_offset"], out["note"]) == (None, None), "no next link: the last page"
    linkedin.listing = {"elements": [POST]}
    out = await rig.call("linkedin_posts", {})
    assert out["next_offset"] is None and "may be incomplete" in out["note"]
    linkedin.listing = {"elements": [{**POST, "createdAt": "x"}], "paging": {"links": []}}
    with pytest.raises(ToolError, match="couldn't read"):
        await rig.call("linkedin_posts", {})


COUNTS = {"clickCount": 3, "likeCount": 0, "commentCount": 0, "impressionCount": 0,
          "shareCount": 0}  # fmt: skip


async def test_stats_send_linkedin_s_own_parameters(rig: Rig, linkedin: LinkedIn) -> None:
    stats = {"share": "urn:li:share:1", "totalShareStatistics": COUNTS}
    linkedin.replies[("GET", "/rest/organizationalEntityShareStatistics")] = httpx.Response(
        200, json={"elements": [stats], "paging": {"links": []}}
    )
    args = {"stat_type": "shares", "share_urns": ["urn:li:share:1", "urn:li:ugcPost:2"]}
    out = await rig.call("linkedin_stats", args)
    assert str(linkedin.calls[-1].url) == (
        "https://api.linkedin.com/rest/organizationalEntityShareStatistics?q=organizationalEntity"
        "&organizationalEntity=urn%3Ali%3Aorganization%3A42&shares=List(urn%3Ali%3Ashare%3A1)"
        "&ugcPosts[0]=urn:li:ugcPost:2"
    )
    assert out["rows"] == [
        ["urn:li:share:1", "", "", 3, 0, 0, 0, 0, None],
        ["urn:li:ugcPost:2", "", "", 0, 0, 0, 0, 0, 0],
    ], "a named post LinkedIn leaves out had nothing to count; unique views not sent stay empty"
    gains = {"timeRange": {"start": 1767225600000, "end": 1767312000000},
             "followerGains": {"organicFollowerGain": 5, "paidFollowerGain": 0}}  # fmt: skip
    linkedin.replies[("GET", "/rest/organizationalEntityFollowerStatistics")] = httpx.Response(
        200, json={"elements": [gains] * 91, "paging": {"links": []}}
    )
    dated = {"start_date": "2026-01-01", "end_date": "2026-01-31", "granularity": "WEEK"}
    out = await rig.call("linkedin_stats", {"stat_type": "followers", **dated})
    assert str(linkedin.calls[-1].url).endswith(
        "&timeIntervals=(timeRange:(start:1767225600000,end:1769904000000),"
        "timeGranularityType:WEEK)"
    )
    assert out["columns"] == ["start", "end", "organic_gain", "paid_gain"]
    assert out["rows"][0] == ["2026-01-01 00:00", "2026-01-02 00:00", 5, 0]
    assert len(out["rows"]) == 90 and out["note"].endswith("this list is incomplete.")
    linkedin.replies[("GET", "/rest/networkSizes/urn:li:organization:42")] = httpx.Response(
        200, json={"firstDegreeSize": 1200}
    )
    out = await rig.call("linkedin_stats", {"stat_type": "followers"})
    assert linkedin.calls[-1].url.raw_path == (
        b"/rest/networkSizes/urn%3Ali%3Aorganization%3A42?edgeType=COMPANY_FOLLOWED_BY_MEMBER"
    )
    assert (out["columns"], out["rows"]) == (["followers"], [[1200]])
    views = {"totalPageStatistics": {"views": {"allPageViews": {"pageViews": 8}}}}
    linkedin.replies[("GET", "/rest/organizationPageStatistics")] = httpx.Response(
        200, json={"elements": [views], "paging": {"links": [{"rel": "next", "href": "?start=10"}]}}
    )
    out = await rig.call("linkedin_stats", {"stat_type": "page_views"})
    assert "/rest/organizationPageStatistics?q=organization&organization=" in _url(
        linkedin.calls[-1]
    )
    assert out["rows"] == [["", "", 8]], "totals over all time have no dates"
    assert out["note"].endswith("incomplete."), "LinkedIn's next link means more were left"


DAY = {"start": 1767225600000, "end": 1767312000000}


@pytest.mark.parametrize(
    ("stat_type", "element"),
    [
        ("shares", {"timeRange": DAY}),
        ("shares", {"timeRange": DAY, "totalShareStatistics": {**COUNTS, "clickCount": None}}),
        ("shares", {"totalShareStatistics": COUNTS}),
        ("followers", {"timeRange": DAY, "followerGains": {"organicFollowerGain": 5}}),
        ("followers", {"timeRange": DAY, "gains": {"organic": 5, "paid": 0}}),
        ("page_views", {"timeRange": DAY, "totalPageStatistics": {"views": {}}}),
        ("page_views", {"timeRange": DAY, "totalPageStatistics": {"views": {
            "allPageViews": {"pageViews": "8"}}}}),
    ],
    ids=["no-counts", "a-count-missing", "no-dates", "a-gain-missing", "renamed",
         "no-page-views", "views-as-text"],
)  # fmt: skip
async def test_stats_in_a_shape_linkedin_doesn_t_document_are_refused_not_read_as_zero(
    rig: Rig, linkedin: LinkedIn, stat_type: str, element: dict[str, Any]
) -> None:
    for endpoint in (
        "organizationalEntityShareStatistics",
        "organizationalEntityFollowerStatistics",
        "organizationPageStatistics",
    ):
        linkedin.replies[("GET", f"/rest/{endpoint}")] = httpx.Response(
            200, json={"elements": [element], "paging": {"links": []}}
        )  # fmt: skip
    dated = {"start_date": "2026-01-01", "end_date": "2026-01-01"}
    with pytest.raises(ToolError) as caught:
        await rig.call("linkedin_stats", {"stat_type": stat_type, **dated})
    assert (
        str(caught.value) == "LinkedIn sent an answer Daimon couldn't read. Try again in a minute."
    )


@pytest.mark.parametrize(
    ("args", "says"),
    [
        ({"stat_type": "followers", "share_urns": ["urn:li:share:1"]}, "only for post statistics"),
        ({"stat_type": "shares", "share_urns": ["urn:li:share:1)"]}, "isn't a LinkedIn post"),
        ({"stat_type": "shares", "start_date": "2026-01-01"}, "Give both"),
        ({"stat_type": "shares", "start_date": "2026-02-01", "end_date": "2026-01-01"}, "Swap"),
        ({"stat_type": "shares", "start_date": "2025-01-01", "end_date": "2026-01-02"}, "367 days"),
        (
            {
                "stat_type": "shares",
                "share_urns": ["urn:li:share:1"],
                "start_date": "2026-01-01",
                "end_date": "2026-01-02",
            },
            "only as totals",
        ),  # fmt: skip
        (
            {
                "stat_type": "page_views",
                "start_date": "2026-01-01",
                "end_date": "2026-01-02",
                "granularity": "WEEK",
            },
            "Weeks work only",
        ),  # fmt: skip
    ],
)
async def test_stats_refuse_what_linkedin_can_t_answer_first(
    rig: Rig, linkedin: LinkedIn, args: dict[str, Any], says: str
) -> None:
    with pytest.raises(ToolError, match=says):
        await rig.call("linkedin_stats", args)
    assert linkedin.calls == []


def test_each_card_shows_everything_sent_and_details_show_it_whole() -> None:
    long = "Spring " + "word " * 400
    made = integration_card("linkedin_create", {
        "page_name": COMPANY, "commentary": long, "visibility": "LOGGED_IN",
        "article_url": "https://www.example.com/" + "a" * 300, "article_title": "Spring",
        "article_description": "All about " + "b" * 300})  # fmt: skip
    assert made is not None and [f.split(":")[0] for f in made.details] == [
        "Posted as", "Post", "Who can see it", "Link", "Link title", "Link description"
    ], "every value sent to LinkedIn is a fact"  # fmt: skip
    assert made.details[1] == f"Post: {long}", "Details show the post whole, as written"
    assert made.details[3].endswith("a" * 300) and made.details[5].endswith("b" * 300)
    assert len(made.facts[1]) < 820 and "…" in made.facts[1], "the card's face is clipped"
    assert made.facts[2] == "Who can see it: Anyone signed in to LinkedIn"
    assert "can't be undone" not in made.consequence
    changed = integration_card("linkedin_update", UPDATE)
    assert changed is not None and changed.details == changed.facts == (
        f"Posted as: {COMPANY}",
        "The post on LinkedIn: https://www.linkedin.com/feed/update/urn:li:ugcPost:5/",
        f"Text now: {SAID}",
        "New text: New *text* #news",
    ), "a change names the post by its own link, so two posts of one text differ"
    gone = integration_card("linkedin_delete", {**DELETE, "current_text": "x" * 2000})
    assert gone is not None and gone.title == "Delete a company post from LinkedIn?"
    assert gone.consequence.endswith("This can't be undone.")
    assert gone.facts[1].endswith("/feed/update/urn:li:share:5/")
    assert len(gone.facts[2]) < 820 and gone.details[2] == "Post: " + "x" * 2000
    several = integration_card(*MULTI_LINE)
    assert several is not None and several.details[1] == "\n".join(MULTI_LINE_SHOWN), (
        "a post of several lines keeps its paragraphs, each line marked under the label"
    )
    assert several.facts[1] == several.details[1], "a short post shows whole on the face too"


@pytest.mark.parametrize(
    ("tool", "args"),
    [
        ("linkedin_create", {"page_name": COMPANY, "commentary": "x" * 2995}),
        ("linkedin_update", {**UPDATE, "current_text": "x" * 1800, "commentary": "y" * 1800}),
        ("linkedin_create", {"page_name": COMPANY, "commentary": "*" * 1900}),
        ("linkedin_create", {"page_name": COMPANY, "commentary": "\U0001f600" * 2990}),
    ],
    ids=["one-fact-past-a-block", "two-texts-past-a-card", "markdown-doubles", "wide-bytes"],
)
def test_a_card_that_can_t_show_everything_whole_is_refused(
    tool: str, args: dict[str, Any]
) -> None:
    with pytest.raises(CardRefusal) as caught:
        integration_card(tool, args)
    assert str(caught.value) == TOO_LONG_FOR_CARD


async def test_create_checks_the_page_then_publishes_what_the_card_showed(
    rig: Rig, linkedin: LinkedIn
) -> None:
    args = {"page_name": COMPANY, "commentary": "Our spring course (new)",
            "visibility": "LOGGED_IN", "article_url": "https://www.example.com/a",
            "article_title": "Spring"}  # fmt: skip
    out = await rig.call("linkedin_create", args)
    assert rig.gaps == ["linkedin_create"], "the person's press was the proof"
    lookup, recent, made = linkedin.calls
    assert "/organizationsLookup" in str(lookup.url)
    assert parse_qs(recent.url.query.decode())["sortBy"] == ["CREATED"]
    assert json.loads(made.content) == {
        "author": ORG, "commentary": "Our spring course \\(new\\)", "visibility": "LOGGED_IN",
        "distribution": {"feedDistribution": "MAIN_FEED", "targetEntities": [],
                         "thirdPartyDistributionChannels": []},
        "lifecycleState": "PUBLISHED", "isReshareDisabledByAuthor": False,
        "content": {"article": {"source": "https://www.example.com/a", "title": "Spring"}},
    }  # fmt: skip
    assert out["post_urn"] == "urn:li:share:99"
    linkedin.replies[("POST", "/rest/posts")] = httpx.Response(201)
    out = await rig.call("linkedin_create", {"page_name": COMPANY, "commentary": "x"})
    assert (out["done"], out["post_urn"]) == (UNCONFIRMED, None)


async def test_a_post_already_on_the_page_is_not_sent_again(rig: Rig, linkedin: LinkedIn) -> None:
    with pytest.raises(ToolError) as caught:
        await rig.call("linkedin_create", {"page_name": COMPANY, "commentary": f" {SAID}\n"})
    assert str(caught.value).startswith(
        "The company page already has a recent post with this text, so nothing was posted."
    )
    assert linkedin.sent("POST") == []


@pytest.mark.parametrize(
    ("tool", "args", "says"),
    [
        ("linkedin_create", {"commentary": "x" * 3001}, "too long for an approval card"),
        ("linkedin_create", {"commentary": "  "}, "needs text"),
        ("linkedin_create", {"commentary": "x", "article_url": "javascript:x"}, "web address"),
        ("linkedin_create", {"commentary": "x", "article_title": "t"}, "needs the link"),
        (
            "linkedin_create",
            {"commentary": "x", "article_url": "https://e.com", "article_title": "t" * 400},
            "takes 399",
        ),  # fmt: skip
        ("linkedin_update", {**UPDATE, "post_urn": "urn:li:share:1/../x"}, "isn't a"),
        ("linkedin_delete", {**DELETE, "post_urn": "urn:li:activity:1"}, "isn't a"),
    ],
)
async def test_a_write_linkedin_would_refuse_is_refused_first(
    rig: Rig, linkedin: LinkedIn, tool: str, args: dict[str, Any], says: str
) -> None:
    with pytest.raises(ToolError, match=says):
        await rig.call(tool, {"page_name": COMPANY, **args})
    assert linkedin.calls == []


async def test_update_and_delete_check_the_page_and_the_post_then_act(
    rig: Rig, linkedin: LinkedIn
) -> None:
    out = await rig.call("linkedin_update", UPDATE)
    _, read, changed = linkedin.calls
    assert read.url.raw_path == b"/rest/posts/urn%3Ali%3AugcPost%3A5" and read.method == "GET"
    assert changed.url.raw_path == read.url.raw_path and changed.method == "POST"
    assert changed.headers["x-restli-method"] == "PARTIAL_UPDATE"
    assert json.loads(changed.content) == {
        "patch": {"$set": {"commentary": "New \\*text\\* #news"}}
    }
    assert out["post_urn"] == "urn:li:ugcPost:5"
    await rig.call("linkedin_delete", DELETE)
    gone = linkedin.calls[-1]
    assert (gone.method, gone.headers["x-restli-method"]) == ("DELETE", "DELETE")
    assert rig.gaps == ["linkedin_update", "linkedin_delete"]


@pytest.mark.parametrize(
    ("change", "says"),
    [
        ({"page_name": "Other Co"}, "named a different company page"),
        ({"current_text": "Hello"}, "The post's text isn't what the request showed"),
        # Only the spacing or the paragraph breaks differ from the text the card showed.
        ({"current_text": "Hello from  Ana (us)"}, "The post's text isn't what the request showed"),
        ({"current_text": "Hello from\nAna (us)"}, "The post's text isn't what the request showed"),
        ({"current_text": f"{SAID}\n"}, "The post's text isn't what the request showed"),
        ({"post": {**POST, "author": "urn:li:organization:7"}}, "isn't the company page's own"),
    ],
    ids=[
        "other-page",
        "text-changed",
        "spaces-changed",
        "break-changed",
        "end-changed",
        "not-the-page-s",
    ],
)
async def test_a_change_to_what_the_card_showed_changes_nothing(
    rig: Rig, linkedin: LinkedIn, change: dict[str, Any], says: str
) -> None:
    if "post" in change:
        post = change.pop("post")
        for urn in ("urn:li:share:5", "urn:li:ugcPost:5"):
            linkedin.replies[("GET", f"/rest/posts/{urn}")] = httpx.Response(200, json=post)
    for tool, args in (("linkedin_delete", DELETE), ("linkedin_update", UPDATE)):
        with pytest.raises(ToolError) as caught:
            await rig.call(tool, {**args, **change})
        person, _, agent = str(caught.value).partition(_host.FOR_AGENT)
        assert says in person and "nothing was done" in person, person
        assert "linkedin_" not in person and agent, "a tool is named only to the agent"
        assert COMPANY in agent or not change.get("page_name"), "the agent hears the right page"
    assert linkedin.sent("DELETE") == [] and linkedin.sent("POST") == []


async def test_a_write_with_no_clear_answer_is_never_sent_again(
    rig: Rig, linkedin: LinkedIn
) -> None:
    unsure = ", so Daimon can't tell whether it was done. For you, not to pass on: " + CHECK
    for tool, args, key in (
        ("linkedin_delete", DELETE, ("DELETE", "/rest/posts/urn:li:share:5")),
        ("linkedin_create", {"page_name": COMPANY, "commentary": "New"}, ("POST", "/rest/posts")),
    ):
        for reply, says in (
            (httpx.ReadTimeout("slow"), "LinkedIn took too long to answer" + unsure),
            (httpx.Response(502, text="<html>"), "LinkedIn had a problem" + unsure),
        ):
            linkedin.replies[key] = reply
            before = len(linkedin.sent(key[0]))
            with pytest.raises(ToolError) as caught:
                await rig.call(tool, args)
            assert str(caught.value) == says
            assert len(linkedin.sent(key[0])) == before + 1, "sent once, never again"
    linkedin.replies[("DELETE", "/rest/posts/urn:li:share:5")] = httpx.Response(429)
    with pytest.raises(ToolError) as caught:
        await rig.call("linkedin_delete", DELETE)
    assert str(caught.value) == (
        "LinkedIn is limiting calls right now. Nothing was changed. Try again in a few minutes."
    )


@pytest.mark.parametrize(
    ("tool", "args", "key", "reply"),
    [
        ("linkedin_update", UPDATE, ("POST", "/rest/posts/urn:li:ugcPost:5"),
         httpx.Response(302, headers={"location": "https://www.example.com/"})),
        ("linkedin_delete", DELETE, ("DELETE", "/rest/posts/urn:li:share:5"),
         httpx.Response(302, headers={"location": "https://www.example.com/"})),
        ("linkedin_create", {"page_name": COMPANY, "commentary": "New"}, ("POST", "/rest/posts"),
         httpx.Response(200)),
    ],
    ids=["change-redirected", "delete-redirected", "create-200-no-body"],
)  # fmt: skip
async def test_an_answer_linkedin_doesn_t_document_is_not_read_as_done(
    rig: Rig, linkedin: LinkedIn, tool: str, args: dict[str, Any], key: tuple[str, str],
    reply: httpx.Response,
) -> None:  # fmt: skip
    linkedin.replies[key] = reply
    with pytest.raises(ToolError) as caught:
        await rig.call(tool, args)
    assert str(caught.value) == (
        "LinkedIn sent an answer Daimon couldn't read, so Daimon can't tell whether it was "
        f"done. For you, not to pass on: {CHECK}"
    )
    assert len(linkedin.sent(key[0])) == 1, "sent once, never again"


async def test_a_refused_token_is_renewed_saved_then_used(rig: Rig, linkedin: LinkedIn) -> None:
    _granted(rig, access_token="AQV-old-token-0123456789")
    await rig.call("linkedin_posts", {})
    assert [c.headers["authorization"] for c in linkedin.calls] == [
        "Bearer AQV-old-token-0123456789", f"Bearer {NEW}-1", f"Bearer {NEW}-1"
    ]  # fmt: skip
    form = parse_qs(linkedin.token_calls[-1].content.decode())
    assert form == {"grant_type": ["refresh_token"], **{k: [v] for k, v in GRANT.items()}}
    now = rig.home.keys["linkedin"]
    assert isinstance(now, SavedKey) and now.values["access_token"] == f"{NEW}-1"
    assert now.values["refresh_token"] == GRANT["refresh_token"], "the old one is kept"
    assert rig.home.replaced == ["linkedin"]
    await rig.call("linkedin_posts", {})
    assert len(linkedin.token_calls) == 1, "the saved token is used until it is due"


@pytest.mark.parametrize(
    "refresh",
    [GRANT["refresh_token"], "AQX-rotated-9876543210", None],
    ids=["same-refresh-token", "rotated", "none"],
)
async def test_a_renewal_keeps_the_refresh_token_linkedin_gives_back(
    rig: Rig, linkedin: LinkedIn, refresh: str | None
) -> None:
    _granted(rig, access_token=TOKEN, expires_at=int(time.time()) - 10)
    linkedin.good.add(NEW)
    answer = {"access_token": NEW, "expires_in": 3600}
    linkedin.token = httpx.Response(200, json={**answer, **({"refresh_token": refresh} if refresh else {})})  # fmt: skip
    await rig.call("linkedin_posts", {})
    now = rig.home.keys["linkedin"]
    assert isinstance(now, SavedKey) and now.values["access_token"] == NEW
    assert now.values["refresh_token"] == (refresh or GRANT["refresh_token"])
    assert {c.headers["authorization"] for c in linkedin.calls} == {f"Bearer {NEW}"}


async def test_two_calls_renewing_at_once_save_one_token_and_both_use_it(
    rig: Rig, linkedin: LinkedIn
) -> None:
    """Both renewals are in flight before either answers (`gate`); each call runs on its
    own database session. One write wins; the other reads the winner's copy and uses it."""
    _granted(rig, access_token=TOKEN, expires_at=int(time.time()) - 10)
    linkedin.gate = asyncio.Event()
    await asyncio.gather(*(rig.call("linkedin_posts", {}) for _ in range(2)))
    assert len(linkedin.token_calls) == 2 and rig.home.replaced == ["linkedin"]
    now = rig.home.keys["linkedin"]
    assert isinstance(now, SavedKey)
    used = {c.headers["authorization"] for c in linkedin.calls}
    assert used == {f"Bearer {now.values['access_token']}"}, "both used the saved one"


@pytest.mark.parametrize(
    ("answer", "says"),
    [
        (httpx.Response(400, json=GONE), auth.RENEW),
        (httpx.Response(400, json={"error": "invalid_grant"}), auth.RENEW),
        (
            httpx.Response(
                400,
                json={
                    "error": "invalid_request",
                    "error_description": 'A required parameter "x" is missing',
                },
            ),
            'LinkedIn refused this: A required parameter "x" is missing.',
        ),  # fmt: skip
        (httpx.Response(503), "LinkedIn had a problem. Try again in a minute."),
        (httpx.Response(429), "LinkedIn is limiting calls right now. Try again in a few minutes."),
    ],
    ids=["grant-gone", "invalid-grant", "other-400", "server", "limited"],
)
async def test_a_failed_renewal_keeps_the_old_token_and_says_connect_again_only_when_gone(
    rig: Rig, linkedin: LinkedIn, answer: httpx.Response, says: str
) -> None:
    expired = _granted(rig, access_token=TOKEN, expires_at=int(time.time()) - 10)
    linkedin.token = answer
    with pytest.raises(ToolError) as caught:
        await rig.call("linkedin_posts", {})
    assert str(caught.value).startswith(says), str(caught.value)
    assert ("connect LinkedIn again" in str(caught.value)) is (says == auth.RENEW)
    assert rig.home.keys["linkedin"] == expired and rig.home.replaced == []
    assert linkedin.calls == [], "an expired token isn't sent"
    due = _granted(rig, access_token=TOKEN, expires_at=int(time.time()) + 60)
    await rig.call("linkedin_posts", {})
    assert {c.headers["authorization"] for c in linkedin.calls} == {f"Bearer {TOKEN}"}, (
        "a token due soon but not expired is still used when its renewal fails"
    )
    assert rig.home.keys["linkedin"] == due


@pytest.mark.parametrize(
    "values",
    [
        {"organization": "42", "access_token": TOKEN, "client_id": "cid0123"},
        {"organization": "acme", "access_token": TOKEN},
        {"organization": "42"},
        {"organization": "42", "access_token": "short"},
        {"organization": "42", "access_token": f"{TOKEN} x"},
        {"organization": "42", "access_token": TOKEN, "expires_at": "soon"},
    ],
    ids=["half-a-grant", "not-a-page", "no-token", "short", "spaced", "odd-expiry"],
)
async def test_a_saved_grant_of_the_wrong_shape_is_never_used(
    rig: Rig, linkedin: LinkedIn, values: dict[str, Any]
) -> None:
    rig.home.keys["linkedin"] = SavedKey(values, "shared", "v1")
    with pytest.raises(ToolError) as caught:
        await rig.call("linkedin_posts", {})
    assert str(caught.value) == auth.NOT_SET
    assert linkedin.calls == [] and linkedin.token_calls == []


async def test_no_secret_comes_back_in_an_error(rig: Rig, linkedin: LinkedIn) -> None:
    _granted(rig, access_token=TOKEN)
    linkedin.replies[("DELETE", "/rest/posts/urn:li:share:5")] = httpx.Response(
        403, json={"message": f"{TOKEN} {GRANT['client_secret']}"}
    )
    with pytest.raises(ToolError) as caught:
        await rig.call("linkedin_delete", DELETE)
    text = str(caught.value)
    assert not any(s in text for s in (TOKEN, *GRANT.values()))
    assert text.startswith("LinkedIn doesn't allow this with the saved sign-in: [hidden]")
    assert _host.FOR_AGENT not in text


def _replaced_after(
    rig: Rig, linkedin: LinkedIn, monkeypatch: pytest.MonkeyPatch, host: str, calls: int,
    *, removed: bool = False,
) -> None:  # fmt: skip
    """After `calls` requests to `host`, the saved key is another page's (organization 43),
    as an admin reconnecting LinkedIn would leave it, or, `removed`, gone."""
    seen: list[httpx.Request] = []

    async def route(request: httpx.Request) -> httpx.Response:
        if request.url.host == host:
            if len(seen) == calls and removed:
                rig.home.keys.pop("linkedin")
            elif len(seen) == calls:
                rig.home.keys["linkedin"] = SavedKey(
                    {**cast(SavedKey, rig.home.keys["linkedin"]).values, "organization": "43"},
                    "shared", "v2",
                )  # fmt: skip
            seen.append(request)
        return await linkedin._route(request)  # pyright: ignore[reportPrivateUsage]

    monkeypatch.setattr(_vendor, "TRANSPORT", httpx.MockTransport(route))


async def test_a_key_replaced_for_another_page_during_a_call_stops_it(
    rig: Rig, linkedin: LinkedIn, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A key that can't renew its token: replaced after LinkedIn's first answer, the update
    is never sent."""
    _replaced_after(rig, linkedin, monkeypatch, "api.linkedin.com", 1)
    with pytest.raises(ToolError) as caught:
        await rig.call("linkedin_update", UPDATE)
    assert str(caught.value) == auth.CHANGED
    assert [c for c in linkedin.calls if c.method == "POST"] == []


async def test_a_key_removed_during_a_call_stops_it_before_its_next_call(
    rig: Rig, linkedin: LinkedIn, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Removed after LinkedIn's first answer (the post read), the update is never sent: the
    key in hand isn't used once its saved copy is gone (`token_renewal.REMOVED`)."""
    _replaced_after(rig, linkedin, monkeypatch, "api.linkedin.com", 1, removed=True)
    with pytest.raises(ToolError) as caught:
        await rig.call("linkedin_update", UPDATE)
    assert str(caught.value) == token_renewal.REMOVED.format(name="LinkedIn")
    assert [c for c in linkedin.calls if c.method == "POST"] == []


@pytest.mark.parametrize(
    ("failing", "said"),
    [(False, token_renewal.REMOVED), (True, token_renewal.UNCHECKED)],
    ids=["removed", "unreadable"],
)
async def test_a_failed_renewal_never_falls_back_to_a_key_removed_or_unchecked(
    rig: Rig, linkedin: LinkedIn, monkeypatch: pytest.MonkeyPatch, failing: bool, said: str
) -> None:
    """The token is due but not yet expired, and LinkedIn refuses to renew it. The key is
    read again before the token in hand is used: removed while the renewal ran, or
    unreadable then, the update is never sent."""
    _granted(rig, access_token=TOKEN, expires_at=int(time.time()) + 60)
    linkedin.token = httpx.Response(503, text="down")
    after_reads(monkeypatch, rig.home, "linkedin", 3, failing=failing)
    with pytest.raises(ToolError) as caught:
        await rig.call("linkedin_update", UPDATE)
    assert str(caught.value) == said.format(name="LinkedIn")
    assert len(linkedin.token_calls) == 1 and linkedin.calls == [], "nothing sent"


async def test_a_renewal_that_finds_another_page_stops_and_never_falls_back(
    rig: Rig, linkedin: LinkedIn, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The token is due but not yet expired; while it is renewed the key is replaced by
    another page's, so the renewal's write loses and the call stops."""
    _granted(rig, access_token=TOKEN, expires_at=int(time.time()) + 60)
    _replaced_after(rig, linkedin, monkeypatch, "www.linkedin.com", 0)
    with pytest.raises(ToolError) as caught:
        await rig.call("linkedin_posts", {})
    assert str(caught.value) == auth.CHANGED
    assert linkedin.calls == [], "nothing sent with the token in hand"
