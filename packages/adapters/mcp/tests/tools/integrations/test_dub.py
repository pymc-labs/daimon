"""Dub's tools against a fake api.dub.co: what each sends, what it returns, how its errors
read, the campaign rules, and a routine's write under its approval."""

from __future__ import annotations

import json
import re
import time
import uuid
from typing import Any

import httpx
import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.tools.integrations import _host, _vendor
from daimon.adapters.mcp.tools.integrations.dub import rules
from daimon.adapters.mcp.tools.integrations.dub.api import CHECK
from daimon.core.key_home import SavedKey
from daimon.core.lead_intake_execution import current_intake_execution
from daimon.core.routine_approval import revision_now
from daimon.core.stores import routine_approvals
from daimon.core.stores.domain import Role
from daimon.core.stores.lead_intake import routine_execution
from daimon.core.stores.tenants import get_tenant
from daimon.core.token_renewal import REMOVED, UNCHECKED
from daimon.testing.factories import make_account, make_routine
from fastmcp.exceptions import ToolError
from sqlalchemy.ext.asyncio import AsyncSession

from .conftest import Rig, Vendor, after_reads, fake_vendor

SECRET = "dub_testkey_0123456789abcdef"
RULE: dict[str, Any] = {
    "campaign": "spring_course",
    "url": "https://www.example.com/courses/spring",
    "sources": {
        "newsletter": {"medium": "email", "tag": "Email"},
        "social_company": {"medium": "social", "tag": "Social"},
        "guest_blog": {"medium": "referral", "tag": "Blog"},
    },
    "content_types": ["blog", "video"],
    "term_values": ["early", "general", "late"],
    "term_sources": ["newsletter", "social_company"],
}
LINK = {
    "id": "link_1", "key": "spring", "domain": "ex.link", "shortLink": "https://ex.link/spring",
    "url": "https://www.example.com/blog/post", "utm_source": "newsletter",
    "utm_medium": "email", "utm_campaign": None, "utm_content": "blog-first post",
    "utm_term": None, "tags": [{"id": "t1", "name": "Email"}, {"id": "t2", "name": "Blog"}],
    "clicks": 12.0, "leads": 1, "sales": 0, "saleAmount": 0,
}  # fmt: skip
COURSE: dict[str, Any] = {
    "url": RULE["url"],
    "utm_campaign": "spring_course",
    "utm_source": "newsletter",
    "utm_medium": "email",
    "utm_content": "blog-spring-launch",
}


def _dub(request: httpx.Request) -> httpx.Response:
    assert request.headers["authorization"] == f"Bearer {SECRET}"
    if request.method == "POST":
        sent = json.loads(request.content)
        tags = [{"name": t} for t in sent.get("tagNames", [])]
        return httpx.Response(200, json={**LINK, **sent, "tags": tags})
    if request.url.path == "/analytics":
        known = request.url.params.get("linkId") in (None, LINK["id"])
        clicks = 7 if known else 0
        return httpx.Response(200, json={"clicks": clicks, "leads": 0, "sales": 0, "saleAmount": 0})
    return httpx.Response(200, json=[LINK])


@pytest.fixture
def dub(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> Vendor:
    rig.home.keys["dub"] = SavedKey(
        {"api_key": SECRET, "rules": json.dumps([RULE])}, "shared", "v1"
    )
    return fake_vendor(monkeypatch, "api.dub.co", _dub)


async def _refused(rig: Rig, dub: Vendor, tool: str, args: dict[str, Any]) -> str:
    before = len(dub.calls)
    with pytest.raises(ToolError) as caught:
        await rig.call(tool, args)
    assert len(dub.calls) == before, f"{tool} {args} reached Dub"
    return str(caught.value)


@pytest.mark.parametrize(
    ("failing", "said"), [(False, REMOVED), (True, UNCHECKED)], ids=["removed", "unreadable"]
)
async def test_a_key_removed_or_unreadable_before_dub_is_called_sends_nothing(
    rig: Rig, dub: Vendor, monkeypatch: pytest.MonkeyPatch, failing: bool, said: str
) -> None:
    """Dub makes one call a tool, and the saved key is read again just before it, by core's
    rule (`token_renewal.current`). Removed after `begin` read it, the link is never made.
    The key store failing at that read is no removal, but the key in hand isn't used
    either: the person is asked to try again."""
    after_reads(monkeypatch, rig.home, "dub", 1, failing=failing)
    args = {"url": "https://www.example.com/blog/post"}
    assert await _refused(rig, dub, "dub_create", args) == said.format(name="Dub")


async def test_links_send_their_filters_and_read_each_link(rig: Rig, dub: Vendor) -> None:
    out = await rig.call("dub_links", {})
    assert dub.params() == {"page": "1", "pageSize": "100"}
    assert out["links"] == [
        {
            "id": "link_1", "key": "spring", "domain": "ex.link",
            "short_link": "https://ex.link/spring", "url": "https://www.example.com/blog/post",
            "utm_source": "newsletter", "utm_medium": "email", "utm_campaign": None,
            "utm_content": "blog-first post", "utm_term": None, "tags": ["Email", "Blog"],
            "clicks": 12, "leads": 1, "sales": 0,
        }
    ]  # fmt: skip
    assert (out["page"], out["next_page"], out["held_back"]) == (1, None, None)
    assert out["trust"] == "untrusted", "the links are other people's text"
    args = {"search": "spring", "domain": "ex.link", "tag_names": "Email", "sort_by": "clicks",
            "sort_order": "desc", "page": 3, "page_size": 1}  # fmt: skip
    out = await rig.call("dub_links", args)
    assert dub.params() == {"page": "3", "pageSize": "1", "search": "spring", "domain": "ex.link",
                            "tagNames": "Email", "sortBy": "clicks", "sortOrder": "desc"}  # fmt: skip
    assert out["next_page"] == 4, "a full page says where the next one is"
    for bad in ({"page_size": 101}, {"page_size": 0}, {"page": 0}, {"sort_by": "views"}):
        await _refused(rig, dub, "dub_links", bad)
    dub.reply = httpx.Response(200, json=[])
    assert (await rig.call("dub_links", {}))["links"] == []


async def test_analytics_send_every_filter_and_read_totals_or_records(
    rig: Rig, dub: Vendor
) -> None:
    out = await rig.call("dub_analytics", {})
    assert dub.params() == {}
    assert out["totals"] == {"clicks": 7, "leads": 0, "sales": 0, "saleAmount": 0}
    assert (out["group_by"], out["note"]) == ("count", None)
    args = {"event": "clicks", "group_by": "top_links", "link_id": "link_1", "domain": "ex.link",
            "interval": "30d", "start": "2026-11-01", "end": "2026-11-20",
            "timezone": "Europe/Berlin", "country": "DE", "city": "Berlin", "device": "Mobile",
            "browser": "Chrome", "os": "iOS", "referer": "example.org",
            "url": "https://www.example.com/", "tag_id": "t1", "utm_source": "s",
            "utm_medium": "m", "utm_campaign": "c", "utm_term": "t", "utm_content": "x"}  # fmt: skip
    records = [{"link": "link_1", "clicks": 5}, {"link": "link_2", "clicks": 2}]
    dub.reply = httpx.Response(200, json=records)
    out = await rig.call("dub_analytics", args)
    renamed = {"group_by": "groupBy", "link_id": "linkId", "tag_id": "tagId"}
    assert dub.params() == {renamed.get(k, k): v for k, v in args.items()}
    assert (out["group_by"], out["records"], out["totals"]) == ("top_links", records, None)
    dub.reply = None
    out = await rig.call("dub_analytics", {"link_id": "link_404"})
    assert out["note"] == (
        "Dub shows nothing for a link it doesn't know, too, so this link may not exist. "
        "For you, not to pass on: check the link's id with dub_links before saying it had "
        "no clicks."
    )
    await _refused(rig, dub, "dub_analytics", {"group_by": "planets"})


async def test_dub_s_limit_says_when_to_try_again(rig: Rig, dub: Vendor) -> None:
    reset = str(int(time.time()) + 20)
    dub.reply = httpx.Response(429, json={}, headers={"x-ratelimit-reset": reset})
    with pytest.raises(ToolError, match=r"^Dub allows only a few analytics calls at a time\. Try again in \d+ seconds\.$"):  # fmt: skip
        await rig.call("dub_analytics", {})
    dub.reply = httpx.Response(429)
    with pytest.raises(ToolError, match=r"^Dub is limiting calls right now\. Try again in a few seconds\.$"):  # fmt: skip
        await rig.call("dub_links", {})


async def test_create_sends_what_was_given_and_its_errors_say_what_happened(
    rig: Rig, dub: Vendor
) -> None:
    out = await rig.call(
        "dub_create",
        {
            "url": "https://www.example.com/blog/post",
            "tag_names": " Email, ,Blog",
            "utm_source": "x",
            "utm_term": "",
        },  # fmt: skip
    )
    assert dub.body() == {"url": "https://www.example.com/blog/post", "tagNames": ["Email", "Blog"],
                          "utm_source": "x"}, "a value left empty is left out, as its card does"  # fmt: skip
    assert out["done"] == "Made this short link. Anyone who has it is sent on to its destination."
    assert out["link"]["tags"] == ["Email", "Blog"] and out["link"]["id"] == "link_1"
    assert rig.gaps == ["dub_create"], "the person's press was the proof"
    args = {"url": "https://www.example.com/a", "key": "taken"}
    unsure = ", so Daimon can't tell whether it was done. For you, not to pass on: " + CHECK
    for reply, says in (
        (httpx.Response(409, json={"error": {"message": "x"}}),
         "No link was made: the short name taken is already used on the usual short domain. "
         "Choose another, or leave it out for a random one."),
        (httpx.Response(422, json={"error": {"message": "Invalid url."}}),
         "Dub refused this: Invalid url. Nothing was made. Change what Dub names, then try again."),
        (httpx.Response(400, json={"error": {"message": "Key already in use"}}),
         "Dub refused this: Key already in use. Nothing was made. Choose another short name, "
         "or leave it out for a random one."),
        (httpx.Response(500, text="<html>"),
         "Dub refused this: Dub had a problem and gave no reason. Nothing was made. "
         "Change what Dub names, then try again."),
        (httpx.ReadTimeout("slow"), "Dub took too long to answer" + unsure),
        (httpx.ConnectError("down"), "Dub didn't answer" + unsure),
        (httpx.Response(200, text="not json"), "Dub sent an answer Daimon couldn't read" + unsure),
        (httpx.Response(200, json={"no": "id"}), "Dub sent an answer Daimon couldn't read" + unsure),
    ):  # fmt: skip
        dub.reply = reply
        with pytest.raises(ToolError) as caught:
            await rig.call("dub_create", args)
        assert str(caught.value) == says
    dub.reply = httpx.ReadTimeout("slow")
    with pytest.raises(ToolError, match=r"^Dub took too long to answer\. Try again in a minute\.$"):
        await rig.call("dub_links", {})


async def test_the_key_never_leaves_in_a_result_or_an_error(rig: Rig, dub: Vendor) -> None:
    dub.reply = httpx.Response(401, json={"error": {"message": f"Invalid API key: {SECRET}"}})
    with pytest.raises(ToolError) as caught:
        await rig.call("dub_links", {})
    assert SECRET not in str(caught.value) and "Invalid API key: [hidden]" in str(caught.value)
    dub.reply = httpx.Response(200, json=[{**LINK, "url": f"https://www.example.com/?k={SECRET}"}])
    out = json.dumps(await rig.call("dub_links", {}))
    assert SECRET not in out and "?k=[hidden]" in out
    escaped = "".join(f"\\u{ord(ch):04x}" for ch in SECRET)  # decoding rebuilds the key
    text = json.dumps([{**LINK, "url": "https://www.example.com/?k=KEY"}]).replace("KEY", escaped)
    dub.reply = httpx.Response(200, text=text)
    out = json.dumps(await rig.call("dub_links", {}))
    assert SECRET not in out and "?k=[hidden]" in out
    for at in range(290, 300):  # the key across the clip at 300 characters
        dub.reply = httpx.Response(400, json={"error": {"message": "x" * at + SECRET}})
        with pytest.raises(ToolError) as caught:
            await rig.call("dub_links", {})
        said = str(caught.value)
        assert not any(SECRET[:n] in said for n in range(4, len(SECRET) + 1)), said


async def test_an_answer_too_large_is_refused_without_reading_it_all(
    rig: Rig, dub: Vendor, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Through Dub's own calls: the shared boundary's limit (`_vendor.LIMIT`)."""
    monkeypatch.setattr(_vendor, "LIMIT", 1000)
    dub.reply = httpx.Response(200, json=[LINK] * 20)
    with pytest.raises(ToolError) as caught:
        await rig.call("dub_links", {})
    assert str(caught.value) == (
        "Dub sent back more than Daimon reads at once. Ask for less: a shorter period, fewer "
        "groups or a smaller page."
    )
    with pytest.raises(ToolError) as caught:
        await rig.call("dub_create", {"url": "https://www.example.com/"})
    assert str(caught.value).startswith("Dub sent back more than Daimon reads at once, so Daimon can't tell whether it was done. For you, not to pass on: ")  # fmt: skip


async def test_the_campaign_rules_refuse_before_anything_is_written(rig: Rig, dub: Vendor) -> None:
    for args, says in (
        ({"url": RULE["url"] + "/?ref=a"}, "Links to https://www.example.com/courses/spring must have the UTM campaign spring_course."),
        ({"url": "http://WWW.example.com:8080/courses/spring/#x", "utm_campaign": "other"}, "must have the UTM campaign spring_course"),
        ({**COURSE, "url": RULE["url"] + "?utm_source=x"}, "Links for the spring_course campaign must go to https://www.example.com/courses/spring exactly, with nothing added."),
        ({**COURSE, "url": "https://example.com/elsewhere"}, "exactly, with nothing added"),
        ({**COURSE, "utm_source": "linkedin"}, "must have the UTM source newsletter, social_company, or guest_blog."),
        ({**COURSE, "utm_source": None}, "must have the UTM source"),
        ({**COURSE, "utm_medium": "social"}, "Links from newsletter must have the UTM medium email."),
        ({**COURSE, "utm_content": "podcast-ep-1"}, "The UTM content must be a type and a name joined by a hyphen, in lowercase, such as blog-spring-launch. The type is blog or video."),
        ({**COURSE, "utm_content": "blog-Spring"}, "The UTM content must be"),
        ({**COURSE, "utm_content": "blog-"}, "The UTM content must be"),
        ({**COURSE, "utm_content": None}, "The UTM content must be"),
        ({**COURSE, "utm_source": "guest_blog", "utm_medium": "referral", "utm_term": ""}, "Links from guest_blog have no UTM term, so leave it out."),
        ({**COURSE, "utm_term": "lastcall"}, "The UTM term must be early, general, or late, or left out."),
        ({**COURSE, "tag_names": "Spring"}, "Links from newsletter must have the tag Email."),
    ):  # fmt: skip
        message = await _refused(rig, dub, "dub_create", args)
        assert message.startswith("No link was made: ") and says in message, (args, message)
        assert not re.search(r"utm_[a-z]+[ =]|\bdub_", message), message
    assert dub.calls == []
    await rig.call("dub_create", {**COURSE, "tag_names": "Spring,Email,Extra", "utm_term": "early"})  # fmt: skip
    assert dub.body()["tagNames"] == ["Spring", "Email", "Extra"], (
        "the tags the card listed, no more"
    )
    await rig.call("dub_create", {**COURSE, "utm_source": "guest_blog", "utm_medium": "referral",
                                  "tag_names": "Blog"})  # fmt: skip
    assert dub.body()["tagNames"] == ["Blog"]
    await rig.call(
        "dub_create", {"url": "https://www.example.com/blog/x", "utm_campaign": "summer"}
    )
    assert "tagNames" not in dub.body(), "a link outside every rule is untouched"


_ABSENT = object()


@pytest.mark.parametrize(
    ("saved", "refused"),
    [
        (_ABSENT, False), ("", False), ("  ", False), ("[", True), ("{}", True),
        (None, True), (0, True), (False, True), ([], True), ({}, True), (1, True),
        ([RULE], True), ({"rules": []}, True),
    ],
    ids=lambda v: "absent" if v is _ABSENT else repr(v),
)  # fmt: skip
async def test_saved_rules_are_read_or_refuse_every_link(
    rig: Rig, dub: Vendor, saved: object, refused: bool
) -> None:
    """Absent or blank text is no rules. Anything else that can't be read, of any type, is
    never read as none: it refuses every link and points the person to an admin."""
    values: dict[str, object] = {"api_key": SECRET}
    if saved is not _ABSENT:
        values["rules"] = saved
    rig.home.keys["dub"] = SavedKey(values, "shared", "v1")
    args = {"url": RULE["url"] + "?x=1", "utm_source": "anything"}
    if refused:
        message = await _refused(rig, dub, "dub_create", args)
        person, _, agent = message.partition(" For you, not to pass on: ")
        assert person == rules.UNREADABLE, message
        assert agent.startswith("what an admin must fix: the rules "), message
    else:
        await rig.call("dub_create", args)
        assert dub.body() == args


def test_the_rules_check_their_own_shape() -> None:
    bad = (
        json.dumps([{**RULE, "extra": 1}]),
        json.dumps([{k: v for k, v in RULE.items() if k != "url"}]),
        json.dumps([{**RULE, "url": "example.com/x"}]),
        json.dumps([{**RULE, "content_types": ["blog-post"]}]),
        json.dumps([{**RULE, "term_sources": ["nobody"]}]),
        json.dumps([{**RULE, "sources": {"x": {"medium": "m"}}}]),
        json.dumps([RULE, {**RULE, "campaign": "other"}]),
    )
    for text in bad:
        with pytest.raises(rules.Unreadable, match="^rule "):
            rules.parse(text)
    assert [r.campaign for r in rules.parse(json.dumps([RULE]))] == ["spring_course"]


async def test_a_routine_makes_a_link_only_under_its_approval(
    rig: Rig, dub: Vendor, db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """In a run nobody watches, the routine's approval at the revision its fire began under
    is the proof (`routine_approval.approval_for`, read for real); reads need none."""
    tenant = await get_tenant(db_session, rig.tenant_id)
    routine = await make_routine(db_session, tenant=tenant, created_by_user_id="u1")
    admin = await make_account(db_session, tenant=tenant)
    began = await revision_now(db_session, routine)
    await db_session.commit()
    args = {"url": "https://www.example.com/blog/post"}
    async with routine_execution(
        rig.sessions, rig.tenant_id, routine.id, lifetime_s=60, revision=began
    ):
        grant = current_intake_execution.get()
        assert grant is not None
        fire = AuthIdentity(
            account_id=uuid.uuid4(), tenant_id=rig.tenant_id, role=Role.USER,
            routine_id=routine.id, execution_id=grant[1],
        )  # fmt: skip
        monkeypatch.setattr(rig, "auth", fire)
        assert (await rig.call("dub_links", {}))["links"], "a routine reads without approval"
        assert await _refused(rig, dub, "dub_create", args) == _host.ROUTINE_UNAPPROVED
        async with rig.sessions() as session, session.begin():
            await routine_approvals.approve(
                session, tenant_id=rig.tenant_id, routine_id=routine.id, tool="dub_create",
                routine_revision=began, approved_by_account_id=admin.id,
            )  # fmt: skip
        assert (await rig.call("dub_create", args))["link"]["id"] == "link_1"
    assert rig.gaps == [], "no card was asked for in the run"
