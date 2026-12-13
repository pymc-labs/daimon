"""LinkedIn: one company page's posts and statistics, and three writes: publish a post,
change a post's text, delete a post. Every write is public and in the company's name. In a
conversation each waits for a person's press on its card; a routine a person approved with
that write in it may run it unattended (`_host.begin`).

Each write names the page it acts as (`page_name`), and a change or a delete names the
post's text as it is now (`current_text`), so the card shows what the person approves.
Before anything is sent the tool checks both against LinkedIn: the page's own name, and the
post's author and text. A mismatch changes nothing.

Daimon never sends a post again on its own, and refuses a post whose text matches one of the
page's recent posts. That is a look before the send, not a lock: two approvals at the same
moment are not coordinated, and both posts may go out.

Endpoints, parameters and limits are LinkedIn's, version li-lms-2026-11, read 2026-12-13:

- posts: https://learn.microsoft.com/en-us/linkedin/marketing/community-management/shares/posts-api
- post text ("little" format, reserved characters escaped):
  https://learn.microsoft.com/en-us/linkedin/marketing/community-management/shares/little-text-format
- statistics, under
  https://learn.microsoft.com/en-us/linkedin/marketing/community-management/organizations/ :
  `share-statistics`, `follower-statistics`, `page-statistics`, and the follower count in
  `organization-lookup-api`.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from typing import Annotated, Final, Literal, cast
from urllib.parse import quote, urlencode, urlsplit

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.integrations import _host, _vendor
from daimon.adapters.mcp.tools.integrations._host import Table
from daimon.adapters.mcp.tools.integrations.linkedin import api, auth
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import Field, JsonValue

LINKEDIN: Final = _host.Family("linkedin", "LinkedIn")
MAX: Final = 100
"""Posts finder: `count` is at most 100."""
RECENT: Final = 20
"""Newest posts read before a new one is sent, to find the same text already there."""
RANGE_DAYS: Final = 366
"""Statistics cover a rolling 12 months."""
BUCKETS: Final = 90
NAMED_MAX: Final = 20
TEXT: Final = 3000
TITLE: Final = 399
DESCRIPTION: Final = 4085
URN: Final = re.compile("urn:li:(share|ugcPost):[0-9]+")
NOT_A_POST: Final = _host.refusal(
    "That isn't a LinkedIn post's id, so nothing was done.",
    agent="pass a post id exactly as linkedin_posts or linkedin_create gave it.",
)
UNCONFIRMED: Final = _host.refusal(
    "LinkedIn took the post but didn't say which post it is, so it may be on the page now.",
    agent="look with linkedin_posts before anything else, and don't send it again.",
)
INCOMPLETE: Final = "LinkedIn didn't say whether more follow, so this list may be incomplete."
CUT: Final = "LinkedIn has more than it sent at once, so this list is incomplete."
_NAMES: Final = {"shares": "Post", "followers": "Follower", "page_views": "Page view"}
_SHARES: Final = ("clickCount", "likeCount", "commentCount", "impressionCount", "shareCount")
_UNIQUE: Final = "uniqueImpressionsCount"
_MENTION: Final = re.compile(r"@\[((?:\\.|[^\]\\])*)\]\(urn:li:[A-Za-z]+:[^)\s]*\)")
_HASHTAG: Final = re.compile(r"\{hashtag\|\\?([#＃])\|((?:\\.|[^}\\])*)\}")
_ESCAPED: Final = re.compile(r"\\(.)", re.DOTALL)
_RESERVED: Final = re.compile(r"[\\|{}@\[\]()<>*_~]|#(?!\w)")


class LinkedInDone(_host.Answer):
    """What a write did, for the person, and the post it was done to."""

    done: str
    post_urn: str | None = None


class _Odd(Exception):
    """A value in a shape LinkedIn isn't known to send: the whole answer is refused."""


def shown(little: str) -> str:
    """A post's text as a person reads it: a mention as its name, a hashtag as #tag, every
    escape undone. No id is left in it."""
    text = _MENTION.sub(lambda m: m.group(1), little)
    text = _HASHTAG.sub(lambda m: m.group(1) + m.group(2), text)
    return _ESCAPED.sub(r"\1", text)


def little(text: str) -> str:
    """Plain text as LinkedIn takes it: every reserved character escaped, so it shows as
    written; a # before a word stays a hashtag."""
    return _RESERVED.sub(lambda m: "\\" + m.group(0), text)


def _same(a: str, b: str) -> bool:
    """The same words, whatever the spacing: for a page's name and a duplicate post."""
    return " ".join(a.split()) == " ".join(b.split())


def _number(v: object) -> int | float:
    """A count LinkedIn sent; a missing or other value is refused, never read as 0."""
    if isinstance(v, bool) or not isinstance(v, int | float):
        raise _Odd
    return v


def _when(ms: object) -> str:
    """A time in epoch milliseconds, or "" when LinkedIn sent none."""
    if ms is None:
        return ""
    try:
        return datetime.fromtimestamp(_number(ms) / 1000, UTC).strftime("%Y-%m-%d %H:%M")
    except (ValueError, OverflowError, OSError):
        raise _Odd from None


def _part(x: dict[str, object], key: str) -> dict[str, object]:
    """A container LinkedIn documents in its answer; missing, the answer is refused."""
    v = x.get(key)
    if not isinstance(v, dict):
        raise _Odd
    return cast(dict[str, object], v)


def _words(v: object) -> str:
    if v is not None and not isinstance(v, str):
        raise _Odd
    return v or ""


def _post_path(urn: str) -> str:
    if not URN.fullmatch(urn):
        raise ToolError(NOT_A_POST)
    return f"/posts/{quote(urn, safe='')}"


def _text(commentary: str) -> None:
    if not commentary.strip():
        raise ToolError("A post needs text. Nothing was done.")
    if len(commentary) > TEXT:
        raise ToolError(
            f"The text is {len(commentary)} characters; LinkedIn takes {TEXT}. Shorten it. "
            "Nothing was done."
        )


def _article(url: str | None, title: str | None, description: str | None) -> dict[str, str] | None:
    """The link's block; a title or a description without a link has nowhere to go."""
    if not url:
        if title or description:
            raise ToolError("A link's title or description needs the link. Nothing was done.")
        return None
    try:
        at = urlsplit(url)
        ok = at.scheme in ("http", "https") and bool(at.hostname) and not re.search(r"\s", url)
    except ValueError:
        ok = False
    if not ok:
        raise ToolError("The link must be a web address. Nothing was done.")
    for what, value, most in (("title", title, TITLE), ("description", description, DESCRIPTION)):
        if value and len(value) > most:
            raise ToolError(
                f"The link's {what} is {len(value)} characters; LinkedIn takes {most}. "
                "Nothing was done."
            )
    return {"source": url, **({"title": title} if title else {}),
            **({"description": description} if description else {})}  # fmt: skip


def _span(start_date: str | None, end_date: str | None) -> tuple[int, int] | None:
    """The days asked for, as epoch milliseconds; None for totals over all time."""
    if start_date is None and end_date is None:
        return None
    if start_date is None or end_date is None:
        raise ToolError(
            "Give both the first and the last day, or neither for totals over all time."
        )
    try:
        start = datetime.strptime(start_date, "%Y-%m-%d").replace(tzinfo=UTC)
        end = datetime.strptime(end_date, "%Y-%m-%d").replace(tzinfo=UTC)
    except ValueError:
        raise ToolError("Dates must look like 2026-01-31.") from None
    if end < start:
        raise ToolError("The last day is before the first. Swap them.")
    if (days := (end - start).days + 1) > RANGE_DAYS:
        raise ToolError(
            f"That is {days} days; LinkedIn's statistics cover the last 12 months. Ask for a "
            "shorter period."
        )
    return int(start.timestamp() * 1000), int((end + timedelta(days=1)).timestamp() * 1000)


def _range(e: dict[str, object], dated: bool) -> list[JsonValue]:
    """A dated row's `timeRange`, which LinkedIn documents on every dated row; totals over
    all time have none."""
    if not dated:
        return ["", ""]
    t = _part(e, "timeRange")
    if t.get("start") is None or t.get("end") is None:
        raise _Odd
    return [_when(t["start"]), _when(t["end"])]


def _share_rows(
    found: list[dict[str, object]], named: list[str], dated: bool
) -> list[list[JsonValue]]:
    """Post statistics, each row's counts from its `totalShareStatistics`. Unique
    impressions are left empty when LinkedIn sends none: its own examples leave them out of
    named posts' and of some dated rows, and no page says what that means."""
    rows: list[list[JsonValue]] = []
    seen: set[str] = set()
    for e in found:
        s = _part(e, "totalShareStatistics")
        post = _words(e.get("share")) or _words(e.get("ugcPost"))
        seen.add(post)
        unique = s.get(_UNIQUE)
        rows.append([post, *_range(e, dated), *(_number(s.get(k)) for k in _SHARES),
                     None if unique is None else _number(unique)])  # fmt: skip
    # A named post LinkedIn leaves out "can be assumed to have counts of 0 for all
    # statistics" (share-statistics, "Retrieve Statistics for Specific Shares").
    zeros: list[JsonValue] = [0] * (len(_SHARES) + 1)
    rows += [[u, "", "", *zeros] for u in named if u not in seen]
    return rows


async def _company(runtime: McpRuntime, use: _host.Use, page_name: str) -> str:
    """The connected page's name, when `page_name` (what the card showed) is it."""
    name = await api.company(runtime, use)
    if not _same(name.casefold(), page_name.casefold()):
        raise ToolError(
            _host.refusal(
                "The request named a different company page from the one LinkedIn is "
                "connected to here, so nothing was done.",
                agent=f"the connected page is {name}. Pass that as page_name if the person "
                "means it, and ask again.",
            )
        )
    return name


async def _post_now(runtime: McpRuntime, use: _host.Use, post_urn: str, current_text: str) -> None:
    """The post is the page's own and its text is still what the card showed."""
    post = api.one(await api.call(runtime, use, "GET", _post_path(post_urn)))
    if post.get("author") != auth.organization(use.key.values):
        raise ToolError(
            _host.refusal(
                "That post isn't the company page's own, so nothing was done.",
                agent="only posts listed by linkedin_posts can be changed or deleted.",
            )
        )
    try:
        now = shown(_words(post.get("commentary")))
    except _Odd:
        raise ToolError(_vendor.unreadable(auth.NAME, False, "")) from None
    # Exactly: a card approved against one text never acts on a post whose spacing or
    # paragraph breaks changed since (`_same` is for finding a duplicate post only).
    if now != current_text:
        raise ToolError(
            _host.refusal(
                "The post's text isn't what the request showed, so nothing was done. It may "
                "have changed since.",
                agent="read the post again with linkedin_posts, pass its text as current_text, "
                "and ask again.",
            )
        )


async def _not_there_yet(runtime: McpRuntime, use: _host.Use, commentary: str) -> None:
    """The newest posts don't have this text: LinkedIn has no key that makes a second send
    of the same post harmless, so this is how a retry finds the first. It is a look before
    the send, not a lock: two approved posts of the same text at the same moment may both
    go out."""
    query = {"q": "author", "author": auth.organization(use.key.values), "count": RECENT,
             "sortBy": "CREATED"}  # fmt: skip
    found = api.page(
        await api.call(runtime, use, "GET", f"/posts?{urlencode(query)}", restli="FINDER")
    )
    for p in found.elements:
        if isinstance(c := p.get("commentary"), str) and _same(shown(c), commentary):
            raise ToolError(
                _host.refusal(
                    "The company page already has a recent post with this text, so nothing "
                    "was posted.",
                    agent="it may be from an earlier try: show it with linkedin_posts. To post "
                    "the same words again on purpose, the text must differ.",
                )
            )


PostUrn = Annotated[
    str,
    Field(description="The post's id, urn:li:share:<digits> or urn:li:ugcPost:<digits>."),
]
PageName = Annotated[
    str,
    Field(min_length=1, description="The company page's name, as the posts list's title gives it."),
]
CurrentText = Annotated[
    str, Field(min_length=1, description="The post's text now, as the posts list gives it.")
]


def register(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(annotations=_host.tool_annotations("linkedin_posts"))
    async def linkedin_posts(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        count: Annotated[int, Field(ge=1, le=MAX, description="Posts to return, 1-100.")] = 10,
        start: Annotated[int, Field(ge=0, description="Where the next page starts.")] = 0,
    ) -> Table:
        """The company page's LinkedIn posts, most recently changed first (an edited old
        post sorts to the top): each post's id, who can see it, its state, whether it has an
        attachment, when it was made and last changed (UTC), and its text. The title names
        the page. For you, not to pass on: a write takes the page's name from the title and
        a post's text from here; for a post's impressions, clicks and likes use
        linkedin_stats with stat_type=shares."""
        given = {"count": count, "start": start}
        use = await _host.begin(runtime, ctx, LINKEDIN, "linkedin_posts", given)
        name = await api.company(runtime, use)
        query = {"q": "author", "author": auth.organization(use.key.values), "count": count,
                 "start": start, "sortBy": "LAST_MODIFIED"}  # fmt: skip
        found = api.page(
            await api.call(runtime, use, "GET", f"/posts?{urlencode(query)}", restli="FINDER")
        )
        try:
            rows: list[list[JsonValue]] = [
                [_words(p.get("id")), _words(p.get("visibility")), _words(p.get("lifecycleState")),
                 bool(p.get("content")), _when(p.get("createdAt")), _when(p.get("lastModifiedAt")),
                 shown(_words(p.get("commentary")))]
                for p in found.elements
            ]  # fmt: skip
        except _Odd:
            raise ToolError(_vendor.unreadable(auth.NAME, False, "")) from None
        onward = found.next_start if found.next_start and found.next_start > start else None
        return Table(
            title=f"Posts on the {name} LinkedIn page, last changed first",
            columns=["post_urn", "visibility", "state", "attachment", "created", "changed", "text"],
            rows=rows,
            next_offset=onward,
            note=None if found.known and onward == found.next_start else INCOMPLETE,
        )

    @mcp.tool(annotations=_host.tool_annotations("linkedin_stats"))
    async def linkedin_stats(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        stat_type: Annotated[
            Literal["shares", "followers", "page_views"],
            Field(description="shares (post engagement), followers or page_views."),
        ],
        start_date: Annotated[
            str | None, Field(description="First day, YYYY-MM-DD (UTC); needs end_date.")
        ] = None,
        end_date: Annotated[
            str | None, Field(description="Last day, YYYY-MM-DD (UTC), included.")
        ] = None,
        granularity: Annotated[
            Literal["DAY", "WEEK", "MONTH"],
            Field(description="Bucket size for a dated query; WEEK only for followers."),
        ] = "DAY",
        share_urns: Annotated[
            list[str] | None,
            Field(description="Only with stat_type=shares and no dates: posts, one row each."),
        ] = None,
    ) -> Table:
        """Statistics for the company's LinkedIn page from the last 12 months: how its posts
        did (clicks, likes, comments, impressions, reposts and unique impressions), its
        followers, or its page views. With no dates they are totals over all time; with
        dates, one row per day, week or month. Followers by date are the gains, organic and
        paid, up to 2 days ago; with no dates, the follower count. Chosen posts get totals
        only, one row each. At most 90 rows. For you, not to pass on: for post ids and text
        use linkedin_posts."""
        given = {"stat_type": stat_type, "start_date": start_date, "end_date": end_date,
                 "granularity": granularity, "share_urns": share_urns}  # fmt: skip
        use = await _host.begin(runtime, ctx, LINKEDIN, "linkedin_stats", given)
        named = list(dict.fromkeys(share_urns or []))
        if named and stat_type != "shares":
            raise ToolError("Posts can be named only for post statistics. Nothing was looked up.")
        if [u for u in named if not URN.fullmatch(u)]:
            raise ToolError(NOT_A_POST)
        if len(named) > NAMED_MAX:
            raise ToolError(f"Name at most {NAMED_MAX} posts at once. Nothing was looked up.")
        dates = _span(start_date, end_date)
        if named and dates:
            raise ToolError(
                "LinkedIn gives named posts' statistics only as totals over all time. Leave "
                "out the dates."
            )
        if dates and granularity == "WEEK" and stat_type != "followers":
            raise ToolError("Weeks work only for follower statistics. Use days or months.")
        org = auth.organization(use.key.values)
        if stat_type == "followers" and not dates:
            # Lifetime follower statistics carry no total: the follower count comes from
            # `networkSizes` (organization-lookup-api, "Retrieve Organization Follower Count").
            path = f"/networkSizes/{quote(org, safe='')}?edgeType=COMPANY_FOLLOWED_BY_MEMBER"
            size = api.one(await api.call(runtime, use, "GET", path)).get("firstDegreeSize")
            if isinstance(size, bool) or not isinstance(size, int):
                raise ToolError(_vendor.unreadable(auth.NAME, False, ""))
            return Table(title="Followers of the company page", columns=["followers"],
                         rows=[[size]], total=1)  # fmt: skip
        endpoint, key = {
            "shares": ("organizationalEntityShareStatistics", "organizationalEntity"),
            "followers": ("organizationalEntityFollowerStatistics", "organizationalEntity"),
            "page_views": ("organizationPageStatistics", "organization"),
        }[stat_type]
        # Rest.li values (List(...), brackets, the time object) go as LinkedIn's examples
        # write them; the organization's URN is encoded.
        restli = ""
        if shares := [quote(u, safe="") for u in named if u.startswith("urn:li:share:")]:
            restli += f"&shares=List({','.join(shares)})"
        for i, u in enumerate(u for u in named if u.startswith("urn:li:ugcPost:")):
            restli += f"&ugcPosts[{i}]={u}"
        if dates:
            restli += (
                f"&timeIntervals=(timeRange:(start:{dates[0]},end:{dates[1]}),"
                f"timeGranularityType:{granularity})"
            )
        url = f"/{endpoint}?{urlencode({'q': key, key: org})}{restli}"
        found = api.page(await api.call(runtime, use, "GET", url))
        kept = found.elements[:BUCKETS]
        dated = dates is not None
        # Every container and count read below is in LinkedIn's documented answer; one
        # missing refuses the whole answer rather than read as a number.
        try:
            if stat_type == "shares":
                columns = ["post_urn", "start", "end", "clicks", "likes", "comments",
                           "impressions", "shares", "unique_impressions"]  # fmt: skip
                rows = _share_rows(kept, named, dated)
            elif stat_type == "followers":
                columns = ["start", "end", "organic_gain", "paid_gain"]
                gains = [_part(e, "followerGains") for e in kept]
                rows = [
                    [*_range(e, dated), _number(g.get("organicFollowerGain")),
                     _number(g.get("paidFollowerGain"))]
                    for e, g in zip(kept, gains, strict=True)
                ]  # fmt: skip
            else:
                columns = ["start", "end", "page_views"]
                views = [_part(_part(_part(e, "totalPageStatistics"), "views"), "allPageViews")
                         for e in kept]  # fmt: skip
                rows = [[*_range(e, dated), _number(v.get("pageViews"))]
                        for e, v in zip(kept, views, strict=True)]  # fmt: skip
        except _Odd:
            raise ToolError(_vendor.unreadable(auth.NAME, False, "")) from None
        cut = len(found.elements) > BUCKETS or found.next_start is not None
        return Table(
            title=f"{_NAMES[stat_type]} statistics (times UTC)",
            columns=columns,
            rows=rows,
            note=CUT if cut else None,
        )

    @mcp.tool(
        annotations=_host.tool_annotations("linkedin_create"),
        description=_host.write_description(
            "Publish a text or link post on the company's LinkedIn page, at once and in the "
            "company's name: there is no draft. Each post waits for a person's approval "
            "first. The text is posted as written; a # before a word makes a hashtag. A post "
            "whose text matches one of the page's newest posts is refused.",
            "Two posts approved at the same moment are not checked against each other. Take "
            "page_name from the title of linkedin_posts. The result has the new post's id, "
            "which linkedin_update and linkedin_delete take. After an error or an "
            "unconfirmed result, never send the same post again before you have looked with "
            "linkedin_posts.",
        ),
    )
    async def linkedin_create(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        page_name: PageName,
        commentary: Annotated[str, Field(description="The post's text, up to 3000 characters.")],
        visibility: Annotated[
            Literal["PUBLIC", "LOGGED_IN", "CONNECTIONS"],
            Field(description="PUBLIC (anyone), LOGGED_IN (signed-in members) or CONNECTIONS."),
        ] = "PUBLIC",
        article_url: Annotated[
            str | None, Field(description="A link to share with the post.")
        ] = None,
        article_title: Annotated[str | None, Field(description="The link's title.")] = None,
        article_description: Annotated[
            str | None, Field(description="The link's description.")
        ] = None,
    ) -> LinkedInDone:
        given = {
            "page_name": page_name, "commentary": commentary, "visibility": visibility,
            "article_url": article_url, "article_title": article_title,
            "article_description": article_description,
        }  # fmt: skip
        use = await _host.begin(runtime, ctx, LINKEDIN, "linkedin_create", given)
        _text(commentary)
        link = _article(article_url, article_title, article_description)
        await _company(runtime, use, page_name)
        await _not_there_yet(runtime, use, commentary)
        body: dict[str, object] = {
            "author": auth.organization(use.key.values),
            "commentary": little(commentary),
            "visibility": visibility,
            "distribution": {"feedDistribution": "MAIN_FEED", "targetEntities": [],
                             "thirdPartyDistributionChannels": []},
            "lifecycleState": "PUBLISHED",
            "isReshareDisabledByAuthor": False,
            **({"content": {"article": link}} if link else {}),
        }  # fmt: skip
        # A new post is a 201 with its id in `x-restli-id` (Posts API, "Create a Post").
        reply = await api.call(runtime, use, "POST", "/posts", expect=201, body=body)
        urn = reply.headers.get("x-restli-id", "")
        if not URN.fullmatch(urn):
            return LinkedInDone(done=UNCONFIRMED)
        return LinkedInDone(done="Published on the company's LinkedIn page.", post_urn=urn)

    @mcp.tool(
        annotations=_host.tool_annotations("linkedin_update"),
        description=_host.write_description(
            "Replace the text of a post on the company's LinkedIn page; the old text is not "
            "kept, and a mention in it becomes plain words. Only the text can change, not its "
            "attachment or link. Each change waits for a person's approval first, and is "
            "refused if the post's text changed since it was read.",
            "Take the post's id and its text from linkedin_posts and the page's name from "
            "that list's title.",
        ),
    )
    async def linkedin_update(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        post_urn: PostUrn,
        page_name: PageName,
        current_text: CurrentText,
        commentary: Annotated[str, Field(description="The post's new text.")],
    ) -> LinkedInDone:
        given = {"post_urn": post_urn, "page_name": page_name, "current_text": current_text,
                 "commentary": commentary}  # fmt: skip
        use = await _host.begin(runtime, ctx, LINKEDIN, "linkedin_update", given)
        path = _post_path(post_urn)
        _text(commentary)
        await _company(runtime, use, page_name)
        await _post_now(runtime, use, post_urn, current_text)
        patch = {"patch": {"$set": {"commentary": little(commentary)}}}
        # A change is a 204 (Posts API, "Update Posts").
        await api.call(runtime, use, "POST", path, expect=204, restli="PARTIAL_UPDATE", body=patch)
        return LinkedInDone(done="The post's text was replaced.", post_urn=post_urn)

    @mcp.tool(
        annotations=_host.tool_annotations("linkedin_delete"),
        description=_host.write_description(
            "Delete a post from the company's LinkedIn page for good: what people already saw "
            "can't be recalled. Each deletion waits for a person's approval first, and is "
            "refused if the post's text changed since it was read.",
            "Take the post's id and its text from linkedin_posts and the page's name from "
            "that list's title.",
        ),
    )
    async def linkedin_delete(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, post_urn: PostUrn, page_name: PageName, current_text: CurrentText
    ) -> LinkedInDone:
        given = {"post_urn": post_urn, "page_name": page_name, "current_text": current_text}
        use = await _host.begin(runtime, ctx, LINKEDIN, "linkedin_delete", given)
        path = _post_path(post_urn)
        await _company(runtime, use, page_name)
        await _post_now(runtime, use, post_urn, current_text)
        # A delete LinkedIn has already done answers 204 again (Posts API, "Delete Posts").
        await api.call(runtime, use, "DELETE", path, expect=204, restli="DELETE")
        return LinkedInDone(done="The post was deleted. This can't be undone.", post_urn=post_urn)


__all__ = ["LINKEDIN", "LinkedInDone", "little", "register", "shown"]
