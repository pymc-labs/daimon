"""The company page's posts, as LinkedIn's posts API lists them.

One call: the page's posts, newest first by when they were made, `PAGE_SIZE` at a time
(`GET <url>/posts?q=author`). Each page is checked whole before any of it is used: a page
that does not match what the API documents raises `PageError`, and nothing on it is used.
Its paging must be of the page asked for (the same `start` and `count`) and agree with what
it lists: a page that lists fewer posts than asked for while its `total` says more follow
is refused, so only paging that agrees with itself ends a listing.
A post is kept only when it is published, public, shown on the page's feed, by the page,
and has words; its text is made plain (a mention becomes the name it shows, a hashtag its
`#word`). Comments, reactions and the people behind them are never asked for.

The bearer token goes to LinkedIn's API alone: its address is `POSTS_URL`, fixed in code, and
each request is checked to be HTTPS to `POSTS_HOST` before the token is put on it. Redirects
are never followed. Neither a token nor an answer's body is ever logged or put in an error.
"""

from __future__ import annotations

import math
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any, Final, cast

import httpx
from daimon.adapters.history_sync.store import Post
from daimon.core.history_copy import PageKey

POSTS_URL: Final = "https://api.linkedin.com/rest"
"""LinkedIn's REST API, the only address the page's token is sent to."""
POSTS_HOST: Final = "api.linkedin.com"
PAGE_SIZE = 100
"""The most posts one page lists."""
RETRY_DEFAULT_S = 60 * 60.0
"""How long to wait after a 429 that says no time."""
RETRY_MOST_S = 365 * 24 * 60 * 60.0
"""The longest wait a 429 is taken at: a year. No rate limit asks for longer, and a wait
past it is held at it rather than at a time the store can't keep."""

_POST = re.compile(r"urn:li:(?:share|ugcPost):\d{1,30}")
_MENTION = re.compile(r"@\[((?:\\.|[^\]\\])*)\]\(urn:li:[A-Za-z]+:[^)\s]*\)")
_HASHTAG = re.compile(r"\{hashtag\|\\?#\|((?:\\.|[^}\\])*)\}")
_ESCAPED = re.compile(r"\\([\\|{}@\[\]()<>#*_~])")


class PageError(Exception):
    """The page's posts could not be listed, or a page did not check out. The text never
    carries an answer's body."""


class RateLimited(PageError):
    """LinkedIn asked for no calls for `retry_after` seconds."""

    def __init__(self, retry_after: float) -> None:
        super().__init__("LinkedIn's rate limit was reached")
        self.retry_after = retry_after


class ReconnectNeeded(PageError):
    """LinkedIn refused the page's key (401 or 403): it needs connecting again."""


class TokenRefused(ReconnectNeeded):
    """LinkedIn refused the key's token itself (401), which a renewal may mend; a 403 (the
    key may not read the page) is `ReconnectNeeded` alone."""


@dataclass(frozen=True, slots=True)
class Listing:
    """One page of the company page's posts."""

    posts: tuple[Post, ...]
    """The posts on it that are copied."""
    others: tuple[str, ...]
    """The posts on it that are not: not published, not public, not on the page's feed,
    by someone else, or without words."""
    last: bool
    """No page follows."""


class CompanyPage:
    """LinkedIn's posts API, for every workspace's page."""

    def __init__(
        self,
        http: httpx.AsyncClient,
        *,
        version: str,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        if http.follow_redirects:
            raise ValueError("the company page's client must not follow redirects")
        self._http = http
        self._version = version
        self._clock = clock

    async def posts(self, key: PageKey, start: int, count: int = PAGE_SIZE) -> Listing:
        """The page's posts from the `start`th (from 0), at most `count`."""
        url = _linkedin(f"{POSTS_URL}/posts")
        try:
            resp = await self._http.get(
                url,
                params={
                    "q": "author",
                    "author": key.organization,
                    "count": count,
                    "start": start,
                    "sortBy": "CREATED",
                },
                headers={
                    "Authorization": f"Bearer {key.token}",
                    "Linkedin-Version": self._version,
                    "X-Restli-Protocol-Version": "2.0.0",
                    "X-RestLi-Method": "FINDER",
                },
            )
        except httpx.HTTPError as err:
            raise PageError("LinkedIn did not answer") from err
        if resp.status_code == 429:
            raise RateLimited(retry_after(resp, self._clock))
        if resp.status_code == 401:
            raise TokenRefused("LinkedIn refused the company page's key")
        if resp.status_code == 403:
            raise ReconnectNeeded("LinkedIn refused the company page's key")
        if resp.status_code != 200:
            raise PageError(f"LinkedIn answered {resp.status_code}")
        try:
            body = resp.json()
        except ValueError:
            raise PageError("LinkedIn's answer is not JSON") from None
        return listing(body, key.organization, start, count)


def _linkedin(address: str) -> httpx.URL:
    """`address`, only when it is HTTPS to LinkedIn's API host; `PageError` before any token
    is put on a request to anywhere else."""
    url = httpx.URL(address)
    if url.scheme != "https" or url.host != POSTS_HOST or url.port not in (None, 443):
        raise PageError("the posts address is not LinkedIn's API")
    return url


def listing(body: object, organization: str, start: int, count: int) -> Listing:
    """One page of posts, checked whole; raises `PageError` when any of it is not as the
    API documents it."""
    if not isinstance(body, dict):
        raise PageError("the page is not an object")
    page = cast("dict[str, Any]", body)
    elements = page.get("elements")
    if not isinstance(elements, list):
        raise PageError("the page has no list of posts")
    rows = cast("list[Any]", elements)
    if len(rows) > count:
        raise PageError("the page lists more posts than asked for")
    total = _paging_total(page.get("paging"), start, count)
    if total is not None and start + len(rows) > total:
        raise PageError("the page lists more posts than its total")
    if total is not None and len(rows) < count and start + len(rows) < total:
        raise PageError("a short page says more posts follow")
    posts: list[Post] = []
    others: list[str] = []
    seen: set[str] = set()
    for row in rows:
        post_id, post = _post(row, organization)
        if post_id in seen:
            raise PageError("the page lists a post twice")
        seen.add(post_id)
        if post is None:
            others.append(post_id)
        else:
            posts.append(post)
    last = len(rows) < count or (total is not None and start + len(rows) >= total)
    return Listing(tuple(posts), tuple(others), last)


def _paging_total(paging: object, start: int, count: int) -> int | None:
    """The page's `total`, None when it gives none; raises `PageError` unless its paging is
    of the page asked for."""
    if not isinstance(paging, dict):
        raise PageError("the page has no paging")
    found = cast("dict[str, Any]", paging)
    for name in ("start", "count", "total"):
        value = found.get(name)
        if value is not None and not _whole(value):
            raise PageError(f"the page's paging {name} is not a number")
    if found.get("start") != start or found.get("count") != count:
        raise PageError("the page's paging is not of the page asked for")
    total = found.get("total")
    return None if total is None else int(total)


def _whole(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _post(row: object, organization: str) -> tuple[str, Post | None]:
    """A listed post's id, and the post when it is copied."""
    if not isinstance(row, dict):
        raise PageError("a post is not an object")
    found = cast("dict[str, Any]", row)
    post_id = found.get("id")
    if not isinstance(post_id, str) or not _POST.fullmatch(post_id):
        raise PageError("a post has no id")
    texts = {name: found.get(name) for name in ("author", "lifecycleState", "visibility")}
    texts["commentary"] = found.get("commentary", "")
    if not all(isinstance(value, str) for value in texts.values()):
        raise PageError("a post's author, state, visibility or text is not text")
    times = {name: found.get(name) for name in ("publishedAt", "createdAt")}
    if any(value is not None and not _whole(value) for value in times.values()):
        raise PageError("a post's time is not a number")
    title = _title(found.get("content"))
    feed = _feed(found.get("distribution"))
    published = times["publishedAt"] if times["publishedAt"] is not None else times["createdAt"]
    text = plain(cast("str", texts["commentary"]))
    if (
        texts["lifecycleState"] != "PUBLISHED"
        or texts["visibility"] != "PUBLIC"
        or texts["author"] != organization
        or feed == "NONE"
        or published is None
        or not (text or title)
    ):
        return post_id, None
    at = datetime.fromtimestamp(cast("int", published) / 1000, UTC)
    return post_id, Post(post_id, at, title, text)


def _title(content: object) -> str:
    """The title of the article a post shares; empty when it shares none."""
    if content is None:
        return ""
    if not isinstance(content, dict):
        raise PageError("a post's content is not an object")
    article = cast("dict[str, Any]", content).get("article")
    if article is None:
        return ""
    if not isinstance(article, dict):
        raise PageError("a post's article is not an object")
    title = cast("dict[str, Any]", article).get("title", "")
    if not isinstance(title, str):
        raise PageError("a post's article title is not text")
    return title.strip()


def _feed(distribution: object) -> str | None:
    if distribution is None:
        return None
    if not isinstance(distribution, dict):
        raise PageError("a post's distribution is not an object")
    feed = cast("dict[str, Any]", distribution).get("feedDistribution")
    if feed is not None and not isinstance(feed, str):
        raise PageError("a post's feed distribution is not text")
    return feed


def plain(commentary: str) -> str:
    """A post's text as it reads on the page: a mention as the name it shows, a hashtag as
    `#word`, and no escapes."""
    text = _MENTION.sub(lambda m: m.group(1), commentary)
    text = _HASHTAG.sub(lambda m: "#" + m.group(1), text)
    return _ESCAPED.sub(lambda m: m.group(1), text).strip()


def retry_after(
    resp: httpx.Response, clock: Callable[[], datetime], default: float = RETRY_DEFAULT_S
) -> float:
    """The seconds a 429 asks for, as seconds or as a date, whole up to `RETRY_MOST_S`;
    `default` (an hour) when it says none that can be read."""
    said = resp.headers.get("retry-after", "").strip()
    try:
        wait = float(said)
    except ValueError:
        try:
            when = cast("datetime", parsedate_to_datetime(said))
        except (TypeError, ValueError, IndexError):
            return default
        if when.tzinfo is None:
            when = when.replace(tzinfo=UTC)
        wait = (when - clock()).total_seconds()
    if math.isnan(wait):
        return default
    return min(max(wait, 0.0), RETRY_MOST_S)


__all__ = [
    "PAGE_SIZE",
    "POSTS_HOST",
    "POSTS_URL",
    "RETRY_DEFAULT_S",
    "RETRY_MOST_S",
    "CompanyPage",
    "Listing",
    "PageError",
    "RateLimited",
    "ReconnectNeeded",
    "TokenRefused",
    "listing",
    "plain",
    "retry_after",
]
