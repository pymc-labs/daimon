"""The company posts pass and LinkedIn's client, against the real history store as the
worker's own login, and a fake LinkedIn at the HTTP boundary (`httpx.MockTransport`). The
pass is given its key; the worker reads it through the real key home (`company_page_key`)
from a key saved as an admin saves one. Nothing waits; the clock is injected."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import httpx
import pytest
from daimon.adapters.history_sync import company_page as company_page_module
from daimon.adapters.history_sync import posts_source
from daimon.adapters.history_sync import worker as worker_module
from daimon.adapters.history_sync.company_page import (
    PAGE_SIZE,
    RETRY_DEFAULT_S,
    RETRY_MOST_S,
    CompanyPage,
    PageError,
    listing,
    plain,
)
from daimon.adapters.history_sync.posts_source import (
    OVERLAP,
    RELIST_AFTER,
    Budget,
    Renew,
    Result,
    copy_posts,
)
from daimon.adapters.history_sync.store import DRIVE, POSTS, Writer
from daimon.core import key_home
from daimon.core._models import Space
from daimon.core.history_copy import PageKey, PageKeyMissing, company_page_key
from daimon.core.stores import space_keys
from daimon.core.stores.spaces import workspace_space_id
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

from . import test_history_sync as chat
from .test_history_sync import World

world = chat.world  # the worker's store, as the chat copy's tests use it
NOW = datetime(2026, 4, 1, 9, 0, tzinfo=UTC)
ORG = "urn:li:organization:5001"
KEY = PageKey(ORG, "page-token")


def _share(n: int) -> str:
    return f"urn:li:share:{7000 + n}"


def element(
    n: int,
    words: str | None = None,
    *,
    visibility: str = "PUBLIC",
    state: str = "PUBLISHED",
    author: str = ORG,
    article: str | None = None,
    feed: str | None = "MAIN_FEED",
) -> dict[str, Any]:
    """One post as LinkedIn's posts API lists it."""
    found: dict[str, Any] = {
        "id": _share(n),
        "author": author,
        "commentary": f"Post number {n}." if words is None else words,
        "visibility": visibility,
        "lifecycleState": state,
        "publishedAt": int((NOW - timedelta(days=n)).timestamp() * 1000),
        "createdAt": int((NOW - timedelta(days=n)).timestamp() * 1000),
        "isReshareDisabledByAuthor": False,
    }
    if article is not None:
        found["content"] = {"article": {"source": "https://example.test/a", "title": article}}
    if feed is not None:
        found["distribution"] = {"feedDistribution": feed}
    return found


@dataclass
class FakeLinkedIn:
    posts: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    """Newest first, as the API lists them."""
    calls: list[httpx.Request] = field(default_factory=list[httpx.Request])
    answers: list[httpx.Response] = field(default_factory=list[httpx.Response])
    """Answers given before any listing, one per call."""

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        if self.answers:
            return self.answers.pop(0)
        start = int(request.url.params["start"])
        count = int(request.url.params["count"])
        return httpx.Response(
            200,
            json={
                "paging": {"start": start, "count": count, "total": len(self.posts)},
                "elements": self.posts[start : start + count],
            },
        )

    def starts(self) -> list[int]:
        return [int(r.url.params["start"]) for r in self.calls]


def _page(fake: FakeLinkedIn, at: datetime = NOW) -> CompanyPage:
    http = httpx.AsyncClient(transport=httpx.MockTransport(fake.handle))
    return CompanyPage(http, version="202611", clock=lambda: at)


async def _pass(
    world: World,
    fake: FakeLinkedIn,
    key: PageKey | PageKeyMissing = KEY,
    *,
    pages: int = 10,
    at: datetime = NOW,
    stop: asyncio.Event | None = None,
    renew: Renew | None = None,
) -> Result:
    async with Writer.hold(world.writer, world.tenant_id, POSTS, schema=world.schema) as writer:
        assert writer is not None
        return await copy_posts(
            writer,
            _page(fake, at),
            key,
            budget=Budget(pages),
            stop=stop or asyncio.Event(),
            clock=lambda: at,
            **({} if renew is None else {"renew": renew}),
        )


async def _stored(world: World) -> dict[str, str]:
    """Each stored post's text, by id."""
    rows = await world.rows(
        "SELECT i.ext_id, p.text FROM {s}.items i JOIN {s}.parts p"
        " ON p.tenant_id = i.tenant_id AND p.item_id = i.id WHERE i.origin = 'posts'"
    )
    return dict(rows)  # pyright: ignore[reportUnknownArgumentType]


async def _pass_row(world: World) -> tuple[str | None, bool] | None:
    """The copy's note, and whether a whole listing ended; None with no row."""
    rows = await world.rows(
        "SELECT note, complete_at IS NOT NULL FROM {s}.passes"
        " WHERE origin = 'posts' AND unit = 'posts:company'"
    )
    return None if not rows else (rows[0][0], rows[0][1])


async def test_a_listing_copies_the_public_posts_and_nothing_else(world: World) -> None:
    """Only a published, public post by the page, on its feed and with words lands: as it
    reads on the page, with an article's title. The call asks for the page's posts by when
    they were made, with the page's key, and the copy is recorded as up to date."""
    fake = FakeLinkedIn(
        [
            element(
                1, "Hello @[Acme Labs](urn:li:organization:5001) {hashtag|\\#|launch} \\(v2\\)"
            ),
            element(2, "", article="Our new paper"),
            element(3, state="DRAFT"),
            element(4, visibility="CONNECTIONS"),
            element(5, author="urn:li:organization:9"),
            element(6, feed="NONE"),
            element(7, "   "),
        ]
    )
    result = await _pass(world, fake)
    assert result.complete and result.failed is None and result.put == 2
    assert await _stored(world) == {_share(1): "Hello Acme Labs #launch (v2)", _share(2): ""}
    titles = await world.rows(f"SELECT ext_id, title, at FROM {{s}}.items WHERE ext_id = '{_share(2)}'")  # fmt: skip
    assert titles == [(_share(2), "Our new paper", NOW - timedelta(days=2))]
    assert await _pass_row(world) == (None, True)
    (call,) = fake.calls
    assert dict(call.url.params) == {
        "q": "author",
        "author": ORG,
        "count": str(PAGE_SIZE),
        "start": "0",
        "sortBy": "CREATED",
    }
    assert str(call.url).startswith("https://api.linkedin.com/rest/posts?")
    assert call.headers["authorization"] == "Bearer page-token"
    assert (call.headers["linkedin-version"], call.headers["x-restli-method"]) == (
        "202611",
        "FINDER",
    )


async def test_a_long_listing_goes_on_over_passes_and_a_deletion_skips_no_post(
    world: World,
) -> None:
    """Pass by pass, one page each, the listing goes on where it stopped; each page after
    the first reads a few posts of the one before again, so a post deleted between two
    passes moves no other post past both reads. The deleted post, shown before it went,
    stays until the next whole listing, which removes it."""
    fake = FakeLinkedIn([element(n) for n in range(250)])
    first = await _pass(world, fake, pages=1)
    assert (first.pages, first.complete) == (1, False)
    assert await _pass_row(world) == (None, False), "copying, not yet up to date"
    del fake.posts[50]
    await _pass(world, fake, pages=1)
    last = await _pass(world, fake, pages=1)
    assert last.complete and last.swept == 0
    step = PAGE_SIZE - OVERLAP
    assert fake.starts() == [0, step, 2 * step]
    stored = await _stored(world)
    assert len(stored) == 250 and _share(100) in stored, "no post was skipped"
    again = await _pass(world, fake, at=NOW + RELIST_AFTER)
    assert again.complete and again.swept == 1 and _share(50) not in await _stored(world)


async def test_edits_and_posts_gone_or_made_private_reach_the_copy(world: World) -> None:
    """A new listing starts an hour after the last ended. An edited post takes its new text
    and loses its vector; one made private goes as soon as its page is read; one deleted
    goes when the whole listing ends. A post unchanged writes nothing."""
    fake = FakeLinkedIn([element(1, "First words."), element(2), element(3)])
    await _pass(world, fake)
    async with world.sessions.begin() as s:
        await s.execute(
            text(
                f"UPDATE {world.schema}.parts SET embedding = array_fill(0.5::real, ARRAY[384])"
            )  # fmt: skip
        )
    assert (await _pass(world, fake, at=NOW + RELIST_AFTER / 2)).pages == 0, "listed just now"
    fake.posts = [element(1, "Edited words."), element(2, visibility="CONNECTIONS")]
    result = await _pass(world, fake, at=NOW + RELIST_AFTER)
    assert (result.put, result.dropped, result.swept) == (1, 1, 1)
    assert await _stored(world) == {_share(1): "Edited words."}
    assert await world.rows("SELECT embedding IS NULL FROM {s}.parts") == [(True,)]


BROKEN: dict[str, Callable[[dict[str, Any]], object]] = {
    "not an object": lambda page: [page],
    "no list of posts": lambda page: {**page, "elements": {"0": page["elements"][0]}},
    "a post without an id": lambda page: _with(page, id=None),
    "an id of another kind": lambda page: _with(page, id="urn:li:comment:1"),
    "a true id": lambda page: _with(page, id=True),
    "a visibility that is not text": lambda page: _with(page, visibility=1),
    "a true time": lambda page: _with(page, publishedAt=True),
    "a time as text": lambda page: _with(page, publishedAt="yesterday"),
    "text that is not text": lambda page: _with(page, commentary=["a"]),
    "content that is not an object": lambda page: _with(page, content="article"),
    "a paging total as text": lambda page: _paging(page, total="1"),
    "a post twice": lambda page: {**page, "elements": page["elements"] * 2},
    "an empty page that says more follow": lambda page: {**page, "elements": []},
    "a short page that says more follow": lambda page: _paging(page, total=3),
    "a total below what it lists": lambda page: _paging(page, total=0),
    "no paging": lambda page: {"elements": page["elements"]},
    "paging that is not an object": lambda page: {**page, "paging": [0, 100]},
    "a start other than asked": lambda page: _paging(page, start=5),
    "a count other than asked": lambda page: _paging(page, count=1),
    "no start": lambda page: _paging(page, start=None),
}


def _paging(page: dict[str, Any], **changed: Any) -> dict[str, Any]:
    return {**page, "paging": {**page["paging"], **changed}}


def _with(page: dict[str, Any], **changed: Any) -> dict[str, Any]:
    first = {**page["elements"][0], **changed}
    return {**page, "elements": [first, *page["elements"][1:]]}


@pytest.mark.parametrize("broken", list(BROKEN))
async def test_a_page_that_does_not_check_out_removes_nothing(world: World, broken: str) -> None:
    """Every post on a page is checked before any is used: one that is not as documented,
    or paging that is not of the page asked for or says more follow a short page, fails the
    page, and nothing is written or removed; the next pass reads it again."""
    fake = FakeLinkedIn([element(1), element(2), element(3)])
    await _pass(world, fake)
    before = await _stored(world)
    page = {"paging": {"start": 0, "count": 100, "total": 1}, "elements": [element(1, "New.")]}
    fake.answers.append(httpx.Response(200, json=BROKEN[broken](page)))
    result = await _pass(world, fake, at=NOW + RELIST_AFTER)
    assert (result.failed, result.put, result.dropped, result.swept) == ("page_failed", 0, 0, 0)
    assert await _stored(world) == before
    again = await _pass(world, fake, at=NOW + RELIST_AFTER)
    assert again.complete and fake.starts()[-2:] == [0, 0]


async def test_a_listing_that_shows_nothing_where_posts_are_stored_removes_nothing(
    world: World,
) -> None:
    fake = FakeLinkedIn([element(1), element(2)])
    await _pass(world, fake)
    fake.posts = []
    result = await _pass(world, fake, at=NOW + RELIST_AFTER)
    assert (result.failed, result.complete) == ("empty", False)
    assert set(await _stored(world)) == {_share(1), _share(2)}


async def test_the_rate_limit_is_kept_in_the_store_and_waited_out(world: World) -> None:
    """A 429 ends the pass; until its time no call is made, by this pass or a later one;
    a 429 that names no time waits an hour. A wait longer than a day, or given as a date,
    is kept whole, and outlives the copy: no key, two pages, a key for another page and
    connecting again all leave it."""
    fake = FakeLinkedIn([element(1)])
    fake.answers.append(httpx.Response(429, headers={"Retry-After": "120"}))
    limited = await _pass(world, fake)
    assert (limited.failed, limited.retry_after) == ("rate_limited", 120.0)
    waiting = await _pass(world, fake, at=NOW + timedelta(seconds=119))
    assert waiting.waiting_until == NOW + timedelta(seconds=120) and len(fake.calls) == 1
    fake.answers.append(httpx.Response(429))
    later = await _pass(world, fake, at=NOW + timedelta(seconds=120))
    assert later.retry_after == RETRY_DEFAULT_S
    assert (await _pass(world, fake, at=NOW + timedelta(minutes=30))).pages == 0
    at = NOW + timedelta(seconds=120 + RETRY_DEFAULT_S)
    done = await _pass(world, fake, at=at)
    assert done.complete and await _stored(world) == {_share(1): "Post number 1."}

    at += RELIST_AFTER
    fake.answers.append(httpx.Response(429, headers={"Retry-After": str(3 * 86400)}))
    assert (await _pass(world, fake, at=at)).retry_after == 3 * 86400
    deadline, calls = at + timedelta(days=3), len(fake.calls)
    other = PageKey("urn:li:organization:6002", "t2")
    for key in ("no_key", KEY, "two_pages", other, "no_key"):
        assert (await _pass(world, fake, key, at=deadline - timedelta(seconds=1))).pages == 0
    assert await _stored(world) == {} and len(fake.calls) == calls
    reconnected = await _pass(world, fake, at=deadline - timedelta(seconds=1))
    assert reconnected.waiting_until == deadline and len(fake.calls) == calls
    fake.answers.append(
        httpx.Response(429, headers={"Retry-After": "Thu, 01 Oct 2026 00:00:00 GMT"})
    )
    dated = await _pass(world, fake, at=deadline)
    assert dated.retry_after == (datetime(2026, 10, 1, tzinfo=UTC) - deadline).total_seconds()
    assert (await _pass(world, fake, at=datetime(2026, 9, 30, tzinfo=UTC))).pages == 0
    assert (await _pass(world, fake, at=datetime(2026, 10, 1, tzinfo=UTC))).complete
    fake.answers.append(httpx.Response(429, headers={"Retry-After": "1e300"}))
    assert (await _pass(world, fake, at=NOW + timedelta(days=700))).retry_after == RETRY_MOST_S


@pytest.mark.parametrize("status", [401, 403])
async def test_a_refused_key_stops_quietly_until_a_page_is_read_again(
    world: World, status: int
) -> None:
    """LinkedIn refusing the key keeps the copy and notes that the page needs connecting
    again; the next page read clears the note."""
    fake = FakeLinkedIn([element(1)])
    await _pass(world, fake)
    fake.answers.append(httpx.Response(status))
    refused = await _pass(world, fake, at=NOW + RELIST_AFTER)
    assert refused.failed == "sign_in"
    assert await _pass_row(world) == ("sign_in", True) and set(await _stored(world)) == {_share(1)}
    await _pass(world, fake, at=NOW + RELIST_AFTER)
    assert await _pass_row(world) == (None, True)


async def test_what_the_key_read_answers_decides_the_copy(world: World) -> None:
    """No key removes the copy and its state, then has nothing to do. Two pages remove the
    copy and say so, without picking one. A key that needs connecting again keeps the copy
    and says so. A key for another page replaces the copy. None of them calls LinkedIn."""
    fake = FakeLinkedIn([element(1)])
    await _pass(world, fake)
    calls = len(fake.calls)

    gone = await _pass(world, fake, "no_key")
    assert (gone.removed, gone.idle) == (1, False)
    assert await _stored(world) == {} and await _pass_row(world) is None
    assert (await _pass(world, fake, "no_key")).idle

    await _pass(world, fake)
    calls = len(fake.calls)
    two = await _pass(world, fake, "two_pages")
    assert (two.removed, two.failed) == (1, "two_pages")
    assert await _pass_row(world) == ("two_pages", False) and await _stored(world) == {}
    assert (await _pass(world, fake, "two_pages")).idle
    assert len(fake.calls) == calls

    back = await _pass(world, fake)
    assert back.complete and await _pass_row(world) == (None, True)
    sign_in = await _pass(world, fake, "sign_in", at=NOW + RELIST_AFTER)
    assert sign_in.failed == "sign_in" and await _pass_row(world) == ("sign_in", True)
    assert set(await _stored(world)) == {_share(1)}
    assert (await _pass(world, fake, "sign_in", at=NOW + RELIST_AFTER)).idle

    fake.posts = [element(9, author="urn:li:organization:6002")]
    other = await _pass(world, fake, PageKey("urn:li:organization:6002", "t2"), at=NOW)
    assert other.removed == 1 and set(await _stored(world)) == {_share(9)}
    assert fake.calls[-1].url.params["author"] == "urn:li:organization:6002"


async def test_an_expired_token_is_renewed_after_the_wait_or_needs_connecting_again(
    world: World,
) -> None:
    """A token past its expiry is not sent. While LinkedIn's wait holds, no renewal is
    tried. With no renewal, the page needs connecting again and the copy is kept, once; a
    renewal's new token is what the listing sends."""
    fake = FakeLinkedIn([element(1)])
    await _pass(world, fake)
    expired = PageKey(ORG, "old-token", NOW)
    renewals: list[PageKey] = []

    async def renewed(key: PageKey, *, refused: bool) -> PageKey:
        assert not refused
        renewals.append(key)
        return PageKey(ORG, "new-token", NOW + timedelta(hours=2))

    fake.answers.append(httpx.Response(429, headers={"Retry-After": "60"}))
    at = NOW + RELIST_AFTER
    await _pass(world, fake, at=at)
    calls = len(fake.calls)
    waiting = await _pass(world, fake, expired, at=at, renew=renewed)
    assert waiting.waiting_until is not None and renewals == [] and len(fake.calls) == calls

    at += timedelta(minutes=1)
    refused = await _pass(world, fake, expired, at=at)
    assert refused.failed == "sign_in" and len(fake.calls) == calls
    assert await _pass_row(world) == ("sign_in", True) and set(await _stored(world)) == {_share(1)}
    again = await _pass(world, fake, expired, at=at)
    assert again.failed == "sign_in" and len(fake.calls) == calls

    done = await _pass(world, fake, expired, at=at, renew=renewed)
    assert done.complete and renewals == [expired] and await _pass_row(world) == (None, True)
    assert fake.calls[-1].headers["authorization"] == "Bearer new-token"


async def test_the_worker_reads_with_the_key_an_admin_saved_whatever_builtin_integrations_says(
    world: World,
) -> None:
    """Through the real key home: the LinkedIn key saved in the workspace's own Space is
    the page and token the copy reads with, while `history_search` is Report only, with
    `builtin_integrations` Off. A saved key past its expiry reads nothing and asks for
    connecting again."""
    async with world.sessions.begin() as s:
        space = workspace_space_id(world.tenant_id)
        s.add(Space(id=space, tenant_id=world.tenant_id, kind="workspace", label="workspace"))
        await s.flush()
        await space_keys.save_shared_key(
            s,
            tenant_id=world.tenant_id,
            space_id=space,
            integration="linkedin",
            values={"organization": "5001", "access_token": "t" * 40},
        )
    await world.switch("history_search", "shadow")
    await world.switch("builtin_integrations", "off")
    fake = FakeLinkedIn([element(1)])
    await world.worker(at=NOW, company_page=_page(fake)).pass_once()
    assert set(await _stored(world)) == {_share(1)}
    assert [(c.url.params["author"], c.headers["authorization"]) for c in fake.calls] == [
        (ORG, f"Bearer {'t' * 40}")
    ]

    async with world.sessions.begin() as s:
        await space_keys.save_shared_key(
            s,
            tenant_id=world.tenant_id,
            space_id=space,
            integration="linkedin",
            values={"organization": "5001", "access_token": "t" * 40, "expires_at": 1},
        )
    await world.worker(at=NOW + RELIST_AFTER, company_page=_page(fake)).pass_once()
    assert len(fake.calls) == 1 and await _pass_row(world) == ("sign_in", True)


# Made-up values in shapes the code accepts; none is LinkedIn's real token shape.
_GRANT = {"organization": "5001", "client_id": "cid0123", "client_secret": "made-up-secret-01",
          "refresh_token": "made-up-refresh-0123456789"}  # fmt: skip
_OLD, _NEW = "made-up-access-0000000001", "made-up-access-0000000002"


@dataclass
class _Tokens:
    """LinkedIn's token address, faked at the transport the renewal is sent on."""

    answers: list[httpx.Response] = field(default_factory=list[httpx.Response])
    """Answers given first, one per call; then a new token each call."""
    calls: list[dict[str, str]] = field(default_factory=list[dict[str, str]])
    meanwhile: Callable[[], Any] | None = None
    """Run (awaited) when a renewal is asked, before LinkedIn answers."""

    async def handle(self, request: httpx.Request) -> httpx.Response:
        assert (request.url.host, request.url.path) == ("www.linkedin.com", "/oauth/v2/accessToken")
        self.calls.append(dict(httpx.QueryParams(request.content.decode())))
        if self.meanwhile is not None:
            await self.meanwhile()
        if self.answers:
            return self.answers.pop(0)
        return httpx.Response(
            200, json={"access_token": f"{_NEW}-{len(self.calls)}", "expires_in": 3600}
        )


async def _save_page_key(world: World, **values: Any) -> None:
    """Saves the workspace's LinkedIn key as an admin saves one, in its own Space."""
    async with world.sessions.begin() as s:
        space = workspace_space_id(world.tenant_id)
        if await s.get(Space, space) is None:
            s.add(Space(id=space, tenant_id=world.tenant_id, kind="workspace", label="workspace"))
            await s.flush()
        await space_keys.save_shared_key(
            s, tenant_id=world.tenant_id, space_id=space, integration="linkedin", values=values
        )


async def _saved_token(world: World) -> tuple[str, str] | str:
    async with world.sessions() as s:
        key = await company_page_key(s, world.tenant_id)
    return (key.organization, key.token) if isinstance(key, PageKey) else key


@pytest.fixture
async def renewing(world: World, monkeypatch: pytest.MonkeyPatch) -> _Tokens:
    """`history_search` Report only and a saved key whose token has expired, with a grant to
    renew it; LinkedIn's token address faked."""
    tokens = _Tokens()
    monkeypatch.setattr(posts_source, "TOKEN_TRANSPORT", httpx.MockTransport(tokens.handle))
    await world.switch("history_search", "shadow")
    await _save_page_key(world, **_GRANT, access_token=_OLD, expires_at=1)
    return tokens


async def _worker_pass(world: World, fake: FakeLinkedIn, at: datetime = NOW) -> str | None:
    """One worker pass, which logs no failed pass; what the posts pass logged as `failed`."""
    with capture_logs() as logs:
        await world.worker(at=at, company_page=_page(fake, at)).pass_once()
    assert not [e for e in logs if e["event"] == "history_sync.pass_failed"]
    [done] = [e for e in logs if e["event"] == "history_sync.posts_done"]
    return done["failed"]


async def test_the_worker_renews_an_expired_or_refused_token_and_saves_it_first(
    world: World, renewing: _Tokens
) -> None:
    """Through the real key home and store: an expired token is renewed with the saved
    grant, saved over the key, and the new token is what the listing sends. A token LinkedIn
    refuses (401) is renewed once and the page read again; refused again, the page needs
    connecting again, with no second renewal that pass."""
    fake = FakeLinkedIn([element(1)])
    assert await _worker_pass(world, fake) is None
    assert set(await _stored(world)) == {_share(1)}
    [asked] = renewing.calls
    assert asked == {"grant_type": "refresh_token", **{k: _GRANT[k] for k in ("client_id", "client_secret", "refresh_token")}}  # fmt: skip
    assert await _saved_token(world) == (ORG, f"{_NEW}-1")
    assert fake.calls[-1].headers["authorization"] == f"Bearer {_NEW}-1"

    fake.answers.append(httpx.Response(401))
    assert await _worker_pass(world, fake, NOW + RELIST_AFTER) is None
    assert len(renewing.calls) == 2 and await _saved_token(world) == (ORG, f"{_NEW}-2")
    assert [c.headers["authorization"] for c in fake.calls[-2:]] == [
        f"Bearer {_NEW}-1", f"Bearer {_NEW}-2"
    ]  # fmt: skip
    assert await _pass_row(world) == (None, True)

    fake.answers += [httpx.Response(401), httpx.Response(401)]
    assert await _worker_pass(world, fake, NOW + 2 * RELIST_AFTER) == "sign_in"
    assert len(renewing.calls) == 3 and await _pass_row(world) == ("sign_in", True)
    assert set(await _stored(world)) == {_share(1)}


async def test_a_403_is_not_renewed_and_a_key_with_no_grant_needs_connecting_again(
    world: World, renewing: _Tokens
) -> None:
    fake = FakeLinkedIn([element(1)])
    await _worker_pass(world, fake)
    fake.answers.append(httpx.Response(403))
    assert await _worker_pass(world, fake, NOW + RELIST_AFTER) == "sign_in"
    assert len(renewing.calls) == 1

    await _save_page_key(world, organization="5001", access_token=_OLD)
    fake.answers.append(httpx.Response(401))
    assert await _worker_pass(world, fake, NOW + 2 * RELIST_AFTER) == "sign_in"
    assert len(renewing.calls) == 1 and set(await _stored(world)) == {_share(1)}


async def test_a_renewal_that_fails_or_finds_another_page_removes_nothing(
    world: World, renewing: _Tokens
) -> None:
    """LinkedIn failing to renew ends the pass with the copy kept and nothing noted; the
    next pass tries again. A key saved for another page while the renewal ran ends the pass
    the same way, and the renewal's token is not saved over it. A grant LinkedIn says has
    ended needs connecting again."""
    fake = FakeLinkedIn([element(1)])
    await _worker_pass(world, fake)
    await _save_page_key(world, **_GRANT, access_token=_OLD, expires_at=1)
    calls = len(fake.calls)

    renewing.answers.append(httpx.Response(503))
    assert await _worker_pass(world, fake, NOW + RELIST_AFTER) == "renewal_failed"
    assert len(fake.calls) == calls and await _pass_row(world) == (None, True)

    async def another_page() -> None:
        renewing.meanwhile = None
        await _save_page_key(world, **{**_GRANT, "organization": "6002"}, access_token=_OLD)

    renewing.meanwhile = another_page
    assert await _worker_pass(world, fake, NOW + RELIST_AFTER) == "key_changed"
    assert len(fake.calls) == calls and await _pass_row(world) == (None, True)
    assert set(await _stored(world)) == {_share(1)}
    assert await _saved_token(world) == ("urn:li:organization:6002", _OLD)

    await _save_page_key(world, **_GRANT, access_token=_OLD, expires_at=1)
    renewing.answers.append(httpx.Response(400, json={"error": "invalid_grant"}))
    assert await _worker_pass(world, fake, NOW + RELIST_AFTER) == "sign_in"
    assert await _pass_row(world) == ("sign_in", True) and set(await _stored(world)) == {_share(1)}


async def test_a_key_removed_while_its_renewal_runs_is_never_used(
    world: World, renewing: _Tokens
) -> None:
    """Removed while LinkedIn renews its token: the renewal is never saved or used, nothing
    is listed, and the pass ends quietly with the copy kept (`token_renewal.REMOVED` ends it
    as a change of key does). The next pass, with no key, removes the copy."""
    fake = FakeLinkedIn([element(1)])
    await _save_page_key(world, **_GRANT, access_token=_OLD)
    await _worker_pass(world, fake)
    await _save_page_key(world, **_GRANT, access_token=_OLD, expires_at=1)
    calls = len(fake.calls)

    async def removed() -> None:
        renewing.meanwhile = None
        async with world.sessions.begin() as s:
            await s.execute(
                text(
                    "DELETE FROM agent_mcp_credentials WHERE tenant_id = :tenant "
                    "AND mcp_server_url = :target"
                ),
                {"tenant": world.tenant_id, "target": space_keys.integration_target("linkedin")},
            )

    renewing.meanwhile = removed
    assert await _worker_pass(world, fake, NOW + RELIST_AFTER) == "key_changed"
    assert len(renewing.calls) == 1 and len(fake.calls) == calls
    assert set(await _stored(world)) == {_share(1)} and await _saved_token(world) == "no_key"
    await _worker_pass(world, fake, NOW + RELIST_AFTER)
    assert await _stored(world) == {}


@dataclass
class _AfterFirstPage:
    """The company page client, running `then` once its first page is listed."""

    real: Any
    then: Callable[[], Any]
    pages: int = 0

    async def posts(self, key: PageKey, start: int, count: int = PAGE_SIZE) -> Any:
        listed = await self.real.posts(key, start, count)
        self.pages += 1
        if self.pages == 1:
            await self.then()
        return listed


@pytest.mark.parametrize(
    ("unreadable", "failed"),
    [(False, "key_changed"), (True, "renewal_failed")],
    ids=["removed", "unreadable"],
)
async def test_a_key_removed_or_unreadable_between_two_pages_stops_the_next(
    world: World, renewing: _Tokens, monkeypatch: pytest.MonkeyPatch, unreadable: bool,
    failed: str,
) -> None:  # fmt: skip
    """The key is read again before each page (core's rule, `recheck`). Removed after the
    first page, the second is never asked for and the pass ends without sweeping the posts
    missing from the unfinished listing; the next pass, with no key, removes the copy, as
    for any key removed. A key store that can't be read then is no removal: the pass ends
    to be tried again, again without the sweep."""
    fake = FakeLinkedIn([element(n) for n in range(1, PAGE_SIZE + 11)])
    await _save_page_key(world, **_GRANT, access_token=_OLD)

    async def broken(*args: Any, **kwargs: Any) -> Any:
        raise OSError("the database is restarting")

    async def meanwhile() -> None:
        if unreadable:
            monkeypatch.setattr(key_home, "workspace_page_key", broken)
            return
        async with world.sessions.begin() as s:
            await s.execute(
                text(
                    "DELETE FROM agent_mcp_credentials WHERE tenant_id = :tenant "
                    "AND mcp_server_url = :target"
                ),
                {"tenant": world.tenant_id, "target": space_keys.integration_target("linkedin")},
            )

    page = cast(CompanyPage, _AfterFirstPage(_page(fake), meanwhile))
    with capture_logs() as logs:
        await world.worker(at=NOW, company_page=page).pass_once()
    [done] = [e for e in logs if e["event"] == "history_sync.posts_done"]
    assert done["failed"] == failed and len(fake.calls) == 1, "the second page never asked"
    assert len(await _stored(world)) == PAGE_SIZE and renewing.calls == []
    if not unreadable:
        await _worker_pass(world, fake, NOW + RELIST_AFTER)
        assert await _stored(world) == {}


async def test_another_page_s_key_replaces_the_copy_only_once_its_first_read_succeeds(
    world: World, renewing: _Tokens
) -> None:
    """The copy is page A's, and the key read is page B's, expired. A key saved for A again
    while B's renewal runs ends the pass with A's posts and state kept; so does B's first
    read failing. Only once B's first page is read is A's copy replaced."""
    fake = FakeLinkedIn([element(1)])
    await _save_page_key(world, **_GRANT, access_token=_OLD)
    await _worker_pass(world, fake)
    other = {**_GRANT, "organization": "6002"}
    await _save_page_key(world, **other, access_token=_OLD, expires_at=1)
    calls = len(fake.calls)

    async def page_a_again() -> None:
        renewing.meanwhile = None
        await _save_page_key(world, **_GRANT, access_token=_OLD)

    renewing.meanwhile = page_a_again
    assert await _worker_pass(world, fake, NOW + RELIST_AFTER) == "key_changed"
    assert len(fake.calls) == calls and await _pass_row(world) == (None, True)
    assert set(await _stored(world)) == {_share(1)}
    assert await _saved_token(world) == (ORG, _OLD)

    await _save_page_key(world, **other, access_token=_OLD, expires_at=1)
    fake.answers.append(httpx.Response(500))
    assert await _worker_pass(world, fake, NOW + RELIST_AFTER) == "page_failed"
    assert await _pass_row(world) == (None, True) and set(await _stored(world)) == {_share(1)}

    fake.posts = [element(9, author="urn:li:organization:6002")]
    assert await _worker_pass(world, fake, NOW + RELIST_AFTER) is None
    assert set(await _stored(world)) == {_share(9)}
    assert fake.calls[-1].url.params["author"] == "urn:li:organization:6002"


async def test_a_stop_ends_the_pass_between_pages(world: World) -> None:
    fake = FakeLinkedIn([element(n) for n in range(150)])
    stop = asyncio.Event()
    stop.set()
    result = await _pass(world, fake, stop=stop)
    assert result.stopped and fake.calls == []


# --- the worker -----------------------------------------------------------------------


@dataclass
class _Keys:
    answer: PageKey | PageKeyMissing | Exception = KEY
    asked: int = 0

    async def __call__(self, session: AsyncSession, tenant_id: Any) -> PageKey | PageKeyMissing:
        del session, tenant_id
        self.asked += 1
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


async def test_posts_are_copied_only_while_history_search_is_report_only_or_on(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A copy kept for Spaces alone never reads the key or calls LinkedIn, and removes the
    posts copy. A key that cannot be read removes nothing."""
    fake = FakeLinkedIn([element(1)])
    keys = _Keys()
    await world.switch("spaces", "on")
    await world.switch("history_search", "shadow")
    await world.worker(at=NOW, company_page=_page(fake), page_key=keys).pass_once()
    assert set(await _stored(world)) == {_share(1)} and keys.asked == 1

    keys.answer = RuntimeError("the key store is down")
    await world.worker(at=NOW + RELIST_AFTER, company_page=_page(fake), page_key=keys).pass_once()
    assert set(await _stored(world)) == {_share(1)}

    await world.switch("history_search", "off")
    keys.answer = KEY
    calls, asked = len(fake.calls), keys.asked
    worker = world.worker(at=NOW + RELIST_AFTER, company_page=_page(fake), page_key=keys)
    await worker.pass_once()
    assert (len(fake.calls), keys.asked) == (calls, asked)
    assert await _stored(world) == {} and await _pass_row(world) is None
    await worker.pass_once()  # finds nothing left
    with capture_logs() as logs:
        await worker.pass_once()
    assert "history_sync.posts_done" not in [e["event"] for e in logs], "no posts pass ran"


async def test_the_meaning_pass_embeds_posts_under_their_own_lock(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The meaning pass takes each source in turn, posts before Drive, each under its own
    meaning lock."""
    seen: list[str] = []

    async def embed(vectors: Any, *_args: Any, **_kwargs: Any) -> _Embedded:
        if vectors.tenant_id == world.tenant_id:
            seen.append(vectors.origin)
        return _Embedded()

    monkeypatch.setattr(worker_module, "embed_windows", embed)
    monkeypatch.setattr(worker_module, "embedding_wanted", _yes)
    await world.worker(embedder=object(), embed_cap=10).embed_once()  # pyright: ignore[reportArgumentType]
    assert seen == ["discord", "meetings", POSTS, DRIVE]


@dataclass
class _Embedded:
    windows: int = 0
    refused: int = 0
    stopped: bool = False


async def _yes(*_args: Any) -> bool:
    return True


# --- the client -----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("said", "reads"),
    [
        ("Plain words.", "Plain words."),
        ("Thanks @[Ana Diaz](urn:li:person:abc123)!", "Thanks Ana Diaz!"),
        ("{hashtag|\\#|data} and {hashtag|#|ai}", "#data and #ai"),
        ("Escaped \\[x\\] \\@home \\\\ \\_", "Escaped [x] @home \\ _"),
    ],
)
def test_a_post_reads_as_it_does_on_the_page(said: str, reads: str) -> None:
    assert plain(said) == reads


@pytest.mark.parametrize(
    "address",
    [
        "http://api.linkedin.com/rest",
        "https://api.example.test/rest",
        "https://api.linkedin.com.example.test/rest",
        "https://api.linkedin.com:8443/rest",
        "https://user@evil.example.test/rest",
    ],
    ids=["plain-http", "another-host", "suffixed-host", "another-port", "userinfo-host"],
)
async def test_the_token_goes_to_linkedin_s_https_api_alone(
    monkeypatch: pytest.MonkeyPatch, address: str
) -> None:
    """A request anywhere but HTTPS to LinkedIn's API host is refused before the token is
    put on it, and nothing is sent. A client that follows redirects is refused outright."""
    fake = FakeLinkedIn([element(1)])
    monkeypatch.setattr(company_page_module, "POSTS_URL", address)
    with pytest.raises(PageError):
        await _page(fake).posts(KEY, 0)
    assert fake.calls == []
    with pytest.raises(ValueError):
        CompanyPage(httpx.AsyncClient(follow_redirects=True), version="202611")


def test_a_page_ends_when_it_holds_fewer_posts_than_asked_or_reaches_the_total() -> None:
    def page(start: int, count: int, n: int, total: int | None) -> dict[str, Any]:
        paging = {"start": start, "count": count} | ({} if total is None else {"total": total})
        return {"paging": paging, "elements": [element(i) for i in range(n)]}

    assert not listing(page(0, 100, 100, 200), ORG, 0, 100).last
    assert not listing(page(0, 100, 100, None), ORG, 0, 100).last
    assert listing(page(100, 100, 100, 200), ORG, 100, 100).last
    assert listing(page(0, 100, 1, None), ORG, 0, 100).last
    assert listing(page(0, 100, 1, 1), ORG, 0, 100).last
    assert listing(page(0, 100, 0, None), ORG, 0, 100).last
    with pytest.raises(PageError):
        listing(page(0, 2, 3, None), ORG, 0, 2)
