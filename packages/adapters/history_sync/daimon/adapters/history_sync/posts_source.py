"""Copying the public posts of a workspace's company page into the history store.

The copy is of the workspace's one company page (`history_copy.company_page_key`), under
one unit (`POSTS_UNIT`) that every place finds. Its state is kept in that unit: where the
listing under way is, which page the copy is of, when its last whole listing ended, and
its marks (`sign_in`, `two_pages`). LinkedIn's rate limit is the workspace's, not the
copy's: its deadline is kept apart, in the unit `WAIT_UNIT`, which removing the copy never
touches.

Each pass, by what the key read answered:

- No key: the copy and its state are removed; nothing is read.
- Two pages: the copy is removed and the unit notes `two_pages`, so `history_status` says
  why nothing is copied; nothing is read and no page is picked.
- Connect again: the unit notes `sign_in`; the copy is kept, and is hidden once older than
  its bound; nothing is read.
- A key: a copy of another page is removed once this page's first read succeeds, so a
  renewal or a read that fails before then leaves it as it was. A token past its expiry is
  renewed
  (`renew`, `history_copy.renew_page_key`) after LinkedIn's wait and the relist time are
  checked and before any listing; a token LinkedIn refuses (401) is renewed once and the
  page read again with the new one. At most one renewal is tried a pass. A key that can't be
  renewed notes `sign_in`, as LinkedIn refusing the key does. A key saved meanwhile for
  another page (`ConnectionChanged`) ends the pass with nothing removed or noted, and the
  next pass reads the key saved now; a renewal that fails otherwise ends the pass the same
  way, and the next pass tries again. Then the page's posts are listed, newest
  first by when they were made, at most `Budget.pages` pages a pass; the next pass goes on
  where this one stopped. Before each page is asked for, the key is read again by core's
  one rule (`page_recheck`, `token_renewal.current`: renewed first when due): a key removed or
  saved for another page meanwhile ends the pass as above, and so does one that can't be
  read; neither sweeps the posts missing from the unfinished listing, and what the pages
  already read changed stays. Each page after the first starts `OVERLAP` posts before the
  previous one ended, so a post deleted between two reads moves no other post past both.
  Each post on a page is stored when it is copied (`company_page`), replacing an edited
  copy, or removed when it is no longer copied (not public, not published, or without
  words). When the last page is read, the stored posts the whole listing did not show are
  removed (`sweep_posts`) and the copy is recorded as up to date. A new listing starts
  `RELIST_AFTER` later.

A page that does not check out ends the pass and removes nothing; the next pass reads it
again. A whole listing that shows no post while posts are stored removes nothing, nor does
one that runs past `MOST_PAGES` pages; each starts again. LinkedIn's rate limit ends the
pass at once; the time to wait is kept in the store, whole (`company_page.RETRY_MOST_S`
bounds it at a year), and no call is made for the workspace before then, by this worker or
another: not after the copy is removed for no key or two pages, not after a key for
another page, and not after LinkedIn is connected again. A key LinkedIn refuses stops the
copy quietly and shows in `history_status` as needing to be connected again, until a page
is read again.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Literal, Protocol

import httpx
from daimon.adapters.history_sync.company_page import (
    PAGE_SIZE,
    Listing,
    PageError,
    RateLimited,
    ReconnectNeeded,
    TokenRefused,
)
from daimon.adapters.history_sync.store import DropWhy, Post
from daimon.core.history_copy import POSTS_UNIT, PageKey, PageKeyMissing, renew_page_key
from daimon.core.token_renewal import ConnectionChanged
from daimon.core.vendor_calls import Refused
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

LISTING = POSTS_UNIT
"""The unit of the copy, which also keeps its state."""
WAIT_UNIT = "posts:"
"""The unit that keeps only the workspace's LinkedIn deadline (`until`): no post is stored
under it, no read names it, and removing the copy leaves it."""
RELIST_AFTER = timedelta(hours=1)
"""How long after a whole listing ends the next one starts."""
MOST_PAGES = 500
"""The most pages one whole listing reads; past them it removes nothing and starts again."""
OVERLAP = 5
"""How many posts each page after the first reads again from the previous one."""
STEP = PAGE_SIZE - OVERLAP
_POSITION = ("start", "started", "seen")
_KEPT = ("page", "done_at")
_MARKS = ("sign_in", "two_pages")


TOKEN_TRANSPORT: httpx.AsyncBaseTransport | None = None
"""What a renewal of the page key's token is sent on: None is httpx's own. A test puts its
fake LinkedIn here."""


class Renew(Protocol):
    """A renewal of the page key's token (`history_copy.renew_page_key`): the key with a
    token to use, or `"sign_in"` when it can't be renewed and the page needs connecting
    again. `refused`: LinkedIn just refused the token. Raises `ConnectionChanged` when the
    key saved now is for another page, and `Refused` when it can't be renewed now."""

    async def __call__(self, key: PageKey, *, refused: bool) -> PageKey | Literal["sign_in"]: ...


async def no_renewal(key: PageKey, *, refused: bool) -> Literal["sign_in"]:
    """No renewal: a token past its expiry, or refused, needs connecting again."""
    del key, refused
    return "sign_in"


async def as_given(key: PageKey, *, refused: bool) -> PageKey:
    """No recheck: the key as given. The worker rechecks with `page_recheck`."""
    del refused
    return key


def page_renewal(sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> Renew:
    """The workspace's renewal of its page key, through the key home and LinkedIn."""

    async def renew(key: PageKey, *, refused: bool) -> PageKey | Literal["sign_in"]:
        return await renew_page_key(
            sessions, tenant_id, key, refused=refused, transport=TOKEN_TRANSPORT
        )

    return renew


def page_recheck(sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> Renew:
    """The workspace's page key read again before a page, by core's one rule
    (`page_renewal` with `refused` False: `token_renewal.current`, renewed first when due).
    A key made by hand (`PageKey.saved` None) has no saved copy to read again and is used
    as given."""
    renew = page_renewal(sessions, tenant_id)

    async def recheck(key: PageKey, *, refused: bool) -> PageKey | Literal["sign_in"]:
        del refused
        return key if key.saved is None else await renew(key, refused=False)

    return recheck


class _Skip(Exception):
    """The pass ends here with nothing removed or noted, for `failed`."""

    def __init__(self, failed: str) -> None:
        super().__init__(failed)
        self.failed = failed


async def _renewed(renew: Renew, key: PageKey, *, refused: bool) -> PageKey:
    """The key with a renewed token, or the pass ends: `ReconnectNeeded` when the page needs
    connecting again, `_Skip` when the key changed or can't be renewed now."""
    try:
        found = await renew(key, refused=refused)
    except ConnectionChanged:
        raise _Skip("key_changed") from None
    except Refused:
        raise _Skip("renewal_failed") from None
    if not isinstance(found, PageKey):
        raise ReconnectNeeded("the company page's key can't be renewed")
    if found.organization != key.organization:
        raise _Skip("key_changed")
    return found


class Api(Protocol):
    """What the pass asks LinkedIn (`company_page.CompanyPage`)."""

    async def posts(self, key: PageKey, start: int, count: int = PAGE_SIZE) -> Listing: ...


class Store(Protocol):
    """What the pass asks the store (`store.Writer`, holding the posts lock)."""

    async def stamp(self) -> int: ...

    async def cursors(self) -> dict[str, dict[str, Any]]: ...

    async def save_state(self, unit: str, state: Mapping[str, Any]) -> None: ...

    async def end_pass(
        self, unit: str, *, pass_stamp: int, complete: bool, started: datetime, note: str | None
    ) -> None: ...

    async def drop_unit(self, unit: str, *, why: DropWhy) -> int: ...

    async def put_post(self, unit: str, post: Post) -> bool: ...

    async def drop_post(self, post_id: str) -> bool: ...

    async def posts_kept(self, unit: str) -> int: ...

    async def posts_listed(self, unit: str, post_ids: Sequence[str], *, fresh: bool) -> None: ...

    async def sweep_posts(self, unit: str) -> int: ...


@dataclass(slots=True)
class Budget:
    """What one pass may read for one workspace."""

    pages: int
    used: int = 0

    def pages_left(self) -> bool:
        return self.used < self.pages


@dataclass(slots=True)
class Result:
    pages: int = 0
    put: int = 0
    dropped: int = 0
    """Posts removed because the page shows them as no longer copied."""
    swept: int = 0
    """Posts removed because a whole listing did not show them."""
    removed: int = 0
    """Posts removed with the whole copy: no key, two pages, or another page."""
    complete: bool = False
    """The whole listing was read to its end in this pass."""
    stopped: bool = False
    failed: str | None = None
    retry_after: float | None = None
    """Set with `failed == "rate_limited"`: seconds to make no call for the workspace."""
    waiting_until: datetime | None = None
    """Set when the pass made no call because LinkedIn asked to wait until then."""
    idle: bool = False
    """With no key to read with: the pass found nothing to change, so another pass with the
    same answer has nothing to do."""


class _Halt(Exception):
    """The pass ends here, for a reason already in the result."""


@dataclass(slots=True)
class _State:
    """The state kept in the unit `LISTING`, saved together."""

    writer: Store
    position: dict[str, Any] = field(default_factory=dict[str, Any])
    kept: dict[str, Any] = field(default_factory=dict[str, Any])
    marks: dict[str, Any] = field(default_factory=dict[str, Any])
    found: bool = False
    """The store kept any state for the copy."""
    wait: datetime | None = None
    """The workspace's LinkedIn deadline, kept in `WAIT_UNIT`: no call before it."""

    @classmethod
    async def load(cls, writer: Store) -> _State:
        cursors = await writer.cursors()
        wait = _when("until", cursors.get(WAIT_UNIT, {}))
        state = cursors.get(LISTING)
        if state is None:
            return cls(writer, wait=wait)
        return cls(
            writer,
            {k: state[k] for k in _POSITION if k in state},
            {k: state[k] for k in _KEPT if k in state},
            {k: state[k] for k in _MARKS if k in state},
            found=True,
            wait=wait,
        )

    async def save(self) -> None:
        await self.writer.save_state(LISTING, {**self.position, **self.kept, **self.marks})

    async def wait_until(self, until: datetime) -> None:
        """Make no call before `until`, nor before a later deadline already kept."""
        self.wait = max(until, self.wait or until)
        await self.writer.save_state(WAIT_UNIT, {"until": self.wait.isoformat()})


def _when(name: str, within: Mapping[str, Any]) -> datetime | None:
    said = within.get(name)
    try:
        return datetime.fromisoformat(said) if isinstance(said, str) else None
    except ValueError:
        return None


async def copy_posts(
    writer: Store,
    page: Api | None,
    key: PageKey | PageKeyMissing,
    *,
    budget: Budget,
    stop: asyncio.Event,
    clock: Callable[[], datetime],
    renew: Renew = no_renewal,
    recheck: Renew = as_given,
) -> Result:
    """One bounded pass for one workspace; never raises for LinkedIn's failures. `recheck`
    reads the key again before each page (`refused` False: `page_renewal`)."""
    result = Result()
    state = await _State.load(writer)
    try:
        if not isinstance(key, PageKey):
            await _no_key(writer, key, state, clock, result)
            return result
        replacing = state.kept.get("page") not in (None, key.organization)
        if replacing:
            # The copy is another page's. It goes only once this page's first read succeeds
            # (`_listing`): a renewal that finds the key changed again, or a read that fails,
            # leaves it as it was, and each store call commits alone.
            state = _State(writer, wait=state.wait)
        if state.marks.pop("two_pages", None):
            await _note(writer, clock, None)
            await state.save()
        waiting = state.wait
        if waiting is not None and clock() < waiting:
            result.waiting_until = waiting
            return result
        if page is None:
            return result
        done = _when("done_at", state.kept)
        if not state.position and done is not None and clock() - done < RELIST_AFTER:
            return result
        once: Renew | None = renew
        if key.expires_at is not None and clock() >= key.expires_at:
            key, once = await _renewed(renew, key, refused=False), None
        await _listing(
            writer, page, key, budget, stop, clock, result, state, once, recheck, replacing
        )
    except _Halt:
        pass
    except _Skip as skip:
        result.failed = skip.failed
    except RateLimited as err:
        result.failed, result.retry_after = "rate_limited", err.retry_after
        await state.wait_until(clock() + timedelta(seconds=err.retry_after))
    except ReconnectNeeded:
        result.failed = "sign_in"
        if not state.marks.get("sign_in"):
            await _sign_in(writer, clock, state, needed=True)
    except PageError:
        result.failed = "page_failed"
    if result.failed is None and result.pages and state.marks.get("sign_in"):
        await _sign_in(writer, clock, state, needed=False)
    return result


async def _no_key(
    writer: Store,
    why: PageKeyMissing,
    state: _State,
    clock: Callable[[], datetime],
    result: Result,
) -> None:
    if why == "sign_in":
        result.failed = "sign_in"
        if state.marks.get("sign_in"):
            result.idle = True
        else:
            await _sign_in(writer, clock, state, needed=True)
        return
    if why == "two_pages" and state.marks.get("two_pages"):
        result.idle = True
        return
    result.removed += await writer.drop_unit(LISTING, why="left_out")
    if why == "no_key":
        result.idle = not state.found and not result.removed
        return
    result.failed = "two_pages"
    await _note(writer, clock, "two_pages")
    await _State(writer, marks={"two_pages": True}, wait=state.wait).save()


async def _note(writer: Store, clock: Callable[[], datetime], note: str | None) -> None:
    """Say in the copy's status why it stopped (`sign_in`, `two_pages`), or that it goes
    on."""
    await writer.end_pass(
        LISTING, pass_stamp=await writer.stamp(), complete=False, started=clock(), note=note
    )


async def _sign_in(
    writer: Store, clock: Callable[[], datetime], state: _State, *, needed: bool
) -> None:
    """Show that the page's key needs connecting again, or that it works again."""
    await _note(writer, clock, "sign_in" if needed else None)
    if needed:
        state.marks["sign_in"] = True
    else:
        state.marks.pop("sign_in", None)
    await state.save()


def _check(stop: asyncio.Event, result: Result) -> None:
    if stop.is_set():
        result.stopped = True
        raise _Halt


async def _listing(
    writer: Store,
    page: Api,
    key: PageKey,
    budget: Budget,
    stop: asyncio.Event,
    clock: Callable[[], datetime],
    result: Result,
    state: _State,
    renew: Renew | None,
    recheck: Renew,
    replacing: bool = False,
) -> None:
    """Lists the page from where it stopped. `renew`: the one renewal this pass may still
    try, for a token LinkedIn refuses; None once tried. `recheck`: the key read again before
    each page. `replacing`: the store holds another page's copy, removed only once this
    page's first read succeeds."""
    start, started, seen = _resume(state.position, clock)
    while True:
        _check(stop, result)
        if not budget.pages_left():
            await _keep(state, start, started, seen)
            return
        if start >= MOST_PAGES * STEP:
            result.failed = "too_long"
            state.position = {}
            await state.save()
            return
        key = await _renewed(recheck, key, refused=False)
        try:
            listed = await page.posts(key, start, PAGE_SIZE)
        except TokenRefused:
            if renew is None:
                raise
            key, renew = await _renewed(renew, key, refused=True), None
            listed = await page.posts(key, start, PAGE_SIZE)
        if replacing:
            result.removed += await writer.drop_unit(LISTING, why="left_out")
            replacing = False
        if state.kept.get("page") != key.organization:
            state.kept["page"] = key.organization
            await state.save()
        budget.used += 1
        result.pages += 1
        await writer.posts_listed(LISTING, [p.id for p in listed.posts], fresh=start == 0)
        for post in listed.posts:
            if await writer.put_post(LISTING, post):
                result.put += 1
        for other in listed.others:
            if await writer.drop_post(other):
                result.dropped += 1
        seen += len(listed.posts) + len(listed.others)
        if listed.last:
            break
        start += STEP
        await _keep(state, start, started, seen)
    state.position = {}
    if seen == 0 and await writer.posts_kept(LISTING) > 0:
        result.failed = "empty"
        await state.save()
        return
    result.swept = await writer.sweep_posts(LISTING)
    await writer.end_pass(
        LISTING, pass_stamp=await writer.stamp(), complete=True, started=started, note=None
    )
    state.marks.pop("sign_in", None)
    state.kept["done_at"] = clock().isoformat()
    await state.save()
    result.complete = True


def _resume(state: Mapping[str, Any], clock: Callable[[], datetime]) -> tuple[int, datetime, int]:
    """Where the listing goes on: the next post to read from, when it started and how many
    posts it has shown; a new listing from the first post when none is under way."""
    start, began, seen = state.get("start"), state.get("started"), state.get("seen")
    if (
        type(start) is int
        and start > 0
        and type(seen) is int
        and seen >= 0
        and isinstance(began, str)
    ):
        try:
            return start, datetime.fromisoformat(began), seen
        except ValueError:
            pass
    return 0, clock(), 0


async def _keep(state: _State, start: int, started: datetime, seen: int) -> None:
    state.position = {"start": start, "started": started.isoformat(), "seen": seen}
    await state.save()
