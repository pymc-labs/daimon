"""A sign-in to the meeting recorder, renewed claim first: the one rule both kinds follow.

The recorder's refresh tokens rotate, and the recorder refuses one sent again, so a renewal
must never send a refresh token another renewal already sent. Every user of a saved
sign-in goes through one mark saved with it (`Mark`):

1. Read the saved copy. A token not near its end (`RENEW_BEFORE`), and not the one the
   recorder just refused, is used as it is.
2. A mark younger than the lease means another renewal is under way: the caller waits for
   it within its remaining time (`wait_until`) and uses the token it saved, or stops
   (`RenewalBusy`). It never sends the refresh token it read.
3. Otherwise the caller claims the copy: it saves its own mark over exactly the copy it
   read (compare and swap), commits, and reads it back. Only a caller whose mark was saved
   sends the refresh token, and only while the call can end inside the lease (the call is
   cut off at its timeout, well inside the lease). A caller that lost reads again.
4. The answer is saved over exactly the claimed copy, with the mark cleared, before its
   token is used. When another writer saved first, the saved copy's token is used, or the
   caller stops; an answer is never used unsaved.

A mark older than the lease belongs to a renewal that was cut off: its refresh token may
already be spent. The renewal is tried once more, and the mark records that try; when it is
cut off too, or the recorder refuses a renewal, the sign-in is given up (`Store.give_up`).

Every mark is stamped and judged by one clock, the database's (`database_now`), never by
the clock of the process that runs the renewal: the history tools' host and the copy worker
may disagree about the time, and a renewal still alive must never look cut off to the
other. A token's end is judged by the same clock. The one try after a cut-off renewal is
the only time a refresh token can be sent twice, besides one case no claim can rule out: a
holder that stalls longer than the lease after the recorder answered and before its save.
Then the second send is refused as reused and the sign-in is given up, so no token is ever
used twice.

Two stores keep a sign-in: the workspace's copy key (`daimon.adapters.history_sync.
recorder.SignIn`, the mark among its values, "connect again" saved on giving up), and a
person's own sign-in (`PersonSignIn`, one `connector_tokens` row in the workspace's own
Space, removed on giving up). A person's sign-in is saved by `save_person_recorder_sign_in`
only after the recorder says the token is that person's, and is read for the history
search by `history_copy.recorder_person`.

Secrets go to one place each: the refresh token to the store's checked sign-in address
(`Store.address`), the bearer token to the recorder's (`recorder_api.recorder_address`).
Neither token reaches a log line, an error or a repr.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Collection, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Final, Literal, NoReturn, Protocol, cast

import httpx
import structlog
from daimon.core.history_copy import RECORDER_KEY
from daimon.core.recorder_api import (
    RECORDER_URL,
    Connection,
    RateLimited,
    ReconnectNeeded,
    RecorderError,
    RenewalBusy,
    SignInMissing,
    SignInRefused,
    retry_after,
)
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

RENEW_BEFORE: Final = timedelta(seconds=60)
"""A token with less than this left is renewed before it is used."""
SIGN_IN_HOST: Final = "signin.bluedothq.com"
"""The recorder's sign-in host: a person's refresh token goes to it alone."""
PERSON_LEASE: Final = timedelta(seconds=60)
"""How long a person's renewal mark holds others off; past it, the renewal was cut off. Every
user of a person's sign-in uses this one lease."""
PERSON_RENEW_SECONDS: Final = 20.0
"""Most seconds a person's renewal call takes: well inside `PERSON_LEASE`, so a renewal that
is alive never looks cut off."""
POLL_SECONDS: Final = 0.25
"""How often a caller waiting for another renewal reads the saved copy again."""


def _now() -> datetime:
    return datetime.now(UTC)


async def database_now(session: AsyncSession) -> datetime:
    """The database's time at this statement: the one clock every user of a saved sign-in
    stamps and judges by, whatever its own process's clock says."""
    return (await session.execute(text("SELECT clock_timestamp()"))).scalar_one()


@dataclass(frozen=True, slots=True)
class Mark:
    """A renewal under way: when it began, and whether it is the one try after a renewal
    that was cut off."""

    began: datetime
    retry: bool


@dataclass(frozen=True, slots=True)
class Saved:
    """A sign-in as its store read it. `held` is the store's own handle on that copy."""

    access_token: str | None = field(repr=False)
    refresh_token: str | None = field(repr=False)
    expires_at: datetime | None
    token_url: str | None
    client_id: str | None
    mark: Mark | None
    held: Any = field(repr=False, compare=False)


@dataclass(frozen=True, slots=True)
class Renewed:
    """A renewal's answer, saved before it is used."""

    access_token: str = field(repr=False)
    refresh_token: str = field(repr=False)
    expires_at: datetime


class Store(Protocol):
    """Where one sign-in is saved. Each write commits, and each write but `give_up` is a
    compare and swap over exactly the copy it is given."""

    async def read(self, session: AsyncSession) -> Saved:
        """The saved copy now; `SignInMissing` when there is none, `ReconnectNeeded` when it
        was given up."""
        ...

    async def claim(self, session: AsyncSession, saved: Saved, mark: Mark) -> bool:
        """Save `mark` over `saved`; False when another write won."""
        ...

    async def save(self, session: AsyncSession, claimed: Saved, renewed: Renewed) -> bool:
        """Save `renewed` over `claimed`, clearing its mark; False when another write won."""
        ...

    async def release(self, session: AsyncSession, claimed: Saved) -> None:
        """Clear the mark of `claimed`, its tokens as they were."""
        ...

    async def give_up(self, session: AsyncSession, saved: Saved, why: str) -> NoReturn:
        """Stop using the sign-in until it is connected again, and raise `ReconnectNeeded`."""
        ...

    def address(self, token_url: str) -> httpx.URL:
        """Where the refresh token of this sign-in may go; `RecorderError` for anywhere
        else, before anything is sent."""
        ...

    def unsaved(self) -> None:
        """Log that a renewal's answer lost its save to another writer."""
        ...


def usable(saved: Saved, now: datetime) -> str | None:
    """The saved access token when it is not near its end; else None."""
    return token_until(saved.access_token, saved.expires_at, now)


def token_until(token: object, expires: datetime | None, now: datetime) -> str | None:
    if not isinstance(token, str) or not token or expires is None:
        return None
    return token if expires - now > RENEW_BEFORE else None


def renewal_answer(resp: httpx.Response, refresh: str, now: datetime) -> Renewed:
    """A renewal's 200 answer, read: the new access token, the rotated refresh token (or the
    one sent, when none is given) and when the access token ends. `RecorderError` for an
    answer with no access token; nothing of the answer is put in the error."""
    try:
        body: object = resp.json()
    except ValueError as err:
        raise RecorderError("the recorder's sign-in answer was not readable") from err
    found = cast("dict[str, Any]", body) if isinstance(body, dict) else {}
    access, rotated = found.get("access_token"), found.get("refresh_token")
    expires_in = found.get("expires_in")
    if not isinstance(access, str) or not access:
        raise RecorderError("the recorder's sign-in answer had no access token")
    seconds = float(expires_in) if isinstance(expires_in, (int, float)) else 900.0
    return Renewed(
        access,
        rotated if isinstance(rotated, str) and rotated else refresh,
        now + timedelta(seconds=seconds),
    )


class Renewal:
    """One saved sign-in's bearer token, renewed claim first (see the module)."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        store: Store,
        http: httpx.AsyncClient,
        *,
        timeout_s: float,
        lease: timedelta,
        clock: Callable[[], datetime] = _now,
        now: Callable[[], datetime] | None = None,
        wait_until: Callable[[], datetime | None] = lambda: None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        """`clock` is this process's own, for the caller's deadline (`wait_until`) alone.
        Marks and token ends are stamped and judged by the database's clock; `now` stands in
        for it in tests, as one clock shared by every renewal under test."""
        self._sessions = sessions
        self._store = store
        self._http = http
        self._timeout = timeout_s
        self.lease = lease
        self.clock = clock
        self._now = now
        self._wait_until = wait_until
        self._sleep = sleep

    async def _time(self, session: AsyncSession) -> datetime:
        """The one clock's time now (see the module)."""
        return self._now() if self._now is not None else await database_now(session)

    async def access(self, *, stale: str | None = None) -> str:
        """A bearer token that is not near its end. `stale` is one the recorder just
        refused: it is never returned, the sign-in is renewed instead."""
        async with self._sessions() as session:
            changed = 0
            while changed < 3:
                found = await self._store.read(session)
                at = await self._time(session)
                token = usable(found, at)
                if token is not None and token != stale:
                    return token
                mark = found.mark
                if mark is not None and at - mark.began < self.lease:
                    await self._wait(session)
                    continue
                if mark is not None and mark.retry:
                    # The one try after a renewal cut off was cut off too.
                    await self._store.give_up(session, found, "its renewal was cut off twice")
                claim = Mark(await self._time(session), retry=mark is not None)
                if await self._store.claim(session, found, claim):
                    claimed = await self._store.read(session)
                    if claimed.mark == claim:
                        return await self._renew(session, claimed)
                changed += 1
            raise RecorderError("the saved sign-in kept changing under the renewal")

    async def _wait(self, session: AsyncSession) -> None:
        """Another renewal is under way: wait a moment, within the caller's time, then the
        copy is read again. `RenewalBusy` when no time is left."""
        until = self._wait_until()
        left = None if until is None else (until - self.clock()).total_seconds()
        if left is None or left <= 0:
            raise RenewalBusy("the recorder's sign-in is being renewed")
        await session.rollback()
        await self._sleep(min(POLL_SECONDS, left))

    async def _renew(self, session: AsyncSession, claimed: Saved) -> str:
        """Renew the copy `claimed` (marked as being renewed by this call), save the answer,
        and use only the token that was saved."""
        refresh, url, client = claimed.refresh_token, claimed.token_url, claimed.client_id
        if not (isinstance(refresh, str) and isinstance(url, str) and isinstance(client, str)):
            await self._store.release(session, claimed)
            raise SignInMissing("the saved sign-in to the recorder is incomplete")
        at = await self._time(session)
        began = claimed.mark.began if claimed.mark is not None else at
        if at - began + timedelta(seconds=self._timeout) >= self.lease:
            # The claim is too old for the call to end inside its lease: another user may
            # take it over meanwhile and send the same refresh token. Nothing is sent.
            await self._store.release(session, claimed)
            raise RenewalBusy("the renewal's claim is too old to renew under")
        try:
            address = self._store.address(url)
        except RecorderError:
            # Not the recorder's: nothing is sent, and the sign-in is given up, so no later
            # call claims it.
            await self._store.give_up(session, claimed, "its saved address is not the recorder's")
        try:
            # The whole call ends within its time, well inside the lease, so a renewal that
            # is alive never looks cut off to another user.
            async with asyncio.timeout(self._timeout):
                resp = await self._http.post(
                    address,
                    data={
                        "grant_type": "refresh_token",
                        "refresh_token": refresh,
                        "client_id": client,
                    },
                    headers={"Accept": "application/json"},
                    timeout=self._timeout,
                    follow_redirects=False,
                )
        except (httpx.HTTPError, TimeoutError) as err:
            # The answer never came: the refresh token may be spent. The mark stays: the
            # next try waits out the lease, then renews once more, or, if this was that
            # once, gives the sign-in up.
            raise RecorderError("the recorder's sign-in did not answer") from err
        if resp.status_code == 429:
            await self._store.release(session, claimed)
            raise RateLimited(retry_after(resp, self.clock))
        if resp.status_code in (400, 401):
            await self._store.give_up(session, claimed, "the recorder refused to renew it")
        if resp.status_code != 200:
            raise RecorderError(f"the recorder's sign-in answered {resp.status_code}")
        renewed = renewal_answer(resp, refresh, await self._time(session))
        if await self._store.save(session, claimed, renewed):
            return renewed.access_token
        # Another writer judged this renewal cut off and wrote over its mark: its copy is
        # the saved one, so use that or stop; this answer is never used unsaved.
        self._store.unsaved()
        winner = usable(await self._store.read(session), await self._time(session))
        if winner is None:
            raise RecorderError("another renewal of the recorder's sign-in won")
        return winner


# ---- A person's own sign-in ---------------------------------------------------------------


def sign_in_address(address: str) -> httpx.URL:
    """`address`, only when it is HTTPS to exactly `SIGN_IN_HOST` on the default port, with
    no user name, query or fragment; `RecorderError` otherwise, before anything is sent."""
    try:
        url = httpx.URL(address)
    except httpx.InvalidURL:
        raise RecorderError("the address is not the recorder's sign-in") from None
    if (
        url.scheme != "https"
        or url.host != SIGN_IN_HOST
        or url.port not in (None, 443)
        or url.userinfo
        or url.query
        or url.fragment
    ):
        raise RecorderError("the address is not the recorder's sign-in")
    return url


class PersonStore:
    """A person's own sign-in to the recorder: their `connector_tokens` row at the copy
    key's target in the workspace's own Space (`stores.space_keys.read_person_copy_key`).
    The mark is the row's `refresh_started_at`; the one try after a cut-off renewal clears
    the row's expiry. Giving up removes the row: the person signs in again."""

    def __init__(self, tenant_id: uuid.UUID, account_id: uuid.UUID) -> None:
        self.tenant_id = tenant_id
        self.account_id = account_id

    async def read(self, session: AsyncSession) -> Saved:
        from daimon.core.stores import space_keys

        found = await space_keys.read_person_copy_key(
            session, tenant_id=self.tenant_id, account_id=self.account_id, name=RECORDER_KEY
        )
        if found is None:
            raise SignInMissing("the person has no saved sign-in to the recorder")
        claimed = found.claimed_at
        mark = None if claimed is None else Mark(claimed, retry=found.expires_at is None)
        return Saved(
            found.access_token,
            found.refresh_token,
            found.expires_at,
            found.token_endpoint,
            found.client_id,
            mark,
            found.version,
        )

    async def claim(self, session: AsyncSession, saved: Saved, mark: Mark) -> bool:
        from daimon.core.stores import space_keys

        won = await space_keys.claim_person_copy_key(
            session,
            tenant_id=self.tenant_id,
            name=RECORDER_KEY,
            version=saved.held,
            at=mark.began,
            retry=mark.retry,
        )
        await session.commit()
        return won

    async def save(self, session: AsyncSession, claimed: Saved, renewed: Renewed) -> bool:
        from daimon.core.stores import space_keys

        won = await space_keys.renew_person_copy_key(
            session,
            tenant_id=self.tenant_id,
            name=RECORDER_KEY,
            version=claimed.held,
            access_token=renewed.access_token,
            refresh_token=renewed.refresh_token,
            expires_at=renewed.expires_at,
        )
        await session.commit()
        return won

    async def release(self, session: AsyncSession, claimed: Saved) -> None:
        from daimon.core.stores import space_keys

        await space_keys.release_person_copy_key(
            session, tenant_id=self.tenant_id, name=RECORDER_KEY, version=claimed.held
        )
        await session.commit()

    async def give_up(self, session: AsyncSession, saved: Saved, why: str) -> NoReturn:
        from daimon.core.stores import space_keys

        await space_keys.delete_person_copy_key(
            session, tenant_id=self.tenant_id, name=RECORDER_KEY, version=saved.held
        )
        await session.commit()
        log.warning(
            "recorder_sign_in.person_removed",
            tenant_id=str(self.tenant_id),
            account_id=str(self.account_id),
            why=why,
        )
        raise ReconnectNeeded(f"the person's recorder sign-in was removed: {why}")

    def address(self, token_url: str) -> httpx.URL:
        return sign_in_address(token_url)

    def unsaved(self) -> None:
        log.warning(
            "recorder_sign_in.person_renewal_unsaved",
            tenant_id=str(self.tenant_id),
            account_id=str(self.account_id),
        )


def person_sign_in(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    http: httpx.AsyncClient,
    *,
    clock: Callable[[], datetime] = _now,
    now: Callable[[], datetime] | None = None,
    wait_until: Callable[[], datetime | None] = lambda: None,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> Renewal:
    """A person's own sign-in to the recorder, renewed claim first. With `wait_until` (by
    `clock`, this process's), a caller that finds another renewal under way waits for it
    until then. `now`: see `Renewal`."""
    if http.follow_redirects:
        raise ValueError("the recorder's client must not follow redirects")
    return Renewal(
        sessions,
        PersonStore(tenant_id, account_id),
        http,
        timeout_s=PERSON_RENEW_SECONDS,
        lease=PERSON_LEASE,
        clock=clock,
        now=now,
        wait_until=wait_until,
        sleep=sleep,
    )


KeptAlive = Literal["fresh", "gone", "busy", "removed", "failed"]
"""What keeping a person's sign-in alive did: it is fresh (renewed if it was due), it is
gone (removed or erased since it was listed), another renewal holds it, it was removed
(the recorder refused it, or its renewal was cut off twice), or the try failed."""


async def people_signed_in(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    *,
    limit: int | None = None,
    skip: Collection[uuid.UUID] = (),
) -> list[uuid.UUID]:
    """The people of the workspace with their own saved sign-in to the recorder, the one
    whose token ends soonest first, at most `limit`, none of `skip`."""
    from daimon.core.stores import space_keys

    return await space_keys.person_copy_keys(
        session, tenant_id=tenant_id, name=RECORDER_KEY, limit=limit, skip=skip
    )


async def keep_alive(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    http: httpx.AsyncClient,
    *,
    now: Callable[[], datetime] | None = None,
) -> KeptAlive:
    """Renew a person's own sign-in when it is due, so it does not lapse between their
    searches; nothing is sent when it is not due. The row is read again first: a sign-in
    removed or erased since it was listed sends nothing. Another renewal under way is left
    to finish; this one does not wait. `RateLimited` is raised, not kept: the recorder asked
    for a wait, which the caller keeps and honours before any renewal."""
    try:
        await person_sign_in(sessions, tenant_id, account_id, http, now=now).access()
    except RateLimited:
        raise
    except SignInMissing:
        return "gone"
    except RenewalBusy:
        return "busy"
    except ReconnectNeeded:
        return "removed"
    except RecorderError:
        return "failed"
    return "fresh"


class _Given:
    """The token being saved, as `recorder_api.Access`: used as it is, never renewed."""

    def __init__(self, token: str) -> None:
        self._token = token

    async def access(self, *, stale: str | None = None) -> str:
        if stale is not None:
            raise SignInRefused("the recorder refused the token")
        return self._token


class NotTheirs(RecorderError):
    """The sign-in being saved is not the person's: the recorder says it is someone else's,
    or the person has no company address linked to compare."""


async def person_email(session: AsyncSession, account_id: uuid.UUID) -> str | None:
    """The person's linked company address, trimmed and in lower case; None when none is
    linked. The copy names a meeting's people by it (`email::<address>`)."""
    from daimon.core.stores import external_ids

    linked = await external_ids.get(session, account_id=account_id, kind=external_ids.EMAIL)
    if linked is None or linked.status != "active" or not linked.value.strip():
        return None
    return linked.value.strip().lower()


READ_LEFT: Final = timedelta(seconds=30)
"""A sign-in being saved whose access token has less than this left is not read: the read
could outlast it. Its refresh token is never sent then either (see `Given`)."""

Saving = Literal["saved", "replaced", "already", "kept", "busy", "unreadable"]
"""What saving a person's sign-in did: saved (they had none), replaced an older one, found the
very same tokens already saved, kept the one saved, which ends later, left the one saved
alone because a renewal of it is under way (`busy`), or left a saved one that the encryption
keys set cannot open (`unreadable`). Only the first two write."""

SAVE_TRIES: Final = 3
"""How many times a save reads again after another write won the race to the same row."""


class TokenEnded(RecorderError):
    """The access token of the sign-in being saved has ended, or nearly (`READ_LEFT`): it
    cannot be read to learn whose it is, and nothing was sent."""


class NoOneHere(RecorderError):
    """The address the recorder gives for the sign-in being saved is no one's linked company
    address in the workspace, or more than one person's."""


@dataclass(frozen=True, slots=True)
class Given:
    """A sign-in made elsewhere, checked for its shape and its sign-in address before anything
    is read or sent: `access_token`, `refresh_token`, `client_id`, `token_url` (the recorder's
    sign-in address, `sign_in_address`) and `expires_at` (an aware datetime). Never renewed
    here: once saved, its first user renews it claim first when it is due."""

    access_token: str = field(repr=False)
    refresh_token: str = field(repr=False)
    client_id: str = field(repr=False)
    address: httpx.URL = field(repr=False)
    expires_at: datetime

    @classmethod
    def of(
        cls,
        values: Mapping[str, Any],
        address: Callable[[str], httpx.URL] = sign_in_address,
    ) -> Given:
        """`ValueError` or `RecorderError` naming what is wrong, never a value. `address`
        checks the sign-in address: a person's is exactly the recorder's sign-in host; the
        workspace's store checks its own (`recorder_api.recorder_address`)."""
        access, refresh = values.get("access_token"), values.get("refresh_token")
        client, url, expires = (
            values.get("client_id"),
            values.get("token_url"),
            values.get("expires_at"),
        )
        if not (
            isinstance(access, str)
            and access
            and isinstance(refresh, str)
            and refresh
            and isinstance(client, str)
            and client
            and isinstance(url, str)
            and isinstance(expires, datetime)
            and expires.tzinfo is not None
        ):
            raise ValueError("a recorder sign-in needs its tokens, client, address and expiry")
        return cls(access, refresh, client, address(url), expires)

    def ended(self, at: datetime) -> bool:
        """Whether its access token has too little left at `at` to be read (`READ_LEFT`)."""
        return self.expires_at - at <= READ_LEFT


async def _whose(
    session: AsyncSession,
    given: Given,
    http: httpx.AsyncClient,
    *,
    timeout_s: float,
    clock: Callable[[], datetime],
    now: Callable[[], datetime] | None,
) -> str | None:
    """The address the recorder gives for `given` (`get_current_user`), in one read with its
    access token; `TokenEnded` before anything is sent when that token has (nearly) ended."""
    if http.follow_redirects:
        raise ValueError("the recorder's client must not follow redirects")
    at = now() if now is not None else await database_now(session)
    if given.ended(at):
        raise TokenEnded("the sign-in's access token has ended; nothing was sent")
    token = _Given(given.access_token)
    return await Connection(http, RECORDER_URL, token, timeout_s, clock).current_email()


async def _save(
    session: AsyncSession, tenant_id: uuid.UUID, account_id: uuid.UUID, given: Given
) -> Saving:
    """Save `given` as the person's, unless the one saved holds the very same tokens, ends
    later, or is being renewed. Nothing is written over a row another write saved after the
    read: a first save inserts only where none is saved, a replace removes exactly the copy
    read, and either, losing that race, reads again and judges again."""
    from daimon.core.stores import space_keys

    lost = False
    for _ in range(SAVE_TRIES):
        saved = await space_keys.read_person_copy_key(
            session, tenant_id=tenant_id, account_id=account_id, name=RECORDER_KEY
        )
        if saved is None and lost:
            return "unreadable"  # a row is there that the keys set cannot open: left as is
        if saved is not None:
            same = (saved.access_token, saved.refresh_token) == (
                given.access_token,
                given.refresh_token,
            )
            if same:
                return "already"
            if saved.claimed_at is not None:
                return "busy"
            if saved.expires_at is not None and saved.expires_at > given.expires_at:
                return "kept"
            if not await space_keys.delete_person_copy_key(
                session, tenant_id=tenant_id, name=RECORDER_KEY, version=saved.version
            ):
                continue  # it changed since the read: judge the newer one
        lost = not await space_keys.save_person_copy_key(
            session,
            tenant_id=tenant_id,
            account_id=account_id,
            name=RECORDER_KEY,
            access_token=given.access_token,
            refresh_token=given.refresh_token,
            client_id=given.client_id,
            token_endpoint=str(given.address),
            expires_at=given.expires_at,
            if_absent=True,
        )
        if not lost:
            return "saved" if saved is None else "replaced"
    return "busy"


async def save_person_recorder_sign_in(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    values: Mapping[str, Any],
    http: httpx.AsyncClient,
    *,
    timeout_s: float = PERSON_RENEW_SECONDS,
    clock: Callable[[], datetime] = _now,
    now: Callable[[], datetime] | None = None,
) -> Saving:
    """Save a person's own sign-in to the recorder, made elsewhere (`Given`), in place of theirs
    saved before unless that one is the same, ends later or is being renewed (`Saving`).

    Before anything is saved, the recorder's own read of who the access token belongs to
    (`get_current_user`, one read) must give the person's linked company address
    (`person_email`). Nothing renews it here: a token too near its end to be read
    (`TokenEnded`) sends nothing, and one saved near its end is renewed claim first by its
    first user. Otherwise it raises `NotTheirs`, `RecorderError` or `ValueError` and saves
    nothing. The caller commits. Does not authorize: whoever calls it moves sign-ins the
    person made themselves.

    Call it only once the sign-in's previous holder has stopped renewing it: the recorder
    refuses a refresh token sent twice, so two holders renewing one sign-in destroy it.

    A token's end is judged by the database's clock (`database_now`; `now` stands in for it
    in tests), as every renewal judges it."""
    given = Given.of(values)
    email = await person_email(session, account_id)
    if email is None:
        raise NotTheirs("the person has no company address linked")
    who = await _whose(session, given, http, timeout_s=timeout_s, clock=clock, now=now)
    if who != email:
        raise NotTheirs("the recorder says the sign-in is not the person's")
    return await _save(session, tenant_id, account_id, given)


async def already_saved(
    session: AsyncSession, tenant_id: uuid.UUID, given: Given
) -> uuid.UUID | None:
    """The person of the workspace whose saved sign-in holds exactly `given`'s tokens; None
    when no one's does. Nothing is sent."""
    from daimon.core.stores import space_keys

    for account in await people_signed_in(session, tenant_id):
        saved = await space_keys.read_person_copy_key(
            session, tenant_id=tenant_id, account_id=account, name=RECORDER_KEY
        )
        if saved is not None and (saved.access_token, saved.refresh_token) == (
            given.access_token,
            given.refresh_token,
        ):
            return account
    return None


async def import_person_recorder_sign_in(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    given: Given,
    http: httpx.AsyncClient,
    *,
    timeout_s: float = PERSON_RENEW_SECONDS,
    clock: Callable[[], datetime] = _now,
    now: Callable[[], datetime] | None = None,
) -> tuple[uuid.UUID, Saving]:
    """Save a sign-in made elsewhere as the person's whose linked company address the
    recorder gives for it (`get_current_user`, one read with its access token): the same rule
    as `save_person_recorder_sign_in`, with the person found by that address alone.
    `NoOneHere` when the address is no one's here, or more than one person's; `TokenEnded`
    when the token cannot be read, nothing sent. The caller commits."""
    from daimon.core.stores import external_ids

    who = await _whose(session, given, http, timeout_s=timeout_s, clock=clock, now=now)
    if not who:
        raise NoOneHere("the recorder gives no address for the sign-in")
    holders = await external_ids.accounts_with(
        session, tenant_id=tenant_id, kind=external_ids.EMAIL, value=who
    )
    people = [a for a in dict.fromkeys(holders) if await person_email(session, a) == who]
    if len(people) != 1:
        raise NoOneHere(
            "the recorder's address for the sign-in is no one's here"
            if not people
            else "the recorder's address for the sign-in is more than one person's here"
        )
    return people[0], await _save(session, tenant_id, people[0], given)


__all__ = [
    "PERSON_LEASE",
    "PERSON_RENEW_SECONDS",
    "POLL_SECONDS",
    "RENEW_BEFORE",
    "SIGN_IN_HOST",
    "READ_LEFT",
    "Given",
    "Mark",
    "NoOneHere",
    "NotTheirs",
    "PersonStore",
    "Renewal",
    "Renewed",
    "Saved",
    "Store",
    "KeptAlive",
    "keep_alive",
    "people_signed_in",
    "person_email",
    "person_sign_in",
    "database_now",
    "renewal_answer",
    "Saving",
    "TokenEnded",
    "already_saved",
    "import_person_recorder_sign_in",
    "save_person_recorder_sign_in",
    "sign_in_address",
    "token_until",
    "usable",
]
