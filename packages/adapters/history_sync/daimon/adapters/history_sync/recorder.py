"""The workspace's sign-in to the meeting recorder, and the worker's client of it.

The recorder's API is `daimon.core.recorder_api`: a `Connection` is one session with it, and
`Recorders.connect` gives a workspace one that asks `SignIn` for a bearer token before every
call.

The saved sign-in is the workspace's copy key `RECORDER_KEY` (`daimon.core.key_home.
copy_key`): held for the copy, read by the workspace alone, never by a call or a place. Its
secrets go to the recorder alone: the bearer token to `RECORDER_URL`, fixed in code, and the
refresh token to the sign-in's saved `token_url`. Each request is checked to be HTTPS to a
host of `RECORDER_DOMAIN` before a secret is put on it, and redirects are never followed; a
saved `token_url` anywhere else is a sign-in Daimon can't use.

Its refresh token rotates on every renewal and the recorder refuses one used twice, so every
user of the sign-in goes through one mark saved with it, never a lock in one process:

1. A renewal first saves "renewal under way" over the key (`replace_copy_key`, compare and
   swap) and commits, then calls the recorder. Anyone who finds a fresh mark leaves the pass
   (`RenewalBusy`) and tries next pass.
2. The answer is saved, and committed, before the new access token is used, and clears the
   mark. When that save loses to another writer, the saved copy is read again and its token
   used, or the pass stops; an answer is never used unsaved. A refusal (400 or 401) saves
   "connect again" instead (`ReconnectNeeded`): copying stops quietly until an admin
   connects the recorder again, and nothing retries it.
3. A mark older than the lease means a renewal was cut off (a crash, or an answer that never
   came or never got saved), so the saved refresh token may be spent. The renewal is tried
   once more, and the mark records that this once is used: a refusal, or a second cut-off,
   saves "connect again". A replacement token the recorder sent but that was never saved is
   lost this way; the sign-in then needs connecting again.

The recorder's rate limit (429, on a renewal as on any call) is kept whole as asked, up to
a year (`RETRY_MOST_S`). Neither a token nor the saved values nor an answer's body is ever
logged or put in an error.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any, NoReturn, cast

import httpx
import structlog
from daimon.core import key_home
from daimon.core.history_copy import RECORDER_KEY
from daimon.core.key_home import NoKey, SavedKey
from daimon.core.recorder_api import (
    GET_MEETING,
    LIST_COLLECTIONS,
    LIST_MEETINGS,
    PAGE_SIZE,
    PROTOCOL,
    RECORDER_DOMAIN,
    RECORDER_URL,
    RETRY_DEFAULT_S,
    RETRY_MOST_S,
    Connection,
    Detail,
    NotFound,
    Page,
    RateLimited,
    ReconnectNeeded,
    RecorderError,
    RenewalBusy,
    Row,
    SignInMissing,
    SignInRefused,
    recorder_address,
    retry_after,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

RENEW_BEFORE = timedelta(seconds=60)
RENEWING = "renewing"
"""The saved mark of a renewal under way: when it began."""
RECONNECT = "reconnect"
"""The saved mark of a sign-in the recorder refused: an admin connects it again."""


def _now() -> datetime:
    return datetime.now(UTC)


def _obj(value: object) -> dict[str, Any]:
    return cast("dict[str, Any]", value) if isinstance(value, dict) else {}


def _when(value: object) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        when = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return when if when.tzinfo is not None else when.replace(tzinfo=UTC)


class SignIn:
    """One workspace's access token, renewed through its copy key (see the module)."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        tenant_id: uuid.UUID,
        http: httpx.AsyncClient,
        *,
        timeout_s: float,
        clock: Callable[[], datetime] = _now,
    ) -> None:
        self._sessions = sessions
        self.tenant_id = tenant_id
        self._http = http
        self._timeout = timeout_s
        self.clock = clock
        self.lease = timedelta(seconds=max(2 * timeout_s, 60.0))
        """How long a renewal's mark holds others off: past it, the renewal was cut off."""

    async def _saved(self, session: AsyncSession) -> SavedKey:
        found = await key_home.copy_key(session, self.tenant_id, RECORDER_KEY)
        if isinstance(found, NoKey):
            raise SignInMissing("no saved sign-in to the recorder")
        if found.values.get(RECONNECT):
            raise ReconnectNeeded("the recorder's sign-in needs connecting again")
        return found

    async def access(self, *, stale: str | None = None) -> str:
        """A bearer token that is not near its end. `stale` is one the recorder just
        refused: it is never returned, the key is renewed instead."""
        async with self._sessions() as session:
            for _ in range(3):
                found = await self._saved(session)
                values = found.values
                usable = self._usable(values)
                if usable is not None and usable != stale:
                    return usable
                mark = _obj(values.get(RENEWING))
                began = _when(mark.get("at"))
                if began is not None and self.clock() - began < self.lease:
                    raise RenewalBusy("the recorder's sign-in is being renewed")
                if began is not None and mark.get("retry"):
                    # The one try after a renewal cut off was cut off too.
                    await self._reconnect(session, found)
                marked = {
                    **values,
                    RENEWING: {"at": self.clock().isoformat(), "retry": began is not None},
                }
                if not await self._swap(session, found, marked):
                    continue
                claimed = await self._saved(session)
                if claimed.values.get(RENEWING) != marked[RENEWING]:
                    continue
                return await self._renew(session, claimed)
            raise RecorderError("the saved sign-in kept changing under the renewal")

    def _usable(self, values: Mapping[str, Any]) -> str | None:
        token = values.get("access_token")
        expires = _when(values.get("expires_at"))
        if not isinstance(token, str) or not token or expires is None:
            return None
        return token if expires - self.clock() > RENEW_BEFORE else None

    async def _swap(self, session: AsyncSession, old: SavedKey, values: Mapping[str, Any]) -> bool:
        """Save `values` over `old` and commit; False when another writer saved first."""
        won = await key_home.replace_copy_key(session, self.tenant_id, RECORDER_KEY, old, values)
        await session.commit()
        return won

    async def _reconnect(
        self, session: AsyncSession, found: SavedKey, why: str = "the recorder refused to renew it"
    ) -> NoReturn:
        values = {k: v for k, v in found.values.items() if k != RENEWING}
        await self._swap(session, found, {**values, RECONNECT: True})
        log.warning(
            "history_sync.recorder_reconnect_needed", tenant_id=str(self.tenant_id), why=why
        )
        raise ReconnectNeeded(f"the recorder's sign-in needs connecting again: {why}")

    async def _renew(self, session: AsyncSession, claimed: SavedKey) -> str:
        """Renew the key `claimed` (marked as being renewed by this call), save the answer,
        and use only the token that was saved."""
        values = {k: v for k, v in claimed.values.items() if k != RENEWING}
        refresh, url, client = (
            values.get("refresh_token"),
            values.get("token_url"),
            values.get("client_id"),
        )
        if not (isinstance(refresh, str) and isinstance(url, str) and isinstance(client, str)):
            await self._swap(session, claimed, values)
            raise SignInMissing("the saved sign-in to the recorder is incomplete")
        try:
            address = recorder_address(url)
        except RecorderError:
            # Not the recorder's: nothing is sent, and the sign-in is marked as needing
            # connecting again, so the status says so and no later pass claims it.
            await self._reconnect(session, claimed, "its saved address is not the recorder's")
        try:
            resp = await self._http.post(
                address,
                data={"grant_type": "refresh_token", "refresh_token": refresh, "client_id": client},
                headers={"Accept": "application/json"},
                timeout=self._timeout,
            )
        except httpx.HTTPError as err:
            # The answer never came: the refresh token may be spent. The mark stays: the
            # next try waits out the lease, then renews once more, or, if this was that
            # once, saves "connect again".
            raise RecorderError("the recorder's sign-in did not answer") from err
        if resp.status_code == 429:
            await self._swap(session, claimed, values)
            raise RateLimited(retry_after(resp, self.clock))
        if resp.status_code in (400, 401):
            await self._reconnect(session, claimed)
        if resp.status_code != 200:
            raise RecorderError(f"the recorder's sign-in answered {resp.status_code}")
        try:
            body = _obj(resp.json())
        except ValueError as err:
            raise RecorderError("the recorder's sign-in answer was not readable") from err
        access, rotated = body.get("access_token"), body.get("refresh_token")
        expires_in = body.get("expires_in")
        if not isinstance(access, str) or not access:
            raise RecorderError("the recorder's sign-in answer had no access token")
        seconds = float(expires_in) if isinstance(expires_in, (int, float)) else 900.0
        renewed = {
            **values,
            "access_token": access,
            "refresh_token": rotated if isinstance(rotated, str) and rotated else refresh,
            "expires_at": (self.clock() + timedelta(seconds=seconds)).isoformat(),
        }
        if await self._swap(session, claimed, renewed):
            return access
        # Another writer judged this renewal cut off and wrote over its mark: its copy is
        # the saved one, so use that or stop; this answer is never used unsaved.
        log.warning("history_sync.recorder_renewal_unsaved", tenant_id=str(self.tenant_id))
        winner = self._usable((await self._saved(session)).values)
        if winner is None:
            raise RecorderError("another renewal of the recorder's sign-in won")
        return winner


class Recorders:
    """The worker's one recorder client; `connect` gives a workspace its own session."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        http: httpx.AsyncClient,
        *,
        timeout_s: float,
        clock: Callable[[], datetime] = _now,
    ) -> None:
        if http.follow_redirects:
            raise ValueError("the recorder's client must not follow redirects")
        self._sessions = sessions
        self._http = http
        self._url = RECORDER_URL
        self._timeout = timeout_s
        self._clock = clock

    def connect(self, tenant_id: uuid.UUID) -> Connection:
        signin = SignIn(
            self._sessions, tenant_id, self._http, timeout_s=self._timeout, clock=self._clock
        )
        return Connection(self._http, self._url, signin, self._timeout, self._clock)


__all__ = [
    "GET_MEETING",
    "LIST_COLLECTIONS",
    "LIST_MEETINGS",
    "PAGE_SIZE",
    "PROTOCOL",
    "RECONNECT",
    "RECORDER_DOMAIN",
    "RECORDER_URL",
    "RENEWING",
    "RENEW_BEFORE",
    "RETRY_DEFAULT_S",
    "RETRY_MOST_S",
    "Connection",
    "Detail",
    "NotFound",
    "Page",
    "RateLimited",
    "ReconnectNeeded",
    "RecorderError",
    "Recorders",
    "RenewalBusy",
    "Row",
    "SignIn",
    "SignInMissing",
    "SignInRefused",
    "recorder_address",
]
