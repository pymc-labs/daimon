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
user of the sign-in goes through one mark saved with it, never a lock in one process. The
rule is core's (`daimon.core.recorder_sign_in.Renewal`), shared with a person's own sign-in;
this module is its store for the workspace's copy key (`CopyKeyStore`):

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
from collections.abc import Callable, Collection, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any, NoReturn, cast

import httpx
import structlog
from daimon.core import key_home
from daimon.core.history_copy import RECORDER_KEY, RECORDER_RECONNECT, RECORDER_RENEWING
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
)
from daimon.core.recorder_sign_in import (
    RENEW_BEFORE,
    KeptAlive,
    Mark,
    Renewal,
    Renewed,
    Saved,
    keep_alive,
    people_signed_in,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

RENEWING = RECORDER_RENEWING
"""The saved mark of a renewal under way: when it began."""
RECONNECT = RECORDER_RECONNECT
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


def _text(value: object) -> str | None:
    return value if isinstance(value, str) else None


class CopyKeyStore:
    """The workspace's copy key as a store of the renewal rule (`recorder_sign_in.Store`):
    the mark is `RENEWING` among its values, and giving up saves `RECONNECT` there."""

    def __init__(self, tenant_id: uuid.UUID) -> None:
        self.tenant_id = tenant_id

    async def read(self, session: AsyncSession) -> Saved:
        found = await key_home.copy_key(session, self.tenant_id, RECORDER_KEY)
        if isinstance(found, NoKey):
            raise SignInMissing("no saved sign-in to the recorder")
        values = found.values
        if values.get(RECONNECT):
            raise ReconnectNeeded("the recorder's sign-in needs connecting again")
        mark = _obj(values.get(RENEWING))
        began = _when(mark.get("at"))
        return Saved(
            _text(values.get("access_token")),
            _text(values.get("refresh_token")),
            _when(values.get("expires_at")),
            _text(values.get("token_url")),
            _text(values.get("client_id")),
            None if began is None else Mark(began, bool(mark.get("retry"))),
            found,
        )

    async def claim(self, session: AsyncSession, saved: Saved, mark: Mark) -> bool:
        marked = {
            **self._unmarked(saved),
            RENEWING: {"at": mark.began.isoformat(), "retry": mark.retry},
        }
        return await self._swap(session, saved, marked)

    async def save(self, session: AsyncSession, claimed: Saved, renewed: Renewed) -> bool:
        values = {
            **self._unmarked(claimed),
            "access_token": renewed.access_token,
            "refresh_token": renewed.refresh_token,
            "expires_at": renewed.expires_at.isoformat(),
        }
        return await self._swap(session, claimed, values)

    async def release(self, session: AsyncSession, claimed: Saved) -> None:
        await self._swap(session, claimed, self._unmarked(claimed))

    async def give_up(self, session: AsyncSession, saved: Saved, why: str) -> NoReturn:
        await self._swap(session, saved, {**self._unmarked(saved), RECONNECT: True})
        log.warning(
            "history_sync.recorder_reconnect_needed", tenant_id=str(self.tenant_id), why=why
        )
        raise ReconnectNeeded(f"the recorder's sign-in needs connecting again: {why}")

    def address(self, token_url: str) -> httpx.URL:
        return recorder_address(token_url)

    def unsaved(self) -> None:
        log.warning("history_sync.recorder_renewal_unsaved", tenant_id=str(self.tenant_id))

    @staticmethod
    def _unmarked(saved: Saved) -> dict[str, Any]:
        held = cast(SavedKey, saved.held)
        return {k: v for k, v in held.values.items() if k != RENEWING}

    async def _swap(self, session: AsyncSession, old: Saved, values: Mapping[str, Any]) -> bool:
        """Save `values` over `old` and commit; False when another writer saved first."""
        held = cast(SavedKey, old.held)
        won = await key_home.replace_copy_key(session, self.tenant_id, RECORDER_KEY, held, values)
        await session.commit()
        return won


class SignIn(Renewal):
    """One workspace's access token, renewed through its copy key (see the module)."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        tenant_id: uuid.UUID,
        http: httpx.AsyncClient,
        *,
        timeout_s: float,
        clock: Callable[[], datetime] = _now,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        self.tenant_id = tenant_id
        super().__init__(
            sessions,
            CopyKeyStore(tenant_id),
            http,
            timeout_s=timeout_s,
            # How long a renewal's mark holds others off: past it, it was cut off.
            lease=timedelta(seconds=max(2 * timeout_s, 60.0)),
            clock=clock,
            now=now,
        )


class Recorders:
    """The worker's one recorder client; `connect` gives a workspace its own session."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        http: httpx.AsyncClient,
        *,
        timeout_s: float,
        clock: Callable[[], datetime] = _now,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        """`clock` is this process's, for the recorder's answers; `now` stands in for the
        database's clock, which every renewal of a sign-in stamps and judges by, in tests."""
        if http.follow_redirects:
            raise ValueError("the recorder's client must not follow redirects")
        self._sessions = sessions
        self._http = http
        self._url = RECORDER_URL
        self._timeout = timeout_s
        self._clock = clock
        self._now = now

    async def people(
        self,
        tenant_id: uuid.UUID,
        *,
        limit: int | None = None,
        skip: Collection[uuid.UUID] = (),
    ) -> list[uuid.UUID]:
        """The people of the workspace with their own saved sign-in to the recorder, the one
        whose token ends soonest first, at most `limit`, none of `skip`."""
        async with self._sessions() as session:
            return await people_signed_in(session, tenant_id, limit=limit, skip=skip)

    async def keep_alive(self, tenant_id: uuid.UUID, account_id: uuid.UUID) -> KeptAlive:
        """Renew one person's own sign-in when it is due (`recorder_sign_in.keep_alive`);
        `RateLimited` when the recorder asks for a wait."""
        return await keep_alive(self._sessions, tenant_id, account_id, self._http, now=self._now)

    def connect(self, tenant_id: uuid.UUID) -> Connection:
        signin = SignIn(
            self._sessions,
            tenant_id,
            self._http,
            timeout_s=self._timeout,
            clock=self._clock,
            now=self._now,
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
    "CopyKeyStore",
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
