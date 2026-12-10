"""One stop per bot credential: a 401 from Discord stops every source and every planning call
that uses the credential, for good. A refused credential stays refused: a worker still holding
it stays stopped, whatever an operator does. The operator puts a new credential in place and
then clears the stop (`clear_stop`), which only marks every refused credential but the
deployment's own seen.

A credential is known by its `fingerprint`, a sha256 prefix that cannot be turned back into it:
the only thing stored, and never logged or shown; the log of a stop keeps only Discord's
status. Its row in `data.credential_state` holds no workspace,
since one credential serves every source. The first refusal's time is kept. Every request a
client makes checks the stop in the statement that draws its token (`Store.draw`), the worker
checks it before each pass (`Worker.once`), and the bot's own-id request, which has no rate
budget, checks it and keeps a stored back-off of its own (`bot_id_wait`, `bot_id_failed`), so a
restart does not ask again at once. None of this is a lease's write: the credential belongs to
no source.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final, Literal, NewType

import structlog
from daimon.core.data_store.query import first_row
from daimon.core.errors import DaimonError
from daimon.data.copy.lease import Leased
from pydantic import BaseModel, ConfigDict, SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

log: structlog.stdlib.BoundLogger = structlog.stdlib.get_logger(__name__)

Fingerprint = NewType("Fingerprint", str)
"""A credential's identity: 16 hex digits of a sha256, never the credential itself."""

type Cleared = Literal["cleared", "in_use", "not_stopped"]
"""What `clear_stop` did: cleared a stop; found the deployment's own credential refused (it
stays stopped whatever else it cleared); or found no stop to clear."""

#: The bot's own-id request after a failure: the first wait, doubling to the longest.
BACKOFF_FIRST: Final = timedelta(minutes=1)
BACKOFF_MAX: Final = timedelta(hours=1)

_STOPPED = (
    "SELECT stopped_at, stop_status FROM data.credential_state "
    "WHERE fingerprint = :f AND stopped_at IS NOT NULL"
)
#: The first refusal's time stays; a repeat changes nothing. Whether this one stopped it.
_STOP = (
    "INSERT INTO data.credential_state (fingerprint, stopped_at, stop_status) "
    "VALUES (:f, clock_timestamp(), :c) ON CONFLICT (fingerprint) DO UPDATE SET "
    "stopped_at = clock_timestamp(), stop_status = :c, cleared_at = NULL, "
    "updated_at = clock_timestamp() WHERE data.credential_state.stopped_at IS NULL "
    "RETURNING fingerprint"
)
_BOT_ID_WAIT = (
    "SELECT stopped_at, stop_status, next_try FROM data.credential_state WHERE fingerprint = :f"
)
_BOT_ID_FAILED = (
    "INSERT INTO data.credential_state (fingerprint, bootstrap_failures) VALUES (:f, 1) "
    "ON CONFLICT (fingerprint) DO UPDATE SET "
    "bootstrap_failures = least(data.credential_state.bootstrap_failures + 1, 100), "
    "updated_at = clock_timestamp() RETURNING bootstrap_failures"
)
_NEXT_TRY = "UPDATE data.credential_state SET next_try = :t WHERE fingerprint = :f"
_BOT_ID_OK = (
    "UPDATE data.credential_state SET bootstrap_failures = 0, next_try = NULL, "
    "updated_at = clock_timestamp() WHERE fingerprint = :f AND bootstrap_failures > 0"
)
#: Every stop but the deployment's own credential's (`:f`, NULL when it names none).
_CLEAR = (
    "UPDATE data.credential_state SET cleared_at = clock_timestamp(), "
    "updated_at = clock_timestamp() WHERE fingerprint IS DISTINCT FROM :f "
    "AND stopped_at IS NOT NULL AND cleared_at IS NULL"
)


def fingerprint(token: SecretStr) -> Fingerprint:
    """The credential's fingerprint: the first 16 hex digits of
    sha256("daimon.data.credential/" + the credential)."""
    digest = hashlib.sha256(b"daimon.data.credential/" + token.get_secret_value().encode())
    return Fingerprint(digest.hexdigest()[:16])


class CredentialStopped(DaimonError):
    """Discord refused the bot's credential (401): nothing more is asked with it."""

    code: Literal["credential_stopped"] = "credential_stopped"

    def __init__(self) -> None:
        super().__init__("Discord refused the bot's credential: it is stopped")


class _Row(BaseModel):
    model_config = ConfigDict(frozen=True)


@dataclass(frozen=True, slots=True)
class CredentialStop:
    """A stopped credential: when Discord refused it, and with what status."""

    stopped_at: datetime
    status: int


class _Stopped(_Row):
    stopped_at: datetime
    stop_status: int


class _BotId(_Row):
    stopped_at: datetime | None
    stop_status: int | None
    next_try: datetime | None


class _Failures(_Row):
    bootstrap_failures: int


def backoff(failures: int) -> timedelta:
    """The wait after the bot's own-id request failed `failures` times in a row."""
    return min(BACKOFF_FIRST * (1 << min(max(failures - 1, 0), 10)), BACKOFF_MAX)


async def stop_of(conn: AsyncConnection, credential: Fingerprint) -> CredentialStop | None:
    """The credential's stop, if it is stopped, in the caller's transaction."""
    got = await first_row(conn, _Stopped, _STOPPED, {"f": credential})
    return None if got is None else CredentialStop(got.stopped_at, got.stop_status)


async def clear_stop(engine: AsyncEngine, current: Fingerprint | None) -> Cleared:
    """An operator clears the stop of every refused credential but the deployment's own
    (`current`, None when it names none): `in_use` while that one is refused itself, else
    `cleared`, or `not_stopped` when nothing was left to clear. A refused credential stays
    refused: a worker still using it stays stopped."""
    async with engine.begin() as conn:
        done = await conn.execute(text(_CLEAR), {"f": current})
        own = None if current is None else await stop_of(conn, current)
    if own is not None:
        return "in_use"
    return "cleared" if done.rowcount > 0 else "not_stopped"


class Credentials(Leased):
    """The store's reads and writes of a credential's stop and of its own-id back-off."""

    async def stopped(self, credential: Fingerprint) -> bool:
        """Whether Discord ever refused the credential: a refused one stays stopped."""
        async with self.engine.begin() as conn:
            return await stop_of(conn, credential) is not None

    async def stop(self, credential: Fingerprint, status: int) -> None:
        """Discord refused the credential: it is stopped, the first time kept, and the log
        says so once."""
        async with self.engine.begin() as conn:
            got = await conn.execute(text(_STOP), {"f": credential, "c": status})
            first = got.first() is not None
        if first:
            log.error("data.credential.stopped", status=status)

    async def bot_id_wait(self, credential: Fingerprint) -> datetime | None:
        """Before the bot's own-id request: `CredentialStopped` when the credential is
        stopped; the stored next try while its back-off lasts, by the schedule's clock; else
        None."""
        async with self.engine.begin() as conn:
            got = await first_row(conn, _BotId, _BOT_ID_WAIT, {"f": credential})
        if got is None:
            return None
        if got.stopped_at is not None:
            raise CredentialStopped
        now = await self.clock()
        return got.next_try if got.next_try is not None and got.next_try > now else None

    async def bot_id_failed(self, credential: Fingerprint) -> datetime:
        """The bot's own-id request failed: one more failure in a row, and the next try after
        `backoff`, stored. Returns that time."""
        now = await self.clock()
        async with self.engine.begin() as conn:
            got = await first_row(conn, _Failures, _BOT_ID_FAILED, {"f": credential})
            failures = 1 if got is None else got.bootstrap_failures
            after = now + backoff(failures)
            await conn.execute(text(_NEXT_TRY), {"f": credential, "t": after})
        return after

    async def bot_id_ok(self, credential: Fingerprint) -> None:
        """The bot's own-id request answered: its back-off is over."""
        async with self.engine.begin() as conn:
            await conn.execute(text(_BOT_ID_OK), {"f": credential})
