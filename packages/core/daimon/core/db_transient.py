"""Which database failures another try may clear, read off Postgres's code: one rule for
the turn path (`channel_backend.transient_failure`) and lead intake (`passing_failure`),
and the loop that runs one transaction again after such a failure (`retry_transaction`)."""

from __future__ import annotations

import asyncio
import random
import re
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Final

import structlog

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()

_SQLSTATE: Final = re.compile(r"^[0-9A-Z]{5}$")
#: Codes a retry can clear: a serialization failure or deadlock, a lock not granted, a
#: statement or idle-transaction timeout, too many connections, and a server shutting down
#: or starting up. The whole 08 connection class counts too, but for `_NEVER`.
TRANSIENT_SQLSTATES: Final = frozenset(
    {"40001", "40P01", "55P03", "57014", "53300", "57P01", "57P02", "57P03", "25P03"}
)
#: Connection-class codes that fail the same way on every try: a malformed message.
_NEVER: Final = frozenset({"08P01"})


def sqlstate(error: BaseException) -> str | None:
    """A database error's five-character code: on the error itself (a driver's), or on
    the driver error SQLAlchemy wraps, which its asyncpg adapter keeps as `orig`, with the
    driver's own error as that one's cause."""
    orig = getattr(error, "orig", None)
    for candidate in (error, orig, getattr(orig, "__cause__", None)):
        for attribute in ("sqlstate", "pgcode"):
            code = getattr(candidate, attribute, None)
            if isinstance(code, str) and _SQLSTATE.match(code):
                return code
    return None


def transient_sqlstate(code: str | None) -> bool:
    """Whether a database failure with this code may pass on another try."""
    if code is None or code in _NEVER:
        return False
    return code in TRANSIENT_SQLSTATES or code.startswith("08")


def database_failure_passes(error: BaseException) -> bool:
    """A database failure another try may clear: a transient code, a pool timeout, or an
    operational error with no code (a connection that went before Postgres answered). Both
    paths ask this of each error they meet; a code that would fail every try does not pass."""
    from sqlalchemy.exc import OperationalError
    from sqlalchemy.exc import TimeoutError as PoolTimeoutError

    if isinstance(error, PoolTimeoutError):
        return True
    code = sqlstate(error)
    if code is not None:
        return transient_sqlstate(code)
    return isinstance(error, OperationalError)


async def retry_transaction[T](
    sessions: async_sessionmaker[AsyncSession],
    work: Callable[[AsyncSession], Awaitable[T]],
    *,
    states: frozenset[str],
    attempts: int,
    pause: tuple[float, float],
    event: str,
    **fields: object,
) -> T:
    """Run `work` in a transaction of its own, and run it again from the start, in a new
    one, when Postgres rolls it back with a code in `states`, up to `attempts` times. Each
    retry logs `event` with `fields` and first waits a random `pause` (seconds, low and
    high) times the attempt. The last failure, or any other error, reaches the caller.
    Only database work belongs in `work`: a call to another service would run again too.
    Erasure (`purge_account`) and the personal GitHub sign-in callback use it."""
    from sqlalchemy.exc import DBAPIError

    for attempt in range(1, attempts + 1):
        try:
            async with sessions.begin() as session:
                return await work(session)
        except DBAPIError as error:
            if sqlstate(error) not in states or attempt == attempts:
                raise
            log.warning(event, attempt=attempt, error=str(error), **fields)
            await asyncio.sleep(random.uniform(*pause) * attempt)
    raise AssertionError("unreachable")
