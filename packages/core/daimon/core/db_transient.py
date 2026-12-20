"""Classify database failures that another try may clear."""

from __future__ import annotations

import errno
import re
import socket
from ipaddress import ip_address
from typing import Final, cast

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


def database_failure_passes(error: BaseException, *, during_database_io: bool = False) -> bool:
    """Use the server's code when available. A connection can fail before Postgres answers."""
    from sqlalchemy.exc import DBAPIError, OperationalError
    from sqlalchemy.exc import TimeoutError as PoolTimeoutError

    code = sqlstate(error)
    if code is not None:
        return transient_sqlstate(code)
    if during_database_io and _combined_refusals(error):
        return True
    # asyncpg can raise a bare OSError. Mixed I/O callers cannot attribute it to the database.
    return (
        isinstance(error, (OperationalError, PoolTimeoutError))
        or (isinstance(error, DBAPIError) and error.connection_invalidated)
        or (
            during_database_io
            and isinstance(error, OSError)
            and (
                isinstance(error, (ConnectionError, TimeoutError))
                or error.errno in {errno.ENETDOWN, errno.ENETUNREACH, errno.EHOSTUNREACH}
                or (isinstance(error, socket.gaierror) and error.errno == socket.EAI_AGAIN)
            )
        )
    )


_REFUSAL: Final = re.compile(
    rf"\[Errno {errno.ECONNREFUSED}\] Connect call failed "
    r"\('([0-9A-Fa-f:.]+)', ([0-9]{1,5})(, [0-9]+, [0-9]+)?\)"
)


def _refused_address(part: str) -> bool:
    match = _REFUSAL.fullmatch(part)
    if match is None or int(match[2]) > 65535:
        return False
    try:
        address = ip_address(match[1])
    except ValueError:
        return False
    return address.version == (6 if match[3] else 4)


def _combined_refusals(error: BaseException) -> bool:
    if isinstance(error, ExceptionGroup):
        members = cast(ExceptionGroup[Exception], error).exceptions
        return error.message == "create_connection failed" and all(
            isinstance(part, ConnectionRefusedError) and part.errno == errno.ECONNREFUSED
            for part in members
        )

    # asyncio flattens distinct connect errors unless the driver requests all_errors.
    if type(error) is not OSError or error.errno is not None or len(error.args) != 1:
        return False
    if error.__cause__ is not None or error.__context__ is not None:
        return False
    message = error.args[0]
    prefix = "Multiple exceptions: "
    if not isinstance(message, str) or not message.startswith(prefix):
        return False
    # Address tuples also contain commas. Split only before another errno.
    parts = re.split(r", (?=\[)", message[len(prefix) :])
    return len(parts) >= 2 and all(_refused_address(part) for part in parts)


def is_database_io_failure(error: BaseException) -> bool:
    """Recognize failures of a database-only operation, including permanent failures."""
    from sqlalchemy.exc import SQLAlchemyError

    return (
        isinstance(error, SQLAlchemyError)
        or sqlstate(error) is not None
        or database_failure_passes(error, during_database_io=True)
    )
