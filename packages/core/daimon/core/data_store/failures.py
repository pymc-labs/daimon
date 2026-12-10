"""How code that handles copied content logs a failure: by its type, never its text.

An exception's message, its cause, its arguments and a failed statement's text can quote
copied words: a driver quotes the value it could not send, Postgres quotes the row a
constraint refused. Production's redaction catches credentials, not prose. So the data
package, and each adapter module that reads or writes copied content, logs a failure through
`log_failure` alone: a fixed event name, the error's type, the database's error code when
there is one, and the ids the caller gives. `tests/parity/test_failure_logs.py` finds every
other log call there that is given an exception.
"""

from __future__ import annotations

from typing import Literal, Protocol

from sqlalchemy.exc import DBAPIError

type Level = Literal["debug", "info", "warning", "error"]
type Id = str | int | float | bool | None


class Logger(Protocol):
    def debug(self, event: str, **kw: Id) -> object: ...
    def info(self, event: str, **kw: Id) -> object: ...
    def warning(self, event: str, **kw: Id) -> object: ...
    def error(self, event: str, **kw: Id) -> object: ...


def log_failure(
    log: Logger, event: str, err: BaseException, /, *, level: Level = "error", **ids: Id
) -> None:
    """Log `event` with the error's class (`error_type`), its SQLSTATE (`sql_state`) when the
    database raised it, and `ids`; never its message, cause, arguments or traceback."""
    fields: dict[str, Id] = {"error_type": type(err).__name__, **ids}
    if (code := sql_state(err)) is not None:
        fields["sql_state"] = code
    match level:
        case "debug":
            log.debug(event, **fields)
        case "info":
            log.info(event, **fields)
        case "warning":
            log.warning(event, **fields)
        case "error":
            log.error(event, **fields)


def sql_state(exc: BaseException) -> str | None:
    """The SQLSTATE the server sent with a database error, which the driver's error carries as
    its ``sqlstate``; None for any other error."""
    if not isinstance(exc, DBAPIError) or exc.orig is None:
        return None
    state: object = vars(exc.orig).get("sqlstate")
    return state if isinstance(state, str) else None
