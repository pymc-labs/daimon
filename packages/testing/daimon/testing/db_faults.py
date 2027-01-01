"""One database failure at a chosen point, raised by the real engine."""

from __future__ import annotations

import errno
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Final

from sqlalchemy import Engine, event
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, SessionTransaction

#: How a write of a session record's running-turn marker starts. A turn's first one sets it.
MARK_TURN: Final = "UPDATE thread_sessions SET active_turn_"


@contextmanager
def database_refuses(statement: str, *, after: str = "") -> Iterator[list[str]]:
    """The first statement that starts with `statement` runs and then fails, as when the
    connection is lost, so its transaction rolls back.

    `after` waits for a statement that starts with it. Yields what was refused.
    """
    refused: list[str] = []
    waiting = bool(after)

    def ran(_conn: object, _cursor: object, sent: str, *_rest: object) -> None:
        nonlocal waiting
        if waiting:
            waiting = not sent.startswith(after)
        elif not refused and sent.startswith(statement):
            refused.append(statement)
            raise OperationalError(sent, {}, Exception("connection lost"))

    event.listen(Engine, "after_cursor_execute", ran)
    try:
        yield refused
    finally:
        event.remove(Engine, "after_cursor_execute", ran)


@contextmanager
def connection_refused(*, after: str = "") -> Iterator[list[str]]:
    """The next transaction a session opens gets no connection: the bare `OSError` of asyncpg,
    which SQLAlchemy does not wrap (`daimon.core.db_transient`).

    `after` waits for a statement that starts with it. Yields the refusal once it happened.
    """
    refused: list[str] = []
    waiting = bool(after)

    def ran(_conn: object, _cursor: object, sent: str, *_rest: object) -> None:
        nonlocal waiting
        waiting = waiting and not sent.startswith(after)

    def begin(*_args: object) -> None:
        if not waiting and not refused:
            refused.append("connection")
            raise ConnectionRefusedError(errno.ECONNREFUSED, "Connect call failed")

    event.listen(Engine, "after_cursor_execute", ran)
    event.listen(Session, "after_begin", begin)
    try:
        yield refused
    finally:
        event.remove(Engine, "after_cursor_execute", ran)
        event.remove(Session, "after_begin", begin)


@contextmanager
def commit_reply_lost(statement: str) -> Iterator[list[str]]:
    """The transaction of the first `statement` commits, and its caller sees a failure.

    Yields the statement once that has happened.
    """
    lost: list[str] = []
    sent_it = committed = False

    def before(_conn: object, _cursor: object, sent: str, *_rest: object) -> None:
        nonlocal sent_it
        sent_it = sent_it or sent.startswith(statement)

    def commit(_session: Session) -> None:
        nonlocal committed
        committed = committed or sent_it

    def end(_session: Session, _transaction: SessionTransaction) -> None:
        # Its connection is back in the pool by now.
        if committed and not lost:
            lost.append(statement)
            raise OperationalError("COMMIT", {}, Exception("connection lost"))

    event.listen(Engine, "before_cursor_execute", before)
    event.listen(Session, "after_commit", commit)
    event.listen(Session, "after_transaction_end", end)
    try:
        yield lost
    finally:
        event.remove(Engine, "before_cursor_execute", before)
        event.remove(Session, "after_commit", commit)
        event.remove(Session, "after_transaction_end", end)
