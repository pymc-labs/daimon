"""A batch Postgres aborts to break a deadlock, tried again: one rule for every command that
works in batches (`purge`, `word-handling`, `scrub`).

Each batch is its own transaction, so an aborted one rolls back whole and the batches before
it stay committed: trying it again, or running the command again, takes up where the last
committed batch left off. Two commands, or a command and the copy, can lock the same rows in
the other order (a purge deletes a day's chunks by cascade while word handling rewrites them);
Postgres then aborts one of them. A batch aborted `BATCH_TRIES` times ends the command with
`BatchStopped`, which the command turns into the one line the operator reads.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Final

from daimon.core.db_transient import sqlstate
from sqlalchemy.exc import DBAPIError

#: How many times one batch is tried while Postgres aborts it to break a deadlock.
BATCH_TRIES: Final = 3
_DEADLOCK: Final = "40P01"


class BatchStopped(Exception):
    """Postgres aborted one batch to break a deadlock `BATCH_TRIES` times; nothing of that
    batch was written."""


async def deadlock_retried[T](batch: Callable[[], Awaitable[T]]) -> T:
    """``batch``, a whole transaction, run again while Postgres aborts it as a deadlock, at
    most `BATCH_TRIES` times in all; any other error is raised as it is."""
    for _ in range(BATCH_TRIES - 1):
        try:
            return await batch()
        except DBAPIError as error:
            if sqlstate(error) != _DEADLOCK:
                raise
    try:
        return await batch()
    except DBAPIError as error:
        if sqlstate(error) != _DEADLOCK:
            raise
        raise BatchStopped(f"a batch was aborted as a deadlock {BATCH_TRIES} times") from error
