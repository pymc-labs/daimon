"""Which processes admit chat messages, what each understands, and their heartbeat.

A process registers before its first claim, as a `reader` (it honours the message
record) or a `writer` (it also writes it), and beats while it lives. An owner key
names one process for good, so a registration outlives its process for as long as a
message row carries its key.
"""

from __future__ import annotations

from datetime import timedelta
from typing import TYPE_CHECKING, Any, Literal, cast

from daimon.core._models import MessageWorker
from daimon.core.stores.worker_ownership import alive
from sqlalchemy import (
    BigInteger,
    ColumnElement,
    CursorResult,
    SQLColumnExpression,
    any_,
    delete,
    exists,
    func,
    literal,
    not_,
    select,
    update,
)
from sqlalchemy.dialects.postgresql import ARRAY, insert
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:  # `message_endings` imports `writer` from here.
    from daimon.core.stores.message_endings import MessageRows


async def register_worker(
    session: AsyncSession, *, owner_key: int, platform: str, mode: Literal["reader", "writer"]
) -> bool:
    """Record a starting process as alive. True only when this call registered it.

    False for a key that is already registered, whoever by, alive or not: a key names one
    process for good, so this one must not start on it. The registration stays as it is.
    """
    registered = await session.scalar(
        insert(MessageWorker)
        .values(
            owner_key=owner_key, platform=platform, mode=mode, last_seen_at=func.clock_timestamp()
        )
        .on_conflict_do_nothing(index_elements=[MessageWorker.owner_key])
        .returning(MessageWorker.owner_key)
    )
    return registered is not None


async def register_stopped_worker(
    session: AsyncSession, *, owner_key: int, platform: str, mode: Literal["reader", "writer"]
) -> None:
    """Record a process that no longer counts as alive and whose registration was pruned.

    For a message row it still leaves under its key: what finishes a dead process's rows
    looks at its registration. It starts out stopped, so no beat revives it.
    """
    await session.execute(
        insert(MessageWorker)
        .values(owner_key=owner_key, platform=platform, mode=mode, last_seen_at=None)
        .on_conflict_do_nothing(index_elements=[MessageWorker.owner_key])
    )
    await session.flush()


async def beat_worker(session: AsyncSession, *, owner_key: int, silent_for_s: float) -> bool:
    """Refresh a process's heartbeat; False when it is not registered, has stopped, or was
    silent for `silent_for_s`. At most the grace, or a process that others already count as
    dead could come back.

    One statement that may commit by itself. In a transaction, commit right after it: until
    then it keeps the row locked. A prune that holds this row makes it wait.
    """
    result = await session.execute(
        update(MessageWorker)
        .where(
            MessageWorker.owner_key == owner_key,
            MessageWorker.last_seen_at > func.clock_timestamp() - timedelta(seconds=silent_for_s),
        )
        .values(last_seen_at=func.clock_timestamp())
    )
    await session.flush()
    return cast(CursorResult[Any], result).rowcount > 0


async def stop_worker(session: AsyncSession, *, owner_key: int) -> None:
    """Record a clean stop, so a successor need not wait out the grace. Its mode stays.

    One statement, like a heartbeat.
    """
    await session.execute(
        update(MessageWorker).where(MessageWorker.owner_key == owner_key).values(last_seen_at=None)
    )
    await session.flush()


async def others_alive(session: AsyncSession, *, me: int) -> list[int]:
    """The registered processes, without this one, that count as alive."""
    key = MessageWorker.owner_key
    found = await session.execute(select(key).where(key != me, alive(key)))
    return list(found.scalars())


def writer(owner: SQLColumnExpression[int] | int) -> ColumnElement[bool]:
    """Whether a process is registered as a writer, alive or not, as SQL like `alive`."""
    worker = MessageWorker.__table__.alias()
    return (
        exists()
        .where(worker.c.owner_key == owner, worker.c.mode == "writer")
        .correlate_except(worker)
    )


async def pin_worker(session: AsyncSession, *, owner_key: int) -> bool:
    """Keep a process's registration until commit: a prune waits, then sees its new rows.
    False when it has none: it never registered, or it was pruned while it still ran.

    Heartbeats and stops change no key column, so they do not wait.
    """
    pinned = await session.scalar(
        select(MessageWorker.owner_key)
        .where(MessageWorker.owner_key == owner_key)
        .with_for_update(read=True, key_share=True)
    )
    return pinned is not None


async def prune_workers(session: AsyncSession, *, platform: str, rows: MessageRows) -> int:
    """Forget a platform's dead processes that no message row names any more. Never by age.

    The dead ones are locked first, so a heartbeat that is still committing is seen by the
    DELETE, which starts after it. Only those: a process that died during the wait was
    never locked, and is left for the next prune. The caller commits right after it and
    has no other write pending in the session: the locks make heartbeats and stops wait.
    """
    dead = (MessageWorker.platform == platform, not_(alive(MessageWorker.owner_key)))
    locked = await session.scalars(
        select(MessageWorker.owner_key)
        .where(*dead)
        .order_by(MessageWorker.owner_key)
        .with_for_update()
    )
    candidates = locked.all()
    if not candidates:
        return 0
    result = await session.execute(
        delete(MessageWorker).where(
            # One array: a parameter for each key would fail above 32,767 of them, every time.
            MessageWorker.owner_key == any_(literal(list(candidates), ARRAY(BigInteger()))),
            *dead,
            not_(
                exists()
                .where(rows.table.c.owner_key == MessageWorker.owner_key)
                .correlate_except(rows.table)
            ),
        )
    )
    await session.flush()
    return cast(CursorResult[Any], result).rowcount
