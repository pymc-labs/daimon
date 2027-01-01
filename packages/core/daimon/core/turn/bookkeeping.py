"""Durable turn cleanup shared by adapters.

The callers retain their admission gates, snapshots and transport error
handling. Most store and provider calls are injected so each adapter keeps its
existing failure policy. A turn's own marker goes through `write_turn_marker` and
`release_turn_marker` only.
"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime
from functools import partial
from typing import Protocol
from uuid import UUID

from anthropic import AsyncAnthropic
from daimon.core.db_transient import is_database_io_failure
from daimon.core.ma import interrupt_orphaned_session
from daimon.core.stores.domain import ThreadSessionRow
from daimon.core.stores.thread_sessions import (
    clear_active_turn_if_message_id,
    mark_dead,
    mark_turn_active,
)
from daimon.core.turn.running import RunningTurns
from mux.contracts.ids import Scope
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


class CompareClearMarker(Protocol):
    async def __call__(
        self, session: AsyncSession, *, id: UUID, expected_message_id: str
    ) -> bool: ...


class InterruptSession(Protocol):
    async def __call__(self, *, session_id: str) -> bool: ...


@dataclass(frozen=True, slots=True, eq=False)
class TurnMarker:
    """One turn's marker: the message its records name, and every record it is or may be on.

    `message_id` is the id that is written. A later card or the answer never replaces it.
    """

    message_id: str
    records: set[UUID] = field(default_factory=set[UUID])


async def write_turn_marker(
    sessionmaker: async_sessionmaker[AsyncSession],
    marker: TurnMarker,
    mapping_id: UUID,
    *,
    now: datetime,
    deadline: datetime,
    owner_key: int | None = None,
    channel_id: str | None = None,
) -> None:
    """Mark the record as running this turn. The caller releases `marker` in a `finally`.

    The record is noted first: the write can commit and still raise. Releasing a write that
    never committed changes nothing. A record holds one marker, so this write replaces that
    of another turn still running on it, which then runs unmarked once this one ends.
    """
    marker.records.add(mapping_id)
    async with sessionmaker.begin() as session:
        await mark_turn_active(
            session,
            id=mapping_id,
            active_turn_message_id=marker.message_id,
            now=now,
            owner_key=owner_key,
            active_turn_channel_id=channel_id,
            deadline=deadline,
        )


async def release_turn_marker(
    sessionmaker: async_sessionmaker[AsyncSession],
    running_turns: RunningTurns,
    marker: TurnMarker | None,
    *,
    turn_finished: bool,
) -> None:
    """Clear an ended turn's marker wherever it still is, each record in its own transaction.

    The marker says that the provider may still be working on the turn, or hold an answer
    nobody has. So a turn unwinding from the ending process's cancel keeps it, for the next
    process's orphan sweep, unless `turn_finished`. What the card shows is another question,
    which the sweep asks the card's own record. A record that names another turn's message
    keeps it. Every record is tried before a database failure is raised.
    """
    if marker is None or (running_turns.is_drain_cancel() and not turn_finished):
        return
    failure: Exception | None = None
    for mapping_id in tuple(marker.records):
        try:
            async with sessionmaker.begin() as session:
                await clear_active_turn_if_message_id(
                    session, id=mapping_id, expected_message_id=marker.message_id
                )
        except Exception as error:
            if not is_database_io_failure(error):
                raise
            failure = failure or error
    if failure is not None:
        raise failure


async def recover_orphan_marker(
    sessionmaker: async_sessionmaker[AsyncSession],
    row: ThreadSessionRow,
    *,
    clear: CompareClearMarker,
    interrupt: InterruptSession,
) -> bool:
    """Clear the snapshot marker only with an interrupt or a dead mapping.

    Callers edit the card first. A moved marker keeps its new owner and its
    session running. If the interrupt is unconfirmed, mark the old mapping
    dead so the next turn prepares a fresh MA session. Database errors
    propagate into the existing boot retry.
    """
    if row.active_turn_message_id is None:
        return False
    async with sessionmaker.begin() as session:
        cleared = await clear(session, id=row.id, expected_message_id=row.active_turn_message_id)
        if cleared and not await interrupt(session_id=row.ma_session_id):
            await mark_dead(session, id=row.id)
    return cleared


def orphan_scope(row: ThreadSessionRow, *, platform: str) -> Scope | None:
    """The scope a boot sweep interrupts an orphaned session under."""
    if row.account_id is None:
        return None
    return Scope(
        tenant_id=str(row.tenant_id),
        account_id=str(row.account_id),
        principal_id="daimon",
        authorization_id=f"{platform}-orphan-sweep",
    )


async def retire_orphan_marker(
    sessionmaker: async_sessionmaker[AsyncSession],
    anthropic: AsyncAnthropic,
    row: ThreadSessionRow,
    *,
    platform: str,
    interrupt: bool = True,
) -> bool:
    """`recover_orphan_marker` with the stores' compare-and-clear and the MA interrupt.

    A turn whose card already holds its answer, or that was just given the
    finished answer, is idle at the provider: pass `interrupt=False` for it.
    """

    async def finished(*, session_id: str) -> bool:
        return True

    return await recover_orphan_marker(
        sessionmaker,
        row,
        clear=clear_active_turn_if_message_id,
        interrupt=partial(
            interrupt_orphaned_session, anthropic, scope=orphan_scope(row, platform=platform)
        )
        if interrupt
        else finished,
    )


async def reconcile_found_card(
    *,
    expected_message_id: str | None,
    recovered_message_id: str,
    record: Callable[[str], Awaitable[bool]],
    edit: Callable[[], Awaitable[bool]],
    retire: Callable[[str], Awaitable[None]],
) -> None:
    """Record a recovered id before edits; retire only after every edit succeeds."""
    if expected_message_id is None:
        if not await record(recovered_message_id):
            return
        expected_message_id = recovered_message_id
    if await edit():
        await retire(expected_message_id)
