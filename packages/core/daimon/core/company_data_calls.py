"""Record each call to a company-data server without touching the call.

`CallLog.call` wraps one logical call. Code further down says how it ended with `note`, and how
long the server took with `server_time`; both do nothing outside a call. When the call ends its
row goes on a short in-memory queue, and one background task stores the queue over its own
database connection. A call never waits for that task and never fails because of it.

What can be lost: with the database away the queue keeps `CAPACITY` rows and tries again; past
that new rows are dropped. A process that is killed loses what it holds. Each loss that the
process sees is logged as `company_data.calls_dropped` with its count.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Generator, Iterable
from contextlib import contextmanager
from contextvars import Context, ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Final

import structlog
from daimon.core.config import DoorServer
from daimon.core.db_transient import database_failure_passes, sqlstate
from daimon.core.ops_catalog import OTHER, clean_reason
from daimon.core.stores.company_data_calls import Call, Entry, Outcome, Place, add_calls
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

CAPACITY: Final = 1000
_BATCH: Final = 200
_GATHER_S: Final = 1.0
_WRITE_TIMEOUT_S: Final = 10.0
_LONGEST_PAUSE_S: Final = 60.0
_CLOSE_WITHIN_S: Final = 5.0
_TRIES: Final = 3
"""For a batch the database refuses. One it cannot take now is kept."""


@dataclass(slots=True)
class OpenCall:
    """A call in progress. Ids and fixed words only."""

    tenant_id: uuid.UUID
    account_id: uuid.UUID | None
    agent_id: uuid.UUID | None
    server: str
    tool: str
    entry: Entry
    platform: str
    place: Place | None = None
    routine_id: uuid.UUID | None = None
    sitting_id: uuid.UUID | None = None
    outcome: Outcome | None = None
    reason: str | None = None
    server_ms: int | None = None
    counted: bool = True
    at: datetime = field(default_factory=lambda: datetime.now(UTC))


_open: ContextVar[OpenCall | None] = ContextVar("company_data_call", default=None)


def open_call() -> OpenCall | None:
    """The call this code runs for, if one is being recorded."""
    return _open.get()


def note(outcome: Outcome, reason: str | None = None) -> None:
    """Say how the open call ended. The last word counts."""
    if (call := _open.get()) is not None:
        call.outcome, call.reason = outcome, clean_reason(reason)


@contextmanager
def server_time() -> Generator[None]:
    """Time the exchange with the server, apart from Daimon's own checks."""
    began = time.monotonic()
    try:
        yield
    finally:
        if (call := _open.get()) is not None:
            call.server_ms = _ms_since(began)


def called_tool(doors: Iterable[DoorServer], server: str | None, tool: object) -> tuple[str, str]:
    """The declared names of a call. A name nobody declared is a caller's own text: `other`."""
    found = [door for door in doors if server is None or door.name == server]
    if len(found) != 1:
        return OTHER, OTHER
    (door,) = found
    declared = isinstance(tool, str) and tool in dict(door.door.tools)
    return door.name, str(tool) if declared else OTHER


def _ms_since(began: float) -> int:
    return round((time.monotonic() - began) * 1000)


class CallLog:
    """One process's queue of finished calls and the task that stores them."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession] | None,
        *,
        capacity: int = CAPACITY,
        gather_s: float = _GATHER_S,
        write_timeout_s: float = _WRITE_TIMEOUT_S,
    ) -> None:
        self._sessions = sessions
        self._capacity, self._gather_s = capacity, gather_s
        self._write_timeout_s = write_timeout_s
        self._rows: list[Call] = []
        self._dropped = 0
        self._task: asyncio.Task[None] | None = None
        self._closing = asyncio.Event()

    @contextmanager
    def call(self, call: OpenCall) -> Generator[OpenCall]:
        """Record what runs inside as one call. Code that never notes an end counts as failed."""
        began, token = time.monotonic(), _open.set(call)
        try:
            yield call
        except BaseException as error:
            if call.outcome is None:
                stopped = isinstance(error, asyncio.CancelledError)
                note("failed", "cancelled" if stopped else "error")
            raise
        finally:
            _open.reset(token)
            if call.counted and self._sessions is not None:
                self._keep(call, _ms_since(began))

    def _keep(self, call: OpenCall, ms: int) -> None:
        try:
            if len(self._rows) >= self._capacity:
                self._dropped += 1
                return
            self._rows.append(
                Call(
                    id=uuid.uuid4(),
                    at=call.at,
                    tenant_id=call.tenant_id,
                    account_id=call.account_id,
                    agent_id=call.agent_id,
                    server=call.server,
                    tool=call.tool,
                    place=call.place,
                    entry=call.entry,
                    routine_id=call.routine_id,
                    platform=call.platform,
                    outcome=call.outcome or "failed",
                    reason=call.reason if call.outcome else "unclassified",
                    sitting_id=call.sitting_id,
                    ms=ms,
                    server_ms=call.server_ms,
                )
            )
            if self._task is None or self._task.done():
                # Its own context: the task must not carry the first caller's.
                self._task = asyncio.create_task(
                    self._store(), name="company_data.call_log", context=Context()
                )
        except Exception as error:
            # Boundary: counting a call must never break the call.
            self._dropped += 1
            log.warning("company_data.call_unrecorded", error_type=type(error).__name__)

    async def _store(self) -> None:
        """Store the queue in batches until it is empty, then end."""
        assert self._sessions is not None
        pause, refused = self._gather_s, 0
        while self._rows:
            await self._wait(pause)
            batch = self._rows[:_BATCH]
            try:
                async with asyncio.timeout(self._write_timeout_s), self._sessions.begin() as db:
                    await add_calls(db, batch)
            except Exception as error:
                # Boundary: a database that is away or refuses a row must not end the task.
                log.warning(
                    "company_data.calls_unsaved",
                    waiting=len(self._rows),
                    error_type=type(error).__name__,
                    sqlstate=sqlstate(error),
                )
                away = isinstance(error, TimeoutError) or database_failure_passes(
                    error, during_database_io=True
                )
                refused = 0 if away else refused + 1
                if refused >= _TRIES:
                    del self._rows[: len(batch)]
                    self._dropped += len(batch)
                    refused = 0
                self._report_dropped()
                if self._closing.is_set():
                    return
                pause = min(pause * 2, _LONGEST_PAUSE_S)
            else:
                del self._rows[: len(batch)]
                self._report_dropped()
                pause, refused = self._gather_s, 0

    async def _wait(self, seconds: float) -> None:
        try:
            async with asyncio.timeout(seconds):
                await self._closing.wait()
        except TimeoutError:
            pass

    def _report_dropped(self) -> None:
        if self._dropped:
            log.warning("company_data.calls_dropped", count=self._dropped)
            self._dropped = 0

    async def close(self) -> None:
        """Store what waits, for a few seconds at most, then count the rest as dropped."""
        self._closing.set()
        task = self._task
        if task is not None:
            await asyncio.wait({task}, timeout=_CLOSE_WITHIN_S)
            if not task.done():
                task.cancel()
        self._dropped += len(self._rows)
        self._rows.clear()
        self._report_dropped()
        if task is not None and not task.done():
            # Give the cancelled transaction time to release its connection.
            await asyncio.wait({task}, timeout=1)
