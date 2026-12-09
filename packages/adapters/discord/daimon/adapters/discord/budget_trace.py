"""Chat's report of the refused Discord answers it meets, for the background clients' budget.

discord.py takes an `aiohttp.TraceConfig` (`http_trace`). `BudgetTrace.config` gives one whose
request-end callback only records, in memory: a count of refused answers (401, 403, 429) per
minute and status, and the latest end of a global 429's cooldown. It never awaits I/O, so chat
never waits for the budget, and chat never draws on it.

One writer task writes what is recorded `wait` seconds after the first record, however busy
chat is, in one transaction on main's login bounded by `write_timeout`:

- the gate (`any_workspace_on`) is read in that transaction, with no cache: with Demo chat off
  in every Discord workspace the batch is dropped and nothing is written;
- a write that fails or times out logs `discord.budget_trace.write_failed`, keeps its batch and
  merges it with newer records for the next interval. A minute wholly outside the refusal
  window is dropped there, so memory holds at most the window's minutes for each status.
"""

from __future__ import annotations

import asyncio
import math
from collections import Counter
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import TypedDict

import aiohttp
import structlog
from daimon.core.config import Settings
from daimon.core.ids import BotId
from daimon.core.limits.discord_budget import (
    REFUSAL_WINDOW,
    REFUSED,
    any_workspace_on,
    cool,
    refused,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

#: A count of refused answers: the minute they fell in and their status.
type Minute = tuple[datetime, int]


def _now() -> datetime:
    return datetime.now(UTC)


def _minute(at: datetime) -> datetime:
    return at.replace(second=0, microsecond=0)


def _seconds(raw: str | None) -> float:
    """A header's seconds; anything unreadable, negative or endless is none."""
    try:
        seconds = float(raw or 0)
    except ValueError:
        return 0.0
    return seconds if math.isfinite(seconds) and seconds > 0 else 0.0


class BudgetTrace:
    """Records chat's refused answers and writes them to the bot's budget, never in the way of
    a request. `sessionmaker` opens a session on main's login; `bot` gives the bot's user id
    once it is known, and until then a batch is kept."""

    def __init__(
        self,
        sessionmaker: Callable[[], AsyncSession],
        settings: Settings,
        bot: Callable[[], BotId | None],
        *,
        wait: float = 0.5,
        write_timeout: float = 2.0,
        clock: Callable[[], datetime] = _now,
    ) -> None:
        self._sessionmaker = sessionmaker
        self._settings = settings
        self._bot = bot
        self._wait = wait
        self._write_timeout = write_timeout
        self._clock = clock
        self._counts: Counter[Minute] = Counter()
        self._cool_until: datetime | None = None
        self._due = False
        self._writer: asyncio.Task[None] | None = None
        self.recorded = 0
        """Refused answers recorded."""
        self.writes = 0
        """Transactions that wrote."""
        self.failures = 0
        """Writes that failed or timed out, their batch kept."""
        self.dropped = 0
        """Refused answers not written because Demo chat was off everywhere at the write."""

    def config(self) -> aiohttp.TraceConfig:
        """The trace discord.py's HTTP client runs at the end of every request."""
        trace = aiohttp.TraceConfig()
        trace.on_request_end.append(self._on_request_end)
        return trace

    async def _on_request_end(
        self,
        _session: aiohttp.ClientSession,
        _context: SimpleNamespace,
        params: aiohttp.TraceRequestEndParams,
    ) -> None:
        try:
            headers = params.response.headers
            self.record(
                params.response.status,
                retry_after=_seconds(headers.get("Retry-After")),
                global_=headers.get("X-RateLimit-Global") == "true"
                or headers.get("X-RateLimit-Scope") == "global",
            )
        except Exception as err:  # a request handler's edge: never fails chat's request
            log.warning("discord.budget_trace.record_failed", err_type=type(err).__name__)

    def record(self, status: int, *, retry_after: float = 0.0, global_: bool = False) -> None:
        """One answer of chat's. Only a refused one is kept; no await, no I/O."""
        if status not in REFUSED:
            return
        now = self._clock()
        self.recorded += 1
        key = (_minute(now), status)
        if key not in self._counts:
            self._prune(now)
        self._counts[key] += 1
        if status == 429 and global_ and retry_after > 0:
            self._extend(now + timedelta(seconds=retry_after))
        self._kick()

    def _extend(self, until: datetime) -> None:
        if self._cool_until is None or until > self._cool_until:
            self._cool_until = until

    def _prune(self, now: datetime) -> None:
        """Drop each minute wholly outside the refusal window: it counts for nothing."""
        oldest = _minute(now - REFUSAL_WINDOW)
        for key in [k for k in self._counts if k[0] < oldest]:
            del self._counts[key]

    def _kick(self) -> None:
        self._due = True
        if self._writer is None or self._writer.done():
            self._writer = asyncio.get_running_loop().create_task(
                self._write_while_due(), name="discord.budget_trace"
            )

    async def _write_while_due(self) -> None:
        """Each write starts `wait` after the one before started (the first, after the first
        record), however busy chat is; one slower than `wait` is followed at once."""
        loop = asyncio.get_running_loop()
        start = loop.time() + self._wait
        while self._due:
            self._due = False
            await asyncio.sleep(max(0.0, start - loop.time()))
            start = loop.time() + self._wait
            await self.flush()

    async def flush(self) -> None:
        """Write what is recorded now. A failed write keeps its batch for the next interval."""
        counts, cool_until = self._counts, self._cool_until
        self._counts, self._cool_until = Counter(), None
        if not counts and cool_until is None:
            return
        bot = self._bot()
        try:
            if bot is None:  # not logged in yet: keep the batch
                written = None
            else:
                async with asyncio.timeout(self._write_timeout):
                    written = await self._write(bot, counts, cool_until)
        except Exception as err:  # a loop step: never fails chat; keep the batch, try again
            self.failures += 1
            log.warning("discord.budget_trace.write_failed", err_type=type(err).__name__)
            written = None
        if written is None:
            self._keep(counts, cool_until)
        elif written:
            self.writes += 1
        else:
            self.dropped += sum(counts.values())

    def _keep(self, counts: Counter[Minute], cool_until: datetime | None) -> None:
        self._counts.update(counts)
        self._prune(self._clock())
        if cool_until is not None:
            self._extend(cool_until)
        if self._counts or self._cool_until is not None:
            self._due = True

    async def _write(
        self, bot: BotId, counts: Counter[Minute], cool_until: datetime | None
    ) -> bool:
        """One transaction: the gate, then every count and the cooldown. False: Demo chat is
        off in every Discord workspace, and nothing was written."""
        async with self._sessionmaker() as session, session.begin():
            if not await any_workspace_on(session, self._settings):
                return False
            conn = await session.connection()
            for (minute, status), count in sorted(counts.items()):
                await refused(conn, bot, status=status, now=minute, count=count)
            if cool_until is not None:
                left = (cool_until - self._clock()).total_seconds()
                if left > 0:
                    await cool(conn, bot, scope="global", seconds=left)
        return True

    async def settle(self) -> None:
        """Tests only: wait until nothing recorded is left to write or keep trying."""
        while self._writer is not None and not self._writer.done():
            await self._writer


class TraceOptions(TypedDict, total=False):
    """The keyword discord.py's client takes its HTTP trace by, when there is one."""

    http_trace: aiohttp.TraceConfig


def budget_trace_options(
    settings: Settings,
    sessionmaker: async_sessionmaker[AsyncSession],
    bot: Callable[[], BotId | None],
) -> TraceOptions:
    """The chat process's trace for discord.py (`http_trace`), on main's sessions, where a data
    store is set up and so the copy can run; elsewhere none, and discord.py traces nothing."""
    if settings.data_store.url is None:
        return {}
    return {"http_trace": BudgetTrace(sessionmaker, settings, bot).config()}
