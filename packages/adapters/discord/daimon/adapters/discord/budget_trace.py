"""Chat's report of the refused Discord answers it meets, for the background clients' budget.

discord.py takes an `aiohttp.TraceConfig` (`http_trace`). `BudgetTrace.config` gives one whose
callbacks only record, in memory: a count of refused answers (401, 403, 429) per minute and
status, and the latest end of a global 429's cooldown. They never await I/O, so chat never
waits for the budget, and chat never draws on it. A 429 is global when its headers say so or,
failing them, when its body says ``"global": true``: the body is read from the callback aiohttp
runs as discord.py reads it, never read again.

Times are kept on a steady clock (`time.monotonic`), never chat's wall clock: a refusal is
written as the database's clock less its age, so the refusal window sits where the database's
clock puts it however far chat's clock is off.

One writer (`run`) writes what is recorded `wait` seconds after the first record, however busy
chat is, in one transaction on main's login: taking a connection from chat's pool waits at most
`write_timeout`, and the transaction has `write_timeout` more, its statements ended by the
database before that. Its owner runs it as a task of its own and cancels it (the bot: from when
it connects to `close`); nothing raises out of it but that cancel.

- The gate (`any_workspace_on`) is read in that transaction, with no cache, so at most once an
  interval: with Demo chat off in every Discord workspace the batch is dropped and nothing is
  written.
- Each minute and status is one statement whatever its count, so a batch costs the same when
  it is tried again.
- A write that fails or times out, or any other failure in the writer, logs
  `discord.budget_trace.write_failed` once, keeps its batch and merges it with newer records
  for the next interval. A count wholly outside the refusal window
  and a cooldown already over are dropped there; at most `MAX_HELD` counts are held.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import math
import time
from collections.abc import Callable
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Final, TypedDict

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
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

log = structlog.get_logger(__name__)

#: A count's key: the minute of the steady clock its answers fell in, and their status.
type Minute = tuple[int, int]

#: How long a count can still matter: its answers fall in some minute of the database's, and
#: that minute counts while any part of it is in the window.
_HELD_FOR: Final = REFUSAL_WINDOW.total_seconds() + 60
#: The most counts held at once, whatever the clock does: the steady minutes a count can still
#: matter in, for each refused status.
MAX_HELD: Final = (math.ceil(_HELD_FOR / 60) + 1) * len(REFUSED)
#: The largest answer body read for Discord's ``"global": true``; a 429's is a few dozen bytes.
_BODY_LIMIT: Final = 4096
#: The part of a write's time left that one of its statements may take before the database ends
#: it, so the database, not the trace's timeout, ends a statement held up by a lock.
_STATEMENT_SHARE: Final = 0.5
_STATEMENT_TIMEOUT: Final = text("SELECT pg_catalog.set_config('statement_timeout', :ms, true)")
#: The trace's name for a 429 whose headers did not say global, on its request's context.
_READ_BODY: Final = "daimon_budget_read_body"


def _seconds(raw: object) -> float:
    """Seconds from a header or a body; anything unreadable, negative or endless is none."""
    if isinstance(raw, bool) or not isinstance(raw, (str, int, float)):
        return 0.0
    try:
        seconds = float(raw)
    except ValueError:
        return 0.0
    return seconds if math.isfinite(seconds) and seconds > 0 else 0.0


def _global_seconds(body: bytes) -> float:
    """A 429 body's cooldown when it says ``"global": true``; otherwise none."""
    if len(body) > _BODY_LIMIT:
        return 0.0
    try:
        data: object = json.loads(body)
    except ValueError:
        return 0.0
    match data:
        case {"global": True, "retry_after": int() | float() as after}:
            return _seconds(after)
        case _:
            return 0.0


@dataclass(slots=True)
class _Tally:
    """Refused answers of one minute and status: how many, and when the latest was met."""

    count: int
    last: float


class BudgetTrace:
    """Records chat's refused answers and writes them to the bot's budget, never in the way of
    a request. `sessionmaker` opens a session on main's login; `bot` gives the bot's user id
    once it is known, and until then a batch is kept. `clock` is a steady clock in seconds."""

    def __init__(
        self,
        sessionmaker: Callable[[], AsyncSession],
        settings: Settings,
        bot: Callable[[], BotId | None],
        *,
        wait: float = 0.5,
        write_timeout: float = 2.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._sessionmaker = sessionmaker
        self._settings = settings
        self._bot = bot
        self._wait = wait
        self._write_timeout = write_timeout
        self._clock = clock
        self._tallies: dict[Minute, _Tally] = {}
        self._cool_until: float | None = None
        self._due = asyncio.Event()
        self._idle = asyncio.Event()
        self._idle.set()
        self.recorded = 0
        """Refused answers recorded."""
        self.writes = 0
        """Transactions that wrote."""
        self.failures = 0
        """Writes that failed or timed out, their batch kept."""
        self.dropped = 0
        """Refused answers not written because Demo chat was off everywhere at the write."""

    @property
    def held(self) -> int:
        """Counts held for the next write: at most `MAX_HELD`."""
        return len(self._tallies)

    @property
    def cooling(self) -> bool:
        """Whether a global cooldown is held for the next write."""
        return self._cool_until is not None

    def config(self) -> aiohttp.TraceConfig:
        """The trace discord.py's HTTP client runs at the end of every request."""
        trace = aiohttp.TraceConfig()
        trace.on_request_end.append(self._on_request_end)
        trace.on_response_chunk_received.append(self._on_body)
        return trace

    async def _on_request_end(
        self,
        _session: aiohttp.ClientSession,
        context: SimpleNamespace,
        params: aiohttp.TraceRequestEndParams,
    ) -> None:
        try:
            response = params.response
            headers = response.headers
            global_ = (
                headers.get("X-RateLimit-Global") == "true"
                or headers.get("X-RateLimit-Scope") == "global"
            )
            self.record(
                response.status,
                retry_after=_seconds(headers.get("Retry-After")),
                global_=global_,
            )
            if response.status == 429 and not global_:
                setattr(context, _READ_BODY, True)
        except Exception as err:  # a request handler's edge: never fails chat's request
            log.warning("discord.budget_trace.record_failed", err_type=type(err).__name__)

    async def _on_body(
        self,
        _session: aiohttp.ClientSession,
        context: SimpleNamespace,
        params: aiohttp.TraceResponseChunkReceivedParams,
    ) -> None:
        """The body of a 429 whose headers did not say global, as discord.py reads it."""
        try:
            if getattr(context, _READ_BODY, False):
                setattr(context, _READ_BODY, False)
                self.cool_globally(_global_seconds(params.chunk))
        except Exception as err:  # a request handler's edge: never fails chat's request
            log.warning("discord.budget_trace.record_failed", err_type=type(err).__name__)

    def record(self, status: int, *, retry_after: float = 0.0, global_: bool = False) -> None:
        """One answer of chat's. Only a refused one is kept; no await, no I/O."""
        if status not in REFUSED:
            return
        now = self._clock()
        self.recorded += 1
        self._count((math.floor(now / 60), status), _Tally(1, now), now)
        if status == 429 and global_:
            self.cool_globally(retry_after)
        self._kick()

    def cool_globally(self, seconds: float) -> None:
        """A global 429's cooldown, its answer already counted; no await, no I/O."""
        if seconds > 0:
            self._extend(self._clock() + seconds)
            self._kick()

    def _count(self, key: Minute, tally: _Tally, now: float) -> None:
        held = self._tallies.get(key)
        if held is not None:
            held.count += tally.count
            held.last = max(held.last, tally.last)
            return
        self._prune(now)
        self._tallies[key] = tally
        while len(self._tallies) > MAX_HELD:  # only when the clock went back: the first held goes
            del self._tallies[next(iter(self._tallies))]

    def _extend(self, until: float) -> None:
        if self._cool_until is None or until > self._cool_until:
            self._cool_until = until

    def _prune(self, now: float) -> None:
        """Drop each count wholly outside the refusal window: it counts for nothing."""
        for key in [k for k, t in self._tallies.items() if t.last <= now - _HELD_FOR]:
            del self._tallies[key]

    def _kick(self) -> None:
        self._idle.clear()
        self._due.set()

    async def run(self) -> None:
        """The writer, until its owner cancels it. Each write starts `wait` after the first
        record, or after the write before started, however busy chat is; one slower than
        `wait` is followed at once. A cancel ends it even when a failing rollback has
        swallowed the cancel inside a write."""
        loop = asyncio.get_running_loop()
        writer = asyncio.current_task()
        while True:
            _ = await self._due.wait()
            start = loop.time() + self._wait
            while self._due.is_set():
                self._due.clear()
                await asyncio.sleep(max(0.0, start - loop.time()))
                start = loop.time() + self._wait
                await self.flush()
                if writer is not None and writer.cancelling():
                    raise asyncio.CancelledError
            self._idle.set()

    async def flush(self) -> None:
        """Write what is recorded now. A failed write keeps its batch for the next interval.
        Nothing raises out of it but cancellation, and it logs at most once."""
        try:
            await self._flush()
        except Exception as err:  # a loop step: never fails chat; the batch is kept if it can be
            self.failures += 1
            with contextlib.suppress(Exception):
                log.warning("discord.budget_trace.write_failed", err_type=type(err).__name__)

    async def _flush(self) -> None:
        now = self._clock()
        self._prune(now)
        tallies, cool_until = self._tallies, self._cool_until
        self._tallies, self._cool_until = {}, None
        if cool_until is not None and cool_until <= now:
            cool_until = None
        if not tallies and cool_until is None:
            return
        try:
            bot = self._bot()
            if bot is None:  # not logged in yet: keep the batch
                written = None
            else:
                written = await self._write(bot, tallies, cool_until)
        except Exception:
            self._keep(tallies, cool_until)
            raise
        if written is None:
            self._keep(tallies, cool_until)
        elif written:
            self.writes += 1
        else:
            self.dropped += sum(t.count for t in tallies.values())

    def _keep(self, tallies: dict[Minute, _Tally], cool_until: float | None) -> None:
        now = self._clock()
        newer, self._tallies = self._tallies, tallies
        for key, tally in newer.items():  # after the kept ones, so the first held is the oldest
            self._count(key, tally, now)
        self._prune(now)
        if cool_until is not None and cool_until > now:
            self._extend(cool_until)
        if self._tallies or self._cool_until is not None:
            self._kick()

    async def _write(
        self, bot: BotId, tallies: dict[Minute, _Tally], cool_until: float | None
    ) -> bool:
        """One transaction: the gate, then one statement for each minute and status and one for
        the cooldown, each dated on the database's clock. False: Demo chat is off in every
        Discord workspace, and nothing was written.

        Taking a connection from chat's pool waits at most `write_timeout`: a pool chat has
        filled costs this round, never chat's turn for longer. The transaction then has
        `write_timeout` of its own. The database ends any statement that runs past most of what
        is left (a lock held elsewhere), the gate's included: the bound is the transaction's
        first statement, and is set again before the writes. The transaction rolls back and its
        connection goes back to the pool whole; the trace's own timeout is the backstop. A
        connection cancelled from here would be closed, and the next write's new one costs the
        loop chat runs on."""
        loop = asyncio.get_running_loop()
        async with self._sessionmaker() as session, session.begin():
            async with asyncio.timeout(self._write_timeout):
                conn = await session.connection()
            deadline = loop.time() + self._write_timeout
            async with asyncio.timeout_at(deadline):
                await _bound(conn, deadline)
                if not await any_workspace_on(session, self._settings):
                    return False
                await _bound(conn, deadline)
                for (_, status), tally in sorted(tallies.items()):
                    ago = self._clock() - tally.last
                    await refused(conn, bot, status=status, count=tally.count, ago=ago)
                if cool_until is not None:
                    left = cool_until - self._clock()
                    if left > 0:
                        await cool(conn, bot, scope="global", seconds=left)
        return True

    async def settle(self) -> None:
        """Tests only: wait, while `run` runs, until nothing recorded is left to write or to
        try again."""
        _ = await self._idle.wait()


async def _bound(conn: AsyncConnection, deadline: float) -> None:
    """End each later statement of the transaction past most of what is left before
    `deadline`."""
    left = deadline - asyncio.get_running_loop().time()
    ms = max(1, int(left * 1000 * _STATEMENT_SHARE))
    _ = await conn.execute(_STATEMENT_TIMEOUT, {"ms": str(ms)})


class TraceOptions(TypedDict, total=False):
    """The keyword discord.py's client takes its HTTP trace by, when there is one."""

    http_trace: aiohttp.TraceConfig


def trace_options(trace: BudgetTrace | None) -> TraceOptions:
    """discord.py's keyword for `trace`; none without one, and discord.py traces nothing."""
    return {} if trace is None else {"http_trace": trace.config()}


def budget_trace(
    settings: Settings,
    sessionmaker: Callable[[], AsyncSession],
    bot: Callable[[], BotId | None],
) -> BudgetTrace | None:
    """The chat process's trace for discord.py (`http_trace`), on main's sessions, where a data
    store is set up and so the copy can run; elsewhere none, and discord.py traces nothing."""
    if settings.data_store.url is None:
        return None
    return BudgetTrace(sessionmaker, settings, bot)
