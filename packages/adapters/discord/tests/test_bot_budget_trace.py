"""The bot hands discord.py the budget trace only where a data store is set up, so the copy can
run; elsewhere discord.py's HTTP client traces nothing, as before. The trace's writer is a task
the bot holds: started when the bot connects, ended at `close`, which then closes the trace's
own database connection; nothing it does reaches the gateway connection or chat's pool. What
the trace records and writes is proven in `packages/data/tests/test_budget_trace.py`.

The gateway is a stand-in that runs until the bot closes; the store is one whose statements
never answer and whose rollback takes 20 ms, so a writer can be caught inside a transaction.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock, MagicMock

import aiohttp
import discord
import pytest
import structlog.testing
from daimon.adapters.discord import bot as bot_module
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.budget_trace import BudgetTrace
from daimon.core.config import Settings
from daimon.core.ids import BotId
from daimon.testing.discord_builders import discord_runtime
from sqlalchemy.ext.asyncio import AsyncSession

_DB = {"database": {"url": "postgresql+asyncpg://u:p@localhost/d"}}
_STORE = {"data_store": {"url": "postgresql+asyncpg://data:p@localhost/d"}}
#: Demo chat on for the deployment, so a write reaches the store.
_ON = Settings.model_validate(_DB | _STORE | {"features": {"demo_workspace": "on"}})


class Store:
    """A session whose statements never answer and whose rollback takes 20 ms, and may fail."""

    def __init__(self, *, cleanup_fails: bool = False) -> None:
        self.waiting = asyncio.Event()
        self.cleaning = asyncio.Event()
        self.cleaned = 0
        self.cleanup_fails = cleanup_fails

    async def __aenter__(self) -> Store:
        return self

    async def __aexit__(self, *_: object) -> None:
        self.cleaning.set()
        await asyncio.sleep(0.02)
        if self.cleanup_fails:
            raise RuntimeError("the rollback failed")
        self.cleaned += 1

    def begin(self) -> Store:
        return self

    async def connection(self) -> Store:
        return self

    async def execute(self, *_args: object, **_kwargs: object) -> None:
        self.waiting.set()
        _ = await asyncio.Event().wait()

    scalar = execute


@dataclass
class Sessions:
    """The trace's own sessions, standing in: by default a store that does not answer, so the
    writer keeps its batch and tries again; `closed` has the bound of each close."""

    store: Store | None = None
    closed: list[float] = field(default_factory=list[float])

    def __call__(self) -> AsyncSession:
        if self.store is None:
            raise OSError("the store does not answer")
        return cast(AsyncSession, self.store)

    def discard(self) -> None:
        pass

    async def aclose(self, timeout: float) -> None:
        self.closed.append(timeout)


#: Chat's own sessions: the trace never opens one.
_CHAT = MagicMock(side_effect=AssertionError("the trace took a session of chat's"))


def _bot(settings: Settings) -> DaimonBot:
    runtime = discord_runtime(settings=settings, anthropic=AsyncMock(), sessionmaker=_CHAT)
    return DaimonBot(runtime=runtime, intents=discord.Intents.none())


def _writers() -> list[asyncio.Task[object]]:
    return [t for t in asyncio.all_tasks() if t.get_name() == "discord.budget_trace"]


async def _refuse(bot: DaimonBot) -> None:
    """One refused answer, through the trace discord.py runs."""
    trace = bot.http.http_trace
    assert trace is not None
    refusal = MagicMock()
    refusal.response.status, refusal.response.headers = 429, {}
    await trace.on_request_end[0](MagicMock(), SimpleNamespace(), refusal)


@pytest.fixture
def gateway(monkeypatch: pytest.MonkeyPatch) -> Sessions:
    """discord.py's connection, standing in: it runs until the bot closes. The trace waits
    10 ms on the sessions this gives, and the bot knows its own id."""
    sessions = Sessions()

    async def connect(self: discord.Client, *, reconnect: bool = True) -> None:
        while not self.is_closed():
            await asyncio.sleep(0.005)

    def trace(settings: Settings, bot: Callable[[], BotId | None]) -> BudgetTrace:
        return BudgetTrace(sessions, settings, bot, wait=0.01)

    monkeypatch.setattr(discord.Client, "connect", connect)
    monkeypatch.setattr(discord.Client, "user", property(lambda _: SimpleNamespace(id=10**17)))
    monkeypatch.setattr(bot_module, "budget_trace", trace)
    _CHAT.reset_mock()
    return sessions


async def test_the_bot_traces_its_answers_only_where_a_data_store_is_set_up() -> None:
    assert _bot(Settings.model_validate(_DB)).http.http_trace is None
    trace = _bot(Settings.model_validate(_DB | _STORE)).http.http_trace
    assert isinstance(trace, aiohttp.TraceConfig)
    assert len(trace.on_request_end) == 1 and len(trace.on_response_chunk_received) == 1


async def test_the_trace_writer_runs_while_connected_and_ends_on_close(gateway: Sessions) -> None:
    """A refused answer is kept while the store does not answer; the writer runs beside the
    gateway connection and ends with `close`, leaving no task behind, and its own connection
    is closed within the bound. Chat's sessions are never used."""
    await _bot(Settings.model_validate(_DB | _STORE)).close()  # never connected: nothing to end
    bot = _bot(Settings.model_validate(_DB | _STORE))
    connecting = asyncio.ensure_future(bot.connect())
    await _refuse(bot)
    await asyncio.sleep(0.05)
    assert len(_writers()) == 1
    await bot.close()
    assert _writers() == [] and _CHAT.call_count == 0
    assert len(gateway.closed) == 2 and all(0 < t <= 3.0 for t in gateway.closed), gateway.closed
    await asyncio.wait_for(connecting, 1)


@pytest.mark.usefixtures("gateway")
async def test_a_writer_that_fails_leaves_the_gateway_connected_and_logs_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Something other than the store fails in the writer: it is logged once, the writer
    carries on, and the gateway connection runs on untouched."""

    def broken(_: DaimonBot) -> BotId | None:
        raise RuntimeError("not the database")

    monkeypatch.setattr(DaimonBot, "_bot_id", broken)
    bot = _bot(Settings.model_validate(_DB | _STORE))
    with structlog.testing.capture_logs() as logs:
        connecting = asyncio.ensure_future(bot.connect())
        await _refuse(bot)
        await asyncio.sleep(0.05)
        assert not connecting.done(), "the gateway connection still runs"
        assert len(_writers()) == 1
    events = [e for e in logs if e["event"] == "discord.budget_trace.write_failed"]
    assert [e["err_type"] for e in events] == ["RuntimeError"], "at most once a minute"
    await bot.close()
    await asyncio.wait_for(connecting, 1)


async def test_connect_raises_what_discord_py_raises_while_the_writer_ends(
    monkeypatch: pytest.MonkeyPatch, gateway: Sessions
) -> None:
    """The gateway refuses the privileged intents while the writer is inside a transaction
    whose rollback fails: `connect` raises PrivilegedIntentsRequired, as discord.py does, and
    `close` ends the writer and swallows its error."""
    store = gateway.store = Store(cleanup_fails=True)
    bot = _bot(_ON)
    started = asyncio.Event()

    async def refused(self: discord.Client, *, reconnect: bool = True) -> None:
        started.set()
        _ = await store.waiting.wait()
        raise discord.PrivilegedIntentsRequired(None)

    monkeypatch.setattr(discord.Client, "connect", refused)
    connecting = asyncio.ensure_future(bot.connect())
    _ = await started.wait()
    await _refuse(bot)
    with pytest.raises(discord.PrivilegedIntentsRequired):
        await asyncio.wait_for(connecting, 1)
    await bot.close()
    assert _writers() == []


@pytest.mark.parametrize("closes", [1, 2], ids=["alone", "overlapping"])
async def test_close_ends_the_writer_once_and_lets_its_transaction_roll_back(
    closes: int, gateway: Sessions
) -> None:
    """The writer is inside a transaction when `close` runs, alone or again while the
    writer's rollback runs: when `close` returns the writer has ended, cancelled once, its
    rollback has finished, and then its connection was closed."""
    store = gateway.store = Store()
    bot = _bot(_ON)
    connecting = asyncio.ensure_future(bot.connect())
    await _refuse(bot)
    _ = await asyncio.wait_for(store.waiting.wait(), 1)
    first = asyncio.ensure_future(bot.close())
    if closes == 2:
        _ = await asyncio.wait_for(store.cleaning.wait(), 1)
        await bot.close()
    await first
    assert _writers() == [] and store.cleaned == 2 and len(gateway.closed) == closes
    await asyncio.wait_for(connecting, 1)
