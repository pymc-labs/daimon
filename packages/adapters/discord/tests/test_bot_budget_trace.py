"""The bot hands discord.py the budget trace only where a data store is set up, so the copy can
run; elsewhere discord.py's HTTP client traces nothing, as before. The trace's writer runs while
the bot is connected and ends with it. What the trace records and writes is proven in
`packages/data/tests/test_budget_trace.py`."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import aiohttp
import discord
import pytest
from daimon.adapters.discord.bot import DaimonBot
from daimon.core.config import Settings
from daimon.testing.discord_builders import discord_runtime

_DB = {"database": {"url": "postgresql+asyncpg://u:p@localhost/d"}}
_STORE = {"data_store": {"url": "postgresql+asyncpg://data:p@localhost/d"}}


def _bot(settings: Settings) -> DaimonBot:
    # A store that never answers: the writer keeps its batch and tries again until it ends.
    runtime = discord_runtime(
        settings=settings, anthropic=AsyncMock(), sessionmaker=MagicMock(side_effect=OSError)
    )
    return DaimonBot(runtime=runtime, intents=discord.Intents.none())


def _writers() -> list[asyncio.Task[object]]:
    return [t for t in asyncio.all_tasks() if t.get_name() == "discord.budget_trace"]


async def test_the_bot_traces_its_answers_only_where_a_data_store_is_set_up() -> None:
    assert _bot(Settings.model_validate(_DB)).http.http_trace is None
    trace = _bot(Settings.model_validate(_DB | _STORE)).http.http_trace
    assert isinstance(trace, aiohttp.TraceConfig)
    assert len(trace.on_request_end) == 1 and len(trace.on_response_chunk_received) == 1


async def test_the_trace_writer_runs_while_connected_and_ends_on_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A refused answer met before the bot knows its own id stays to be written; the writer
    runs beside the gateway connection and ends when `close` does, leaving no task behind."""

    async def gateway(self: discord.Client, *, reconnect: bool = True) -> None:
        while not self.is_closed():
            await asyncio.sleep(0.005)

    monkeypatch.setattr(discord.Client, "connect", gateway)
    bot = _bot(Settings.model_validate(_DB | _STORE))
    trace = bot.http.http_trace
    assert trace is not None
    connecting = asyncio.ensure_future(bot.connect())
    await asyncio.sleep(0.01)
    refusal = MagicMock()
    refusal.response.status, refusal.response.headers = 429, {}
    await trace.on_request_end[0](MagicMock(), SimpleNamespace(), refusal)
    await asyncio.sleep(0.01)
    assert len(_writers()) == 1
    await bot.close()
    await asyncio.wait_for(connecting, 1)
    await asyncio.sleep(0)
    assert _writers() == []
