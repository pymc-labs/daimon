"""The bot hands discord.py the budget trace only where a data store is set up, so the copy can
run; elsewhere discord.py's HTTP client traces nothing, as before. What the trace records and
writes is proven in `packages/data/tests/test_budget_trace.py`."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import aiohttp
import discord
from daimon.adapters.discord.bot import DaimonBot
from daimon.core.config import Settings
from daimon.testing.discord_builders import discord_runtime

_DB = {"database": {"url": "postgresql+asyncpg://u:p@localhost/d"}}
_STORE = {"data_store": {"url": "postgresql+asyncpg://data:p@localhost/d"}}


def _bot(settings: Settings) -> DaimonBot:
    runtime = discord_runtime(settings=settings, anthropic=AsyncMock(), sessionmaker=MagicMock())
    return DaimonBot(runtime=runtime, intents=discord.Intents.none())


async def test_the_bot_traces_its_answers_only_where_a_data_store_is_set_up() -> None:
    assert _bot(Settings.model_validate(_DB)).http.http_trace is None
    trace = _bot(Settings.model_validate(_DB | _STORE)).http.http_trace
    assert isinstance(trace, aiohttp.TraceConfig)
    assert len(trace.on_request_end) == 1
