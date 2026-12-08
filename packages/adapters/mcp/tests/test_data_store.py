"""The MCP server checks its data store at start against the database its own sessions reach,
including through a session factory it was given rather than one it built."""

from __future__ import annotations

import os

import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.data_store import DataStore
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.config import Settings
from daimon.data.store import DataLoginError
from fastmcp import Client
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

pytestmark = pytest.mark.asyncio

SETTINGS = Settings.model_validate(
    {
        "database": {"url": "postgresql+asyncpg://u:p@localhost/d"},
        "mcp": {"public_url": "https://daimon-mcp.example.com/mcp"},
    }
)


def _refusal(error: BaseException | None) -> DataLoginError | None:
    """The store's refusal behind what starting the server raised, however it was wrapped."""
    while error is not None and not isinstance(error, DataLoginError):
        error = error.__cause__ or error.__context__
    return error


async def _start(sessions: async_sessionmaker[AsyncSession], store_url: str) -> DataLoginError:
    """Start a server given ``sessions`` and a store at ``store_url``; the refusal it stops on."""
    engine = create_async_engine(store_url, poolclass=NullPool)
    app = create_mcp_app(
        settings=SETTINGS,
        sessionmaker=sessions,
        auth=StaticTokenVerifier(tokens={}),
        anthropic=AsyncAnthropic(api_key="test"),
        data_store=DataStore(engine),
    )
    with pytest.raises(BaseException) as started:
        async with Client(app.state.mcp):
            pass
    refusal = _refusal(started.value)
    assert refusal is not None, f"the server started, or stopped on {started.value!r}"
    return refusal


async def test_a_store_whose_main_database_cannot_be_told_refuses_to_start() -> None:
    """Given sessions bound to nothing, the server cannot tell which database is Daimon's, so
    it refuses to start, saying what to do, instead of skipping the comparison."""
    refusal = await _start(async_sessionmaker(class_=AsyncSession), "postgresql+asyncpg://x@h/d")
    assert refusal.code == "unknown_database"
    assert "DAIMON_DATABASE__URL" in str(refusal)


async def test_a_store_in_another_database_refuses_with_given_sessions(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Given sessions of Daimon's database and a store in another one on the same server, the
    server refuses to start, naming the setting to change."""
    elsewhere = make_url(os.environ["DAIMON_DATABASE__TEST_URL"]).set(database="postgres")
    refusal = await _start(sessionmaker, elsewhere.render_as_string(hide_password=False))
    assert refusal.code == "another_database"
    assert "DAIMON_DATA_STORE__URL" in str(refusal)
