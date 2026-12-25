"""The scheduler moves outside servers when it starts, then hourly until none is left."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import httpx
import pytest
from daimon.adapters.scheduler.server_move import ServerMove, move_servers
from daimon.core.config import McpSettings
from daimon.core.connections.deps import build
from daimon.core.connections.move import undo
from daimon.core.connections.move_sweep import sweep
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.shared_helpers import settings as make_settings
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from pydantic import HttpUrl
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

START = datetime(2026, 12, 1, tzinfo=UTC)


class Install:
    """One workspace whose agent holds an outside server that gives no answer."""

    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self.sessions, self.now, self.agents = sessions, START, FakeMAState()
        self.strange = False
        """The provider answers with something else than a list of agents."""
        fake = make_fake_ma_handler(self.agents)

        def provider(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"data": [7]}) if self.strange else fake(request)

        self.deps = build(
            sessions=sessions,
            client=build_fake_anthropic(provider),
            fernet=None,
            settings=make_settings().model_copy(
                update={"mcp": McpSettings(public_url=HttpUrl("https://daimon.example.com/mcp"))}
            ),
            clock=lambda: self.now,
        )

    async def start(self) -> Install:
        async with self.sessions.begin() as session:
            self.tenant = await make_tenant(session)
            await session.execute(
                text("UPDATE tenants SET servers_open_until = :until"),
                {"until": START + timedelta(days=7)},
            )
        self.agents.agents["agent_1"] = ma_agent(
            id="agent_1",
            name="helper",
            tenant_id=self.tenant.id,
            # A private address: refused before any request leaves the machine.
            mcp_servers=[{"type": "url", "name": "docs", "url": "https://10.0.0.9/mcp"}],
            tools=[
                {
                    "type": "mcp_toolset",
                    "mcp_server_name": "docs",
                    "default_config": {
                        "enabled": True,
                        "permission_policy": {"type": "always_allow"},
                    },
                    "configs": [],
                }
            ],
        ).model_dump(mode="json")
        return self

    def held(self) -> object:
        return self.agents.agents["agent_1"]["mcp_servers"]


@pytest.fixture
async def install(committing_sessionmaker: async_sessionmaker[AsyncSession]) -> Install:
    return await Install(committing_sessionmaker).start()


async def test_servers_move_at_the_start_then_hourly_until_done(install: Install) -> None:
    state = ServerMove(install.deps, due=START)

    await move_servers(state)
    assert install.held() == [], "moved at the start"
    assert state.due == START + timedelta(hours=1), "a server without an answer is asked again"

    await undo(install.deps, install.tenant.id)
    back = install.held()
    install.now = START + timedelta(minutes=59)
    await move_servers(state)
    assert state.due == START + timedelta(hours=1), "not looked at before the hour is over"

    install.now = START + timedelta(days=8)
    await move_servers(state)
    assert install.held() == back != [], "what was put back stays until the next start"
    assert state.due is None, "nothing is left, so it stops looking"


async def test_a_start_counts_once_its_sweep_ran(install: Install) -> None:
    """Another process that moves servers at that moment, or trouble, leaves the start to do."""
    await sweep(install.deps, again=True, pace_s=0)
    await undo(install.deps, install.tenant.id)
    state = ServerMove(install.deps, due=START)
    async with install.sessions.begin() as other:
        lock = "SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || :key, 0))"
        await other.execute(text(lock), {"key": ":connections-move"})
        await move_servers(state)
    assert install.held() != [], "the other process is at it"

    install.now, install.strange = START + timedelta(hours=1), True
    await move_servers(state)  # raises nothing: that would end the scheduler's other loops
    assert state.due == START + timedelta(hours=2)

    install.now, install.strange = START + timedelta(hours=2), False
    await move_servers(state)
    assert install.held() == [], "what was put back moves again, as at a start"
