"""The scheduler moves outside servers when it starts, then hourly until none is left."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from daimon.adapters.scheduler.server_move import ServerMove, move_servers
from daimon.core.config import McpSettings
from daimon.core.connections.deps import build
from daimon.core.connections.move import undo
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.shared_helpers import settings as make_settings
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from pydantic import HttpUrl
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def test_servers_move_at_the_start_then_hourly_until_done(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    start = datetime(2026, 12, 1, tzinfo=UTC)
    now = start
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        await session.execute(
            text("UPDATE tenants SET servers_open_until = :until"),
            {"until": start + timedelta(days=7)},
        )
    agents = FakeMAState()
    agents.agents["agent_1"] = ma_agent(
        id="agent_1",
        name="helper",
        tenant_id=tenant.id,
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

    def held() -> object:
        return agents.agents["agent_1"]["mcp_servers"]

    deps = build(
        sessions=committing_sessionmaker,
        client=build_fake_anthropic(make_fake_ma_handler(agents)),
        fernet=None,
        settings=make_settings().model_copy(
            update={"mcp": McpSettings(public_url=HttpUrl("https://daimon.example.com/mcp"))}
        ),
        clock=lambda: now,
    )
    state = ServerMove(deps, due=now)

    await move_servers(state)
    assert held() == [], "moved at the start"
    assert state.due == start + timedelta(hours=1), "a server without an answer is asked again"

    await undo(deps, tenant.id)
    back = held()
    now = start + timedelta(minutes=59)
    await move_servers(state)
    assert state.due == start + timedelta(hours=1), "not looked at before the hour is over"

    now = start + timedelta(days=8)
    await move_servers(state)
    assert held() == back != [], "what was put back stays until the next start"
    assert state.due is None, "nothing is left, so it stops looking"
