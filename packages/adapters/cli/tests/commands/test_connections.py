"""`daimon connections move`: shows what would move, moves it, puts it back."""

from __future__ import annotations

from io import StringIO

from daimon.adapters.cli.commands.connections import connections_app, move_servers
from daimon.core.config import McpSettings
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.shared_helpers import settings as make_settings
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from pydantic import HttpUrl
from rich.console import Console
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from typer.testing import CliRunner

from ..harness import build_cli_runtime

#: A private address: refused before any request leaves the machine.
_URL = "https://10.0.0.9/mcp"


async def test_move_shows_then_moves_then_puts_back(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        await session.execute(
            text("UPDATE tenants SET servers_open_until = now() + interval '7 days'")
        )
    state = FakeMAState()
    state.agents["agent_1"] = ma_agent(
        id="agent_1",
        name="helper",
        tenant_id=tenant.id,
        mcp_servers=[{"type": "url", "name": "docs", "url": _URL}],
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
    rt = build_cli_runtime(
        committing_sessionmaker,
        anthropic=build_fake_anthropic(make_fake_ma_handler(state)),
        settings=make_settings().model_copy(
            update={"mcp": McpSettings(public_url=HttpUrl("https://daimon.example.com/mcp"))}
        ),
    )

    async def run(*, dry_run: bool = False, undo_move: bool = False) -> str:
        out = StringIO()
        console = Console(file=out, width=200, highlight=False)
        await move_servers(rt=rt, console=console, dry_run=dry_run, undo_move=undo_move)
        return out.getvalue()

    def held() -> object:
        return state.agents["agent_1"]["mcp_servers"]

    before = held()
    shown = await run(dry_run=True)
    assert f"helper: docs ({_URL}), no sign-in" in shown and "no answer now" in shown
    assert "who may use it: everyone here" in shown
    assert held() == before, "a dry run changes nothing"

    assert "Some are left" in await run(), "the server that gave no tools is asked again"
    assert held() == [], "the server left the definition"

    undone = await run(undo_move=True)
    assert "helper: back: docs" in undone and "Go back to the older version now" in undone
    assert held() == before


def test_move_refuses_both_flags() -> None:
    result = CliRunner().invoke(connections_app, ["move", "--dry-run", "--undo"])
    assert result.exit_code == 2, result.output
