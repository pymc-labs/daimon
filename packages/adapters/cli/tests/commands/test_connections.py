"""`daimon connections move`: shows what would move, starts it, puts it back."""

from __future__ import annotations

import uuid
from io import StringIO

import pytest
import typer
from daimon.adapters.cli.commands.connections import (
    _plan_lines,  # pyright: ignore[reportPrivateUsage]
    connections_app,
    move_servers,
)
from daimon.core.config import McpSettings
from daimon.core.connections.move_sweep import Planned
from daimon.core.errors import ConfigError
from daimon.core.stores import connection_moves
from daimon.testing.factories import make_routine, make_tenant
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
        tenants = [await make_tenant(session, workspace_id=each) for each in ("first", "second")]
        for tenant in tenants:
            await connection_moves.hold(session, tenant_id=tenant.id)
        await make_routine(session, tenant=tenants[0], agent_id="agent_1")
    state = FakeMAState()
    for tenant, agent_id, name in zip(
        tenants, ("agent_1", "agent_2"), ("helper", "writer"), strict=True
    ):
        state.agents[agent_id] = ma_agent(
            id=agent_id,
            name=name,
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

    async def run(
        *, dry_run: bool = False, undo_move: bool = False, tenant: uuid.UUID | None = None
    ) -> str:
        out = StringIO()
        console = Console(file=out, width=200, highlight=False)
        await move_servers(
            rt=rt, console=console, dry_run=dry_run, undo_move=undo_move, tenant=tenant
        )
        return out.getvalue()

    def held(agent_id: str = "agent_1") -> object:
        return state.agents[agent_id]["mcp_servers"]

    before = held()
    shown = await run(dry_run=True)
    assert f"helper: docs ({_URL}), no sign-in" in shown and "no answer now" in shown
    assert "who may use it: everyone here" in shown
    assert "runs that lose it, as their owner may not use it or never signed in: Agent One" in shown
    assert all(f"--tenant {tenant.id}" in shown for tenant in tenants), "how to move one alone"
    assert held() == before, "a dry run changes nothing"

    first, second = (tenant.id for tenant in tenants)
    assert "writer" not in await run(dry_run=True, tenant=first)
    assert "Some are left" in await run(tenant=first), "a server that gave no tools is asked again"
    assert held() == [] and held("agent_2") == before, "the other workspace waits"

    undone = await run(undo_move=True)
    assert "helper: back: docs" in undone and "daimon connections move" in undone
    assert held() == before

    await run()
    assert held() == held("agent_2") == [], "all of them"

    async with committing_sessionmaker.begin() as session:
        await session.execute(
            text("UPDATE tenants SET archived_at = now() WHERE id = :id"), {"id": second}
        )
    assert "writer: back: docs" in await run(undo_move=True), "one that left goes back as well"
    assert held("agent_2") == before
    with pytest.raises(typer.BadParameter, match="No such tenant"):
        await run(tenant=uuid.uuid4())
    rt.settings.mcp.public_url = None
    with pytest.raises(ConfigError, match="DAIMON_MCP__PUBLIC_URL"):
        await run(tenant=first)


def test_move_refuses_both_flags() -> None:
    result = CliRunner().invoke(connections_app, ["move", "--dry-run", "--undo"])
    assert result.exit_code == 2, result.output


@pytest.mark.parametrize(("people", "outsiders"), [(None, True), (frozenset({"101"}), False)])
def test_the_dry_run_tells_of_people_from_outside_only_where_they_can_use_it(
    people: frozenset[str] | None, outsiders: bool
) -> None:
    plan = Planned(
        uuid.uuid4(), "agent_acme", "docs", _URL, "key", False, (), people, ("7001",), (),
        False, (), None, (),
    )  # fmt: skip
    said = "\n".join(_plan_lines([plan]))
    assert ("people from outside can use it in those channels" in said) is outsiders
    assert "not people from outside" in said or outsiders
