"""`daimon channels team-room`: marking a Discord text channel as a team room."""

from __future__ import annotations

from io import StringIO
from types import SimpleNamespace
from typing import cast

import click
import httpx
import pytest
import typer
from daimon.adapters.cli import main as main_mod
from daimon.adapters.cli.commands.channels_team_room import (
    team_room_clear_all,
    team_room_list,
    team_room_set,
)
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.stores.access_policy import load_access_policy
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import FakeCliSettings, build_cli_runtime

pytestmark = pytest.mark.no_cli_local_seed

GUILD = "g1"
CHANNELS = {
    "100": {"id": "100", "type": 0, "guild_id": GUILD, "name": "planning"},
    "101": {"id": "101", "type": 0, "guild_id": GUILD, "name": "general"},
    "200": {"id": "200", "type": 2, "guild_id": GUILD, "name": "Voice"},
    "300": {"id": "300", "type": 0, "guild_id": GUILD, "name": "client-acme"},
    "400": {"id": "400", "type": 0, "guild_id": "g2", "name": "planning"},
}


def _console() -> Console:
    return Console(file=StringIO(), force_terminal=False, highlight=False, width=160)


def _out(console: Console) -> str:
    return cast(StringIO, console.file).getvalue()


def _discord(requests: list[str]) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        channel_id = request.url.path.rsplit("/", 1)[-1]
        requests.append(channel_id)
        channel = CHANNELS.get(channel_id)
        return httpx.Response(200, json=channel) if channel else httpx.Response(404, json={})

    return httpx.MockTransport(handler)


async def _setup(db: async_sessionmaker[AsyncSession]) -> tuple[SimpleNamespace, object]:
    tenant = await provision_tenant(db, platform="discord", workspace_id=GUILD)
    settings = SimpleNamespace(
        cli=FakeCliSettings.cli,
        discord=SimpleNamespace(bot_token=SimpleNamespace(get_secret_value=lambda: "t")),
    )
    return SimpleNamespace(tenant_id=tenant.tenant_id), build_cli_runtime(db, settings=settings)


async def _marked(db: async_sessionmaker[AsyncSession], tenant_id: object) -> tuple[str, ...]:
    async with db() as session:
        return (await load_access_policy(session, tenant_id=tenant_id)).team_room_ids  # type: ignore[arg-type]


async def test_set_clear_and_list_a_team_room(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant, rt = await _setup(db_session_factory)
    console, requests = _console(), list[str]()
    transport = _discord(requests)

    async def mark(channel_id: str, *, on: bool = True) -> None:
        await team_room_set(
            rt=rt,  # type: ignore[arg-type]
            console=console,
            guild_id=GUILD,
            channel_id=channel_id,
            on=on,
            discord_transport=transport,
        )

    await mark("100")
    assert "now a team room" in _out(console)
    await mark("100")
    assert "already a team room" in _out(console)
    await mark("101")
    assert await _marked(db_session_factory, tenant.tenant_id) == ("100", "101")

    listing = _console()
    await team_room_list(rt=rt, console=listing, guild_id=GUILD)  # type: ignore[arg-type]
    assert "100" in _out(listing) and "101" in _out(listing)

    requests.clear()
    await mark("100", on=False)
    assert requests == [], "clearing reads nothing from Discord"
    assert await _marked(db_session_factory, tenant.tenant_id) == ("101",)

    await team_room_clear_all(rt=rt, console=console, guild_id=GUILD)  # type: ignore[arg-type]
    assert "1 team room(s) cleared." in _out(console)
    assert await _marked(db_session_factory, tenant.tenant_id) == ()
    empty = _console()
    await team_room_list(rt=rt, console=empty, guild_id=GUILD)  # type: ignore[arg-type]
    assert "No team rooms." in _out(empty)


@pytest.mark.parametrize(
    "channel_id",
    ["200", "300", "400", "404"],
    ids=["voice channel", "client in the name", "another server", "not found"],
)
async def test_a_channel_that_cannot_be_a_team_room_changes_nothing(
    db_session_factory: async_sessionmaker[AsyncSession], channel_id: str
) -> None:
    tenant, rt = await _setup(db_session_factory)
    console = _console()

    with pytest.raises(typer.Exit) as exit_:
        await team_room_set(
            rt=rt,  # type: ignore[arg-type]
            console=console,
            guild_id=GUILD,
            channel_id=channel_id,
            on=True,
            discord_transport=_discord([]),
        )

    assert exit_.value.exit_code == 1 and "Nothing was changed." in _out(console)
    assert await _marked(db_session_factory, tenant.tenant_id) == ()


def test_the_team_room_commands_hang_off_channels() -> None:
    root = typer.main.get_command(main_mod.app)
    assert isinstance(root, click.Group)
    channels = root.commands["channels"]
    assert isinstance(channels, click.Group)
    team_room = channels.commands["team-room"]
    assert isinstance(team_room, click.Group)
    assert set(team_room.commands) == {"set", "clear", "list"}
