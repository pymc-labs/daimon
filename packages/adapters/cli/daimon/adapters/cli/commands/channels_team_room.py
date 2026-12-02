"""daimon channels team-room: the Discord channels where everyone counts as team.

A channel that a person with no internal role can view is a room with outside people
(`daimon.core.audience_facts`). `set` marks a text channel so the people Discord lets into
it count as team there; `clear` removes the mark, and `clear --all` removes every mark of
the server, which an operator does before starting a build that does not know the mark.
The rule and its one writer are `daimon.core.team_rooms`.

`set` reads the channel from Discord with the bot's token: it must be a text channel of
this server whose name does not contain "client". `clear` reads nothing, so a mark on a
renamed or deleted channel can always be removed.
"""

from __future__ import annotations

import uuid
from typing import Annotated

import httpx
import typer
from daimon.adapters.cli.channel_lookup import fetch_discord_channel
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.flags import JSON_OPTION
from daimon.adapters.cli.output import emit_rows
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.core.authz import Subject
from daimon.core.config import load_settings
from daimon.core.errors import DaimonError, StoreError
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.tenants import get_tenant
from daimon.core.team_rooms import (
    TeamRoomRefused,
    TeamRoomTarget,
    clear_team_rooms,
    set_team_room,
)
from pydantic import BaseModel
from rich.console import Console
from rich.markup import escape

team_room_app = typer.Typer(
    help="Discord channels where everyone who can view the channel counts as team."
)

# The CLI is the deployment operator.
_OPERATOR = Subject(is_admin=True, operator=True)
_CHANNEL = Annotated[str, typer.Argument(help="The Discord text channel's id.")]


class TeamRoomRow(BaseModel):
    channel_id: str


async def _tenant_id(rt: CliRuntime, guild_id: str) -> uuid.UUID:
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=guild_id)
    async with rt.sessionmaker() as session:
        if await get_tenant(session, tenant_id) is None:
            raise StoreError(f"no tenant discord:{guild_id}")
    return tenant_id


async def _target(
    rt: CliRuntime, *, guild_id: str, channel_id: str, transport: httpx.AsyncBaseTransport | None
) -> TeamRoomTarget | None:
    """What Discord says the channel is; None when the bot cannot see it in this server."""
    if rt.settings.discord is None:
        raise DaimonError("marking a team room reads the channel from Discord: set the bot token")
    found = await fetch_discord_channel(
        rt.settings.discord.bot_token.get_secret_value(),
        channel_id=channel_id,
        transport=transport,
    )
    if found is None or str(found.get("guild_id")) != guild_id:
        return None
    channel_type, name = found.get("type"), found.get("name")
    if not isinstance(channel_type, int) or not isinstance(name, str):
        return None
    return TeamRoomTarget(channel_type=channel_type, name=name)


async def team_room_set(
    *,
    rt: CliRuntime,
    console: Console,
    guild_id: str,
    channel_id: str,
    on: bool,
    discord_transport: httpx.AsyncBaseTransport | None = None,
) -> None:
    channel_id = channel_id.strip()
    tenant_id = await _tenant_id(rt, guild_id)
    target = (
        await _target(rt, guild_id=guild_id, channel_id=channel_id, transport=discord_transport)
        if on
        else None
    )
    try:
        change = await set_team_room(
            rt.sessionmaker,
            tenant_id=tenant_id,
            platform="discord",
            channel_id=channel_id,
            on=on,
            subject=_OPERATOR,
            target=target,
            surface="cli",
        )
    except TeamRoomRefused as exc:
        console.print(f"[red]{escape(str(exc))} Nothing was changed.[/red]")
        raise typer.Exit(1) from exc
    state = "a team room" if on else "not a team room"
    console.print(
        f"discord:{guild_id} channel {channel_id}: {'now' if change.changed else 'already'} "
        f"{state}."
    )
    if change.changed:
        console.print("The server's room facts are read again; this takes a few seconds.")


async def team_room_clear_all(*, rt: CliRuntime, console: Console, guild_id: str) -> None:
    tenant_id = await _tenant_id(rt, guild_id)
    cleared = await clear_team_rooms(
        rt.sessionmaker, tenant_id=tenant_id, platform="discord", subject=_OPERATOR
    )
    for channel_id in cleared:
        console.print(f"discord:{guild_id} channel {channel_id}: now not a team room.")
    console.print(f"{len(cleared)} team room(s) cleared.")


async def team_room_list(
    *, rt: CliRuntime, console: Console, guild_id: str, as_json: bool = False
) -> None:
    tenant_id = await _tenant_id(rt, guild_id)
    async with rt.sessionmaker() as session:
        rooms = (await load_access_policy(session, tenant_id=tenant_id)).team_room_ids
    if not rooms and not as_json:
        console.print("No team rooms.")
        return
    emit_rows(
        console,
        [TeamRoomRow(channel_id=room) for room in rooms],
        columns=("channel_id",),
        as_json=as_json,
    )


@team_room_app.command("set")
def team_room_set_command(guild_id: str, channel_id: _CHANNEL) -> None:
    """Count everyone who can view this text channel as team there."""
    console = Console(highlight=False)

    async def _run() -> None:
        async with build_runtime(load_settings()) as rt:
            await team_room_set(
                rt=rt, console=console, guild_id=guild_id, channel_id=channel_id, on=True
            )

    run_cli(_run(), console=console)


@team_room_app.command("clear")
def team_room_clear_command(
    guild_id: str,
    channel_id: Annotated[
        str | None, typer.Argument(help="The channel's id; leave out with --all.")
    ] = None,
    every: Annotated[
        bool, typer.Option("--all", help="Clear every team room of the server.")
    ] = False,
) -> None:
    """Stop counting everyone in a channel as team; --all for every channel of the server."""
    console = Console(highlight=False)
    if every == (channel_id is not None):
        raise typer.BadParameter("pass a channel id, or --all")

    async def _run() -> None:
        async with build_runtime(load_settings()) as rt:
            if channel_id is None:
                await team_room_clear_all(rt=rt, console=console, guild_id=guild_id)
            else:
                await team_room_set(
                    rt=rt, console=console, guild_id=guild_id, channel_id=channel_id, on=False
                )

    run_cli(_run(), console=console)


@team_room_app.command("list")
def team_room_list_command(guild_id: str, as_json: Annotated[bool, JSON_OPTION] = False) -> None:
    """The server's team rooms."""
    console = Console(highlight=False)

    async def _run() -> None:
        async with build_runtime(load_settings()) as rt:
            await team_room_list(rt=rt, console=console, guild_id=guild_id, as_json=as_json)

    run_cli(_run(), console=console)
