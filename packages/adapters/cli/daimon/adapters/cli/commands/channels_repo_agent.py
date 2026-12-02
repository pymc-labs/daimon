"""daimon channels repo-agent: the agent that keeps its repos in a room with outside people.

With **Rooms with outside people** on, an agent has no repos in a room people with no
internal role can view. `set` approves one agent for one room: when it is the room's own agent
and answers there, everyone in the room and its threads can use its repos, also repos given
to it later. `set` prints the agent's repos and asks for a yes. `clear` removes the approval,
and `clear --all` removes every approval of the server, which an operator does before
starting a build that does not know approvals. The rule and its one writer are
`daimon.core.repo_agent_rooms`.
"""

from __future__ import annotations

import uuid
from typing import Annotated

import typer
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.flags import JSON_OPTION
from daimon.adapters.cli.output import emit_rows
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.core.authz import Subject
from daimon.core.config import load_settings
from daimon.core.errors import StoreError
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.ma_resolver import find_agent_id_cached
from daimon.core.repo_agent_rooms import (
    RepoAgentRefused,
    clear_repo_agents,
    set_repo_agent,
)
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.github_access import list_live_grant_repositories
from daimon.core.stores.tenants import get_tenant
from pydantic import BaseModel
from rich.console import Console
from rich.markup import escape

repo_agent_app = typer.Typer(
    help="The agent that keeps its repos in a Discord room people outside the team can view."
)

# The CLI is the deployment operator.
_OPERATOR = Subject(is_admin=True, operator=True)
_CHANNEL = Annotated[str, typer.Argument(help="The Discord channel's id.")]


class RepoAgentRow(BaseModel):
    channel_id: str
    agent_id: str
    repos: int


async def _tenant_id(rt: CliRuntime, guild_id: str) -> uuid.UUID:
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=guild_id)
    async with rt.sessionmaker() as session:
        if await get_tenant(session, tenant_id) is None:
            raise StoreError(f"no tenant discord:{guild_id}")
    return tenant_id


async def _repos(rt: CliRuntime, tenant_id: uuid.UUID, ma_agent_id: str) -> list[str]:
    """The agent's live repos, by name."""
    async with rt.sessionmaker() as session:
        live = await list_live_grant_repositories(
            session,
            tenant_id=tenant_id,
            agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=ma_agent_id),
        )
    return sorted(repo.repo_full_name for _, repo in live)


async def repo_agent_set(
    *,
    rt: CliRuntime,
    console: Console,
    guild_id: str,
    channel_id: str,
    agent_name: str,
    confirm: bool,
) -> None:
    channel_id = channel_id.strip()
    tenant_id = await _tenant_id(rt, guild_id)
    ma_agent_id = await find_agent_id_cached(
        rt.anthropic, rt.resolver_cache, tenant_id=tenant_id, name=agent_name
    )
    if ma_agent_id is None:
        raise StoreError(f"no agent named {agent_name!r} in discord:{guild_id}")
    repos = await _repos(rt, tenant_id, ma_agent_id)
    console.print(
        f"Everyone who can view channel {channel_id}, people outside the team included, "
        f"will be able to use these repos through {escape(agent_name)} when it is the "
        "channel's own agent. Repos given to it later are included."
    )
    for name in repos:
        console.print(f"  {escape(name)}")
    if not repos:
        console.print("  (none today)")
    if not confirm and not typer.confirm("Approve?", default=False):
        console.print("Nothing was changed.")
        raise typer.Exit(1)
    await _write(rt, console, guild_id, tenant_id, channel_id, ma_agent_id)


async def _write(
    rt: CliRuntime,
    console: Console,
    guild_id: str,
    tenant_id: uuid.UUID,
    channel_id: str,
    ma_agent_id: str | None,
) -> None:
    try:
        change = await set_repo_agent(
            rt.sessionmaker,
            tenant_id=tenant_id,
            platform="discord",
            channel_id=channel_id,
            ma_agent_id=ma_agent_id,
            subject=_OPERATOR,
            surface="cli",
        )
    except RepoAgentRefused as exc:
        console.print(f"[red]{escape(str(exc))} Nothing was changed.[/red]")
        raise typer.Exit(1) from exc
    state = f"approved for agent {ma_agent_id}" if ma_agent_id else "has no approved agent"
    console.print(
        f"discord:{guild_id} channel {channel_id}: {'now' if change.changed else 'already'} "
        f"{state}."
    )


async def repo_agent_clear(
    *, rt: CliRuntime, console: Console, guild_id: str, channel_id: str
) -> None:
    tenant_id = await _tenant_id(rt, guild_id)
    await _write(rt, console, guild_id, tenant_id, channel_id.strip(), None)


async def repo_agent_clear_all(*, rt: CliRuntime, console: Console, guild_id: str) -> None:
    tenant_id = await _tenant_id(rt, guild_id)
    cleared = await clear_repo_agents(
        rt.sessionmaker, tenant_id=tenant_id, platform="discord", subject=_OPERATOR
    )
    for channel_id in cleared:
        console.print(f"discord:{guild_id} channel {channel_id}: now has no approved agent.")
    console.print(f"{len(cleared)} approval(s) cleared.")


async def repo_agent_list(
    *, rt: CliRuntime, console: Console, guild_id: str, as_json: bool = False
) -> None:
    tenant_id = await _tenant_id(rt, guild_id)
    async with rt.sessionmaker() as session:
        rooms = (await load_access_policy(session, tenant_id=tenant_id)).repo_agent_rooms
    if not rooms and not as_json:
        console.print("No approved agents.")
        return
    rows = [
        RepoAgentRow(
            channel_id=channel_id,
            agent_id=agent_id,
            repos=len(await _repos(rt, tenant_id, agent_id)),
        )
        for channel_id, agent_id in sorted(rooms.items())
    ]
    emit_rows(console, rows, columns=("channel_id", "agent_id", "repos"), as_json=as_json)


@repo_agent_app.command("set")
def repo_agent_set_command(
    guild_id: str,
    channel_id: _CHANNEL,
    agent_name: Annotated[str, typer.Argument(help="The channel's own agent, by name.")],
    yes: Annotated[bool, typer.Option("--yes", help="Approve without asking.")] = False,
) -> None:
    """Let the channel's own agent keep its repos there, for everyone who can view it."""
    console = Console(highlight=False)

    async def _run() -> None:
        async with build_runtime(load_settings()) as rt:
            await repo_agent_set(
                rt=rt,
                console=console,
                guild_id=guild_id,
                channel_id=channel_id,
                agent_name=agent_name,
                confirm=yes,
            )

    run_cli(_run(), console=console)


@repo_agent_app.command("clear")
def repo_agent_clear_command(
    guild_id: str,
    channel_id: Annotated[
        str | None, typer.Argument(help="The channel's id; leave out with --all.")
    ] = None,
    every: Annotated[
        bool, typer.Option("--all", help="Clear every approval of the server.")
    ] = False,
) -> None:
    """Remove a channel's approved agent; --all for every channel of the server."""
    console = Console(highlight=False)
    if every == (channel_id is not None):
        raise typer.BadParameter("pass a channel id, or --all")

    async def _run() -> None:
        async with build_runtime(load_settings()) as rt:
            if channel_id is None:
                await repo_agent_clear_all(rt=rt, console=console, guild_id=guild_id)
            else:
                await repo_agent_clear(
                    rt=rt, console=console, guild_id=guild_id, channel_id=channel_id
                )

    run_cli(_run(), console=console)


@repo_agent_app.command("list")
def repo_agent_list_command(guild_id: str, as_json: Annotated[bool, JSON_OPTION] = False) -> None:
    """The server's approved agents, with each one's repo count."""
    console = Console(highlight=False)

    async def _run() -> None:
        async with build_runtime(load_settings()) as rt:
            await repo_agent_list(rt=rt, console=console, guild_id=guild_id, as_json=as_json)

    run_cli(_run(), console=console)
