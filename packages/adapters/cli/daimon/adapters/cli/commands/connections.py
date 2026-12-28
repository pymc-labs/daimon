"""`daimon connections move`: the outside servers in agents' definitions become connections.

A new version leaves the servers where they are until this starts it. It shows beforehand what would
move and who has to do something, and puts everything back before going back to an older version.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Annotated, Final

import typer
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.core.config import load_settings
from daimon.core.connections import move_sweep
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.deps import build
from daimon.core.connections.move import APPROVE_FOR, Undone, undo
from daimon.core.connections.move_sweep import Planned
from daimon.core.errors import ConfigError
from daimon.core.github_credentials import build_multifernet
from daimon.core.stores import connection_moves
from daimon.core.stores.domain import TenantRow
from daimon.core.stores.tenants import background_tenant_ids, get_tenant, list_all_tenant_ids
from rich.console import Console

connections_app = typer.Typer(help="Connections of a workspace.")

_SIGN_IN: Final = {
    "none": "no sign-in",
    "key": "one key",
    "person": "each person signs in",
    "signed": "signed by Daimon",
}
_NEEDS: Final = {
    "https": "an admin has to change the server: it does not answer on https",
    "key": "an admin has to enter the key again",
}


@connections_app.callback()
def connections_callback() -> None:
    """Keeps `move` a named command."""


def _deps(rt: CliRuntime) -> CallDeps:
    keys = tuple(key.get_secret_value() for key in rt.settings.crypto.keys)
    return build(
        sessions=rt.sessionmaker,
        client=rt.anthropic,
        fernet=build_multifernet(keys) if keys else None,
        settings=rt.settings,
    )


def _plan_lines(found: Sequence[Planned]) -> list[str]:
    lines: list[str] = []
    for each in found:
        own = ", and people's own sign-ins" if each.own else ""
        how = _SIGN_IN[each.sign_in] + own
        lines.append(f"{each.agent_name}: {each.server} ({each.url}), {how}")
        if each.waits:
            lines.append("  waits: Daimon cannot tell yet who could ask it, and tries for 7 days")
        if each.people is None:
            lines.append("  who may use it: everyone here")
        elif each.people:
            lines.append(f"  who may use it: {', '.join(sorted(each.people))}")
        else:
            lines.append(f"  who may use it: an admin picks{', after that' if each.waits else ''}")
        where = "anywhere" if each.only_in is None else ", ".join(each.only_in) or "no channel"
        lines.append(f"  works in: {where}")
        if each.only_in is not None:
            lines.append(
                "  people from outside can use it in those channels"
                if each.people is None
                else "  in those channels only the people above can use it, not people from outside"
            )
        if each.left_out:
            lines.append(
                f"  not kept to, where another agent answers instead: {', '.join(each.left_out)}"
                "; an admin can add it there"
            )
        if each.sign_in == "signed":
            lines.append("  tools: listed when someone first uses it")
        elif each.tools is None:
            lines.append("  tools: no answer now; it is asked again for 7 days")
        for name, kind, level in each.tools or ():
            said = {"none": ", off", "ask": ", asks first", "full": ""}[level]
            lines.append(f"  {name}: {'read' if kind == 'read' else 'change'}{said}")
        if each.sign_in_again:
            lines.append(f"  has to sign in again: {', '.join(each.sign_in_again)}")
        if each.needs is not None:
            lines.append(f"  {_NEEDS[each.needs]}")
        if each.stops:
            lines.append(
                "  runs that lose it, as their owner may not use it or never signed in: "
                f"{', '.join(each.stops)}"
            )
    return lines


def _undo_lines(done: Sequence[Undone]) -> list[str]:
    lines: list[str] = []
    for each in done:
        if each.failed:
            lines.append(f"{each.agent_name}: failed, run this again")
            continue
        lines.append(f"{each.agent_name}: back: {', '.join(each.back) or 'none'}")
        if each.left:
            lines.append(f"  left, another server has the name now: {', '.join(each.left)}")
        if each.new_keys:
            lines.append(f"  key changed since, enter it again: {', '.join(each.new_keys)}")
    return lines


async def move_servers(
    *,
    rt: CliRuntime,
    console: Console,
    dry_run: bool,
    undo_move: bool,
    tenant: uuid.UUID | None = None,
) -> None:
    deps = _deps(rt)
    async with rt.sessionmaker() as session:
        # Going back is for all of them: one that left since may still have servers moved.
        live = background_tenant_ids()
        ids = await list_all_tenant_ids(session) if undo_move else await session.scalars(live)
        found = [await get_tenant(session, each) for each in sorted(ids)]
    chosen = [each for each in found if each is not None and tenant in (None, each.id)]
    if not chosen and tenant is not None:
        raise typer.BadParameter("No such tenant", param_hint="--tenant")
    if dry_run:
        lines = _plans(chosen, await move_sweep.plan(deps, [each.id for each in chosen]))
    elif undo_move:
        lines = [line for each in chosen for line in _undo_lines(await undo(deps, each.id))]
    else:
        lines = [await _start(rt, deps, chosen)]
    for line in lines or ["Nothing to put back." if undo_move else "Nothing to move."]:
        console.print(line, markup=False, soft_wrap=True)
    if undo_move and lines:
        console.print("They stay there until you run daimon connections move again.")


def _plans(tenants: Sequence[TenantRow], planned: Sequence[Planned]) -> list[str]:
    lines: list[str] = []
    for tenant in tenants:
        if theirs := [each for each in planned if each.tenant_id == tenant.id]:
            lines.append(f"{tenant.platform} {tenant.external_id} (--tenant {tenant.id})")
            lines += _plan_lines(theirs)
    return lines


async def _start(rt: CliRuntime, deps: CallDeps, tenants: Sequence[TenantRow]) -> str:
    if rt.settings.mcp.public_url is None:
        raise ConfigError("Set DAIMON_MCP__PUBLIC_URL first: agents reach a connection there.")
    async with rt.sessionmaker.begin() as session:
        until = datetime.now(UTC) + APPROVE_FOR
        await connection_moves.start(session, until, [each.id for each in tenants])
    left = await move_sweep.sweep(deps)
    if left is None:
        return "Started. Another process is moving servers now, and Daimon looks again every hour."
    return (
        "Some are left, here or in another workspace that was started: an agent that could not "
        "move yet, or a server that gave no tools. Daimon tries again every hour."
        if left
        else "Moved."
    )


@connections_app.command("move")
def move_command(
    dry_run: Annotated[
        bool, typer.Option("--dry-run", help="Show what would move and change nothing.")
    ] = False,
    undo_move: Annotated[
        bool, typer.Option("--undo", help="Put every server back into its agent's definition.")
    ] = False,
    tenant: Annotated[
        uuid.UUID | None, typer.Option("--tenant", help="Only this workspace.")
    ] = None,
) -> None:
    """Move the outside servers of every agent to connections."""
    if dry_run and undo_move:
        raise typer.BadParameter("use --dry-run or --undo, not both")

    console = Console()

    async def _run() -> None:
        async with build_runtime(load_settings()) as rt:
            await move_servers(
                rt=rt, console=console, dry_run=dry_run, undo_move=undo_move, tenant=tenant
            )

    run_cli(_run(), console=console)
