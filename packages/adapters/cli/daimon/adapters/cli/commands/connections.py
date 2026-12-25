"""`daimon connections move`: the outside servers in agents' definitions become connections.

Daimon does it by itself when its scheduler starts. This shows beforehand what would move and who
has to do something, does it now, or puts everything back before going back to an older version.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Annotated, Final

import typer
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.core.config import load_settings
from daimon.core.connections import move_sweep
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.deps import build
from daimon.core.connections.move import Undone, undo
from daimon.core.connections.move_sweep import Planned
from daimon.core.github_credentials import build_multifernet
from daimon.core.stores.tenants import background_tenant_ids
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


async def move_servers(*, rt: CliRuntime, console: Console, dry_run: bool, undo_move: bool) -> None:
    deps = _deps(rt)
    if not dry_run and not undo_move:
        done = await move_sweep.sweep(deps, again=True)
        left = "Some are left. Daimon tries again every hour."
        console.print(
            "Moved." if done else left if done is False else "Another process is moving them now."
        )
        return
    async with rt.sessionmaker() as session:
        tenants = list(await session.scalars(background_tenant_ids()))
    if undo_move:
        lines = [line for each in tenants for line in _undo_lines(await undo(deps, each))]
    else:
        lines = _plan_lines(await move_sweep.plan(deps, tenants))
    for line in lines or ["Nothing to put back." if undo_move else "Nothing to move."]:
        console.print(line, markup=False, soft_wrap=True)
    if undo_move and lines:
        console.print("Go back to the older version now: this one moves them again when it starts.")


@connections_app.command("move")
def move_command(
    dry_run: Annotated[
        bool, typer.Option("--dry-run", help="Show what would move and change nothing.")
    ] = False,
    undo_move: Annotated[
        bool, typer.Option("--undo", help="Put every server back into its agent's definition.")
    ] = False,
) -> None:
    """Move the outside servers of every agent to connections."""
    if dry_run and undo_move:
        raise typer.BadParameter("use --dry-run or --undo, not both")

    console = Console()

    async def _run() -> None:
        async with build_runtime(load_settings()) as rt:
            await move_servers(rt=rt, console=console, dry_run=dry_run, undo_move=undo_move)

    run_cli(_run(), console=console)
