"""daimon company-data ... sub-app: whether people's own apps may change company data."""

from __future__ import annotations

from typing import Annotated

import typer
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.core.config import load_settings
from daimon.core.stores.company_data_changes import (
    APP_CONFIRMATION_TOOLS_REGISTERED,
    read_switch,
    set_switch,
)
from rich.console import Console

company_data_app = typer.Typer(help="Changes to company data from people's own apps.")


@company_data_app.command("app-changes")
def app_changes_command(
    state: Annotated[str | None, typer.Argument(help="on or off; empty shows it")] = None,
) -> None:
    """Show, turn on or turn off changes confirmed in people's own apps.

    Off takes effect on every server when this returns. What waited stays void, also after on.
    Turn it off after restoring a database, before any server serves again.
    """
    if state not in (None, "on", "off"):
        raise typer.BadParameter("say on or off")
    console = Console(highlight=False)
    if state == "on" and not APP_CONFIRMATION_TOOLS_REGISTERED:
        console.print("Apps can't confirm changes to company data yet.")
        raise typer.Exit(1)

    async def _go() -> None:
        async with build_runtime(load_settings()) as rt:
            await app_changes(rt=rt, console=console, state=state)

    run_cli(_go(), console=console)


async def app_changes(*, rt: CliRuntime, console: Console, state: str | None) -> None:
    async with rt.sessionmaker.begin() as session:
        switch = (
            await read_switch(session)
            if state is None
            else await set_switch(session, enabled=state == "on")
        )
    console.print(f"Changes from apps: {'on' if switch.enabled else 'off'} ({switch.generation})")
