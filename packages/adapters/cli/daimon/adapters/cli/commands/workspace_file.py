"""daimon workspace-file plan | apply | export: a workspace's own file.

The file holds a workspace's groups of people and who reads each add-on's shared results.
`plan` prints whom each name means now, each gain and loss, and a digest; `apply` makes the
file the next revision, and needs `--confirm <digest>` when the plan gains anything;
`export` prints the head revision as a file to edit. Each says in one line when Server history is
off for the workspace, so nothing reads the file yet; they work either way. The rules live
in `daimon.core.workspace_file`; these commands only read the file and print.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Annotated, NoReturn

import typer
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.core.config import load_settings
from daimon.core.errors import DaimonError
from daimon.core.ids import PlatformKey
from daimon.core.workspace_file import (
    Plan,
    Refused,
    apply_file,
    export_file,
    plan_file,
    plan_words,
    tenant_of,
    unread_line,
    workspace_label,
    workspace_of,
)
from rich.console import Console

workspace_file_app = typer.Typer(
    help="A workspace's own file: its groups of people and who reads each add-on's results."
)

_FILE = Annotated[
    Path, typer.Argument(help="The file, in YAML.", exists=True, dir_okay=False, readable=True)
]


def _run(command: Callable[[CliRuntime, Console], Awaitable[None]]) -> None:
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_runtime() -> None:
        async with build_runtime(settings) as rt:
            await command(rt, console)

    run_cli(_with_runtime(), console=console)


def _say(console: Console, *lines: str) -> None:
    for line in lines:
        console.print(line, markup=False, soft_wrap=True)


def _refused(console: Console, refused: Refused, *, then: str) -> NoReturn:
    if refused.plan is not None:
        _say(console, *plan_words(refused.plan))
    _say(console, *refused.sentences, then)
    raise typer.Exit(1)


async def file_plan(*, rt: CliRuntime, console: Console, text: str) -> None:
    async with rt.sessionmaker() as session:
        result = await plan_file(session, text)
        unread = await unread_line(session, rt.settings, workspace_of(text))
    _say(console, *([unread] if unread else []))
    if isinstance(result, Refused):
        _refused(console, result, then="Nothing was planned.")
    _say(console, *plan_words(result))
    if result.gains:
        _say(console, f"The plan gives access: apply it with --confirm {result.digest}.")


async def file_apply(
    *, rt: CliRuntime, console: Console, text: str, path: str, confirm: str | None
) -> Plan:
    workspace = workspace_of(text)
    async with rt.sessionmaker() as session:
        unread = await unread_line(session, rt.settings, workspace)
        label = None if workspace is None else await workspace_label(session, workspace)
    # Which workspace this changes, before anything is applied to it.
    _say(console, *([unread] if unread else []))
    _say(console, *([f"Applying the file to {label}."] if label else []))
    async with rt.sessionmaker() as session, session.begin():
        result = await apply_file(
            session, text, confirm=confirm, applied_by=rt.settings.cli.local_user
        )
    if isinstance(result, Refused):
        then = "Nothing was applied."
        if result.plan is not None and confirm is None:
            then += (
                f" To apply it: daimon workspace-file apply {path} --confirm {result.plan.digest}"
            )
        _refused(console, result, then=then)
    _say(console, *plan_words(result))
    _say(console, f"Applied revision {result.revision} of {result.workspace.key()}.")
    return result


async def file_export(
    *, rt: CliRuntime, console: Console, notes: Console, workspace: PlatformKey
) -> None:
    async with rt.sessionmaker() as session:
        tenant_id = await tenant_of(session, workspace)
        if tenant_id is None:
            raise DaimonError(f"Daimon is not installed in {workspace.key()}.")
        text = await export_file(session, tenant_id)
        unread = await unread_line(session, rt.settings, workspace)
    # The file goes to standard output, ready to redirect; the note to standard error.
    _say(notes, *([unread] if unread else []))
    console.print(text, markup=False, soft_wrap=True, end="")


@workspace_file_app.command("plan")
def plan_command(file: _FILE) -> None:
    """Print whom each name means, each gain and loss, and the plan's digest; change nothing."""
    text = file.read_text(encoding="utf-8")
    _run(lambda rt, console: file_plan(rt=rt, console=console, text=text))


@workspace_file_app.command("apply")
def apply_command(
    file: _FILE,
    confirm: Annotated[
        str | None,
        typer.Option(help="The digest `plan` printed; needed when the plan gains anything."),
    ] = None,
) -> None:
    """Make the file the workspace's next revision; a plan that gains anything needs --confirm."""
    text = file.read_text(encoding="utf-8")

    async def apply(rt: CliRuntime, console: Console) -> None:
        await file_apply(rt=rt, console=console, text=text, path=str(file), confirm=confirm)

    _run(apply)


@workspace_file_app.command("export")
def export_command(
    platform: Annotated[str, typer.Argument(help="The chat app: discord, slack or teams.")],
    external_id: Annotated[str, typer.Argument(help="Its id for the workspace (a guild id).")],
) -> None:
    """Print the workspace's applied file, each person as their platform id."""
    notes = Console(stderr=True, highlight=False)

    async def export(rt: CliRuntime, console: Console) -> None:
        # Parsed here so a bad id is refused as a line, like every other refusal.
        workspace = PlatformKey.parse(f"{platform}:{external_id}", kind="workspace")
        await file_export(rt=rt, console=console, notes=notes, workspace=workspace)

    _run(export)
