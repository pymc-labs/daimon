"""`daimon cutover`: the one-time steps that move a workspace onto Spaces and built-in tools.

Hidden: it runs whatever the switches say, because these steps come before an operator
switches them on. Each step's work is in its own module; the commands here only build the
runtime and print what the work says.
"""

from __future__ import annotations

import uuid
from collections import Counter
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Annotated, Protocol

import typer
from daimon.adapters.cli.commands.cutover import approvals, links, reword
from daimon.adapters.cli.commands.cutover.names import NamesFileError, Table, load_table
from daimon.adapters.cli.commands.recorder_handover import recorder_app
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.runtime import build_runtime
from daimon.core.config import load_settings
from daimon.core.errors import UserFacingError
from daimon.core.stores import prompt_backups
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

cutover_app = typer.Typer(
    help="Copy keys and links, reword saved text, and export the old archive.",
    hidden=True,
    no_args_is_help=True,
)
reword_app = typer.Typer(
    help=(
        "Change saved text that names a tool the switch renames or removes, and undo it. "
        "Each run keeps a backup of every place it changed until you drop it: keep it until "
        "the switch is final (the release that removes the source system's tools), so the "
        "switch can still be rolled back, then drop it."
    ),
    no_args_is_help=True,
)
cutover_app.add_typer(reword_app, name="reword")
approvals_app = typer.Typer(
    help="Copy the source system's routine tool approvals, once the rewording has run.",
    no_args_is_help=True,
)
cutover_app.add_typer(approvals_app, name="approvals")
links_app = typer.Typer(
    help="Copy people's account links (company email, GitHub account and the others the "
    "source system holds) from the source system.",
    no_args_is_help=True,
)
cutover_app.add_typer(links_app, name="links")
cutover_app.add_typer(recorder_app, name="recorder")


class Out(Protocol):
    def __call__(self, line: str) -> None: ...


Work = Callable[[async_sessionmaker[AsyncSession], Out, str], Awaitable[int]]
"""One command's work: the sessions, where to say each line, and the operator's name."""


TenantOption = Annotated[uuid.UUID, typer.Option("--tenant", help="The workspace.")]
_NAMES_HELP = (
    "The names file: a JSON object with servers (the tool servers that go away), renames "
    "(old name to new), gone (old name to what to use instead) and after_server (names "
    "from renames or gone that count only after a server's name)."
)
NamesOption = Annotated[Path, typer.Option("--names", help=_NAMES_HELP)]
NewRunNamesOption = Annotated[
    Path | None,
    typer.Option("--names", help=_NAMES_HELP + " Required to start a run; not with --run."),
]
RunOption = Annotated[
    uuid.UUID | None, typer.Option("--run", help="A run's id, as install printed it.")
]
DryRunOption = Annotated[
    bool, typer.Option("--dry-run", help="Say what it would do; write nothing.")
]


def _table(names: Path) -> Table:
    try:
        return load_table(names)
    except NamesFileError as exc:
        raise typer.BadParameter(str(exc), param_hint="--names") from exc


def _cli(work: Work) -> None:
    """Run one command's work against the deployment's database."""
    settings = load_settings()

    async def run() -> None:
        async with build_runtime(settings) as rt:
            console = Console(highlight=False)

            def say(line: str) -> None:
                console.print(line, markup=False, emoji=False, soft_wrap=True)

            code = await work(rt.sessionmaker, say, rt.settings.cli.local_user)
            if code:
                raise typer.Exit(code)

    run_cli(run(), console=Console(stderr=True, highlight=False))


def _say_people(out: Out, reading: reword.Reading, table: Table) -> int:
    hits = reword.for_a_person(reading, table)
    for hit in hits:
        instead = f"{hit.new} (the owner changes it)" if hit.new else hit.say
        out(f"{hit.place}: {hit.old}: for a person: {instead}")
    for kind, why in sorted(reading.incomplete.items()):
        out(f"{kind}: not read completely: {why}")
    return len(hits)


async def run_scan(
    sessions: async_sessionmaker[AsyncSession],
    out: Out,
    *,
    tenant_id: uuid.UUID,
    table: Table,
) -> int:
    """List what the step would change and what is left for a person; 1 when anything is left."""
    reading = await reword.read(sessions, tenant_id)
    todo = reword.plan(reading, table)
    for place in todo:
        renamed = [h.old for h in table.hits(place.name, place.text) if h.new]
        out(f"{place.name}: rewords {', '.join(sorted(set(renamed)))}")
    left = _say_people(out, reading, table)
    out(f"{len(todo)} places to reword; {left} old names for a person.")
    return 1 if left or reading.incomplete else 0


def _say_steps(out: Out, steps: list[reword.Step]) -> Counter[str]:
    for step in steps:
        moved = f"; {step.approvals} routine approvals moved" if step.approvals else ""
        why = f": {step.why}" if step.why else ""
        out(f"{step.place}: {step.outcome}{why}{moved}")
    return Counter(step.outcome for step in steps)


async def run_install(
    sessions: async_sessionmaker[AsyncSession],
    out: Out,
    *,
    tenant_id: uuid.UUID,
    table: Table | None,
    operator: str,
    run_id: uuid.UUID | None,
    dry_run: bool,
) -> int:
    """Start a run with `table` (or carry on with `run_id`, from what the run recorded) and
    write it; 1 when a place was skipped."""
    if run_id is None:
        if table is None:
            raise UserFacingError("Give the names file with --names to start a run.")
        reading = await reword.read(sessions, tenant_id)
        todo = reword.plan(reading, table)
        if dry_run:
            for place in todo:
                out(f"{place.name}: would be reworded")
            out(f"Would reword {len(todo)} places; nothing was written.")
            return 0
        if not todo:
            out("Nothing to reword.")
            return 0
        run_id = await reword.record(sessions, tenant_id, todo, table)
        out(f"Run {run_id}: recorded {len(todo)} changes.")
    elif dry_run:
        async with sessions() as session:
            changes = await prompt_backups.load_run(session, tenant_id=tenant_id, run_id=run_id)
        left = [c.place for c in changes if c.status == "planned"]
        for place in left:
            out(f"{place}: would be reworded")
        out(f"Would reword {len(left)} places of run {run_id}; nothing was written.")
        return 0
    counts = _say_steps(out, await reword.install(sessions, tenant_id, run_id, operator=operator))
    out(
        f"Run {run_id}: {counts['written']} written, {counts['skipped']} skipped. "
        "Run install again with --run to finish a skipped place."
    )
    return 1 if counts["skipped"] else 0


async def run_undo(
    sessions: async_sessionmaker[AsyncSession],
    out: Out,
    *,
    tenant_id: uuid.UUID,
    operator: str,
    run_id: uuid.UUID | None,
    dry_run: bool,
) -> int:
    """Undo a run (the latest when `run_id` is None); 1 when a place was kept or skipped."""
    if run_id is None:
        async with sessions() as session:
            run_id = await prompt_backups.latest_run(session, tenant_id=tenant_id)
        if run_id is None:
            out("No rewording run in this workspace: nothing to undo.")
            return 1
    steps = await reword.undo(sessions, tenant_id, run_id, operator=operator, dry_run=dry_run)
    counts = _say_steps(out, steps)
    verb = "Would put back" if dry_run else "Put back"
    out(
        f"{verb} {counts['undone']} places of run {run_id}; {counts['kept']} left as someone "
        f"changed them, {counts['skipped']} skipped." + (" Nothing was written." if dry_run else "")
    )
    return 1 if counts["kept"] or counts["skipped"] else 0


async def run_drop(
    sessions: async_sessionmaker[AsyncSession], out: Out, *, tenant_id: uuid.UUID, run_id: uuid.UUID
) -> int:
    async with sessions.begin() as session:
        gone = await prompt_backups.delete_run(session, tenant_id=tenant_id, run_id=run_id)
    if not gone:
        out(f"No run {run_id} in this workspace.")
        return 1
    out(f"Dropped run {run_id}: {gone} backed-up places. It can no longer be undone.")
    return 0


@reword_app.command("scan")
def scan_command(tenant: TenantOption, names: NamesOption) -> None:
    """List the places the step would reword, and each old name left for a person."""
    table = _table(names)
    _cli(lambda sessions, out, _op: run_scan(sessions, out, tenant_id=tenant, table=table))


@reword_app.command("install")
def install_command(
    tenant: TenantOption,
    names: NewRunNamesOption = None,
    run: RunOption = None,
    dry_run: DryRunOption = False,
) -> None:
    """Reword every routine prompt that names a renamed tool, keeping a backup of each.

    Without --run it starts a new run from the names file; with --run it finishes the places
    that run skipped, with the names it was planned with. A routine's approvals move with its
    prompt when the change is only renamed tools.
    """
    if run is not None and names is not None:
        raise typer.BadParameter(
            "a run carries on with the names it was planned with: leave it out with --run.",
            param_hint="--names",
        )
    if run is None and names is None:
        raise typer.BadParameter("give the names file to start a run.", param_hint="--names")
    table = _table(names) if names is not None else None
    _cli(
        lambda sessions, out, operator: run_install(
            sessions,
            out,
            tenant_id=tenant,
            table=table,
            operator=operator,
            run_id=run,
            dry_run=dry_run,
        )  # fmt: skip
    )


@reword_app.command("undo")
def undo_command(
    tenant: TenantOption, run: RunOption = None, dry_run: DryRunOption = False
) -> None:
    """Put back what a run changed (the latest run without --run), with the approvals it
    moved. A place someone changed since is left as they made it."""
    _cli(
        lambda sessions, out, operator: run_undo(
            sessions, out, tenant_id=tenant, operator=operator, run_id=run, dry_run=dry_run
        )
    )


@reword_app.command("drop")
def drop_command(
    tenant: TenantOption,
    run: Annotated[uuid.UUID, typer.Option("--run", help="The run to drop.")],
) -> None:
    """Delete a run's backups once the switch is final: after the release that removes the
    source system's tools, putting the old names back would only break routines. A dropped
    run can no longer be undone."""
    _cli(lambda sessions, out, _op: run_drop(sessions, out, tenant_id=tenant, run_id=run))


ExportOption = Annotated[
    Path, typer.Option("--export", help="The source system's export: a JSON file.")
]


@approvals_app.command("import")
def approvals_import_command(
    tenant: TenantOption,
    export: ExportOption,
    names: NamesOption,
    dry_run: DryRunOption = False,
) -> None:
    """Import each approval that still describes its routine, at its current revision and
    under the tool's new name; list the rest for a person. Run it after reword install.
    Safe to run again."""
    table = _table(names)
    try:
        rows = approvals.load_export(export)
    except approvals.ExportError as exc:
        raise typer.BadParameter(str(exc), param_hint="--export") from exc
    _cli(
        lambda sessions, out, _op: approvals.run_import(
            sessions, out, tenant_id=tenant, export=rows, table=table, dry_run=dry_run
        )
    )


@links_app.command("import")
def links_import_command(
    tenant: TenantOption, export: ExportOption, dry_run: DryRunOption = False
) -> None:
    """Link each person's accounts elsewhere to their Daimon account, or hold them until
    they first write; never replace a link that exists. List the rest for a person. Safe to
    run again."""
    try:
        found = links.load_export(export)
    except links.ExportError as exc:
        raise typer.BadParameter(str(exc), param_hint="--export") from exc
    _cli(
        lambda sessions, out, _op: links.run_import(
            sessions, out, tenant_id=tenant, export=found, dry_run=dry_run
        )
    )
