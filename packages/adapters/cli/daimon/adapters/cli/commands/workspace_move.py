"""daimon deployment move-workspace ...: move this deployment to another Anthropic workspace.

Managed Agents resources cannot be moved between workspaces, so the move
copies them and rewrites the IDs the database stores:

1. `plan` reads both sides and changes nothing.
2. `copy` copies this deployment's agents, environments, skills and memory
   stores into the target workspace. Production keeps running; re-run it to
   bring the copies up to date.
3. With every writer stopped: `copy` once more, then `rewrite`, then switch
   the deployment's API key to the target workspace's key.
4. `check` reports any old ID still stored.
5. `external-ids` prints each moved agent's old and new UUID for every server
   Daimon signs identities for. Such a server keeps its own record of agents
   by those UUIDs; re-point it before the bots start.
6. `rewrite --undo` puts the old IDs back, for a rollback before users return;
   `external-ids --undo` gives the matching changes for those servers.

Sessions stay in the old workspace. A thread's next message finds its session
gone and starts a successor, as after any lost session.
"""

from __future__ import annotations

import json
import os
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Annotated

import typer
from anthropic import AsyncAnthropic, DefaultAsyncHttpxClient
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.core.config import Settings, SignedIdentityServer, load_settings
from daimon.core.constants import MA_MAX_RETRIES
from daimon.core.skills.rate_limit import SkillsRateLimitedTransport
from daimon.core.stores.domain import WorkspaceMoveMapRow
from daimon.core.stores.tenants import list_all_tenant_ids, list_tenants_by_platform
from daimon.core.stores.workspace_move import (
    KEPT_AS_HISTORY,
    ColumnPass,
    Progress,
    collect_id_tokens,
    find_mapped_ids,
    id_map_from_rows,
    list_map,
    rewrite_stored_ids,
    upsert_map_entry,
)
from daimon.core.workspace_move import IdMap, WorkspaceMoveError
from daimon.core.workspace_move_copy import Workspace, copy_deployment, read_inventory
from daimon.core.workspace_move_external_ids import (
    AgentIdChange,
    external_agent_id_changes,
    listed_agent_id_changes,
)
from rich.console import Console

move_workspace_app = typer.Typer(
    help="Move this deployment's Managed Agents resources to another Anthropic workspace."
)

TARGET_KEY_ENV = "DAIMON_MOVE_TARGET_ANTHROPIC_KEY"


def _run(command: Callable[[CliRuntime, Console], Awaitable[None]]) -> None:
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_runtime() -> None:
        async with build_runtime(settings, role="migrate") as rt:
            await command(rt, console)

    run_cli(_with_runtime(), console=console)


def _say(console: Console, line: str) -> None:
    """One progress line, written out now: an operator follows a long step as it runs."""
    console.print(line, markup=False)
    console.file.flush()


def _column_progress(console: Console, step: str) -> Progress:
    """A line per column that had rows to check or took a second or more."""

    def show(column: ColumnPass) -> None:
        if column.rows or column.changed or column.seconds >= 1:
            outcome = "rewritten" if step == "rewrite" else "still holding an old ID"
            _say(
                console,
                f"{step} {column.column}: {column.rows} rows read, {column.changed} {outcome}, "
                f"{column.seconds:.1f}s",
            )

    return show


def _target_client(settings: Settings) -> AsyncAnthropic:
    key = os.environ.get(TARGET_KEY_ENV)
    if not key:
        raise WorkspaceMoveError(f"set {TARGET_KEY_ENV} to an API key of the target workspace")
    return AsyncAnthropic(
        api_key=key,
        base_url=str(settings.anthropic.base_url),
        max_retries=MA_MAX_RETRIES,
        http_client=DefaultAsyncHttpxClient(
            transport=SkillsRateLimitedTransport(settings.anthropic.skills_requests_per_minute)
        ),
    )


async def _tenant_ids(rt: CliRuntime) -> set[str]:
    async with rt.sessionmaker() as session:
        return {str(tenant_id) for tenant_id in await list_all_tenant_ids(session)}


async def _referenced_ids(rt: CliRuntime, console: Console, *, by_column: bool = False) -> set[str]:
    started = time.monotonic()
    async with rt.sessionmaker() as session:
        found = await collect_id_tokens(session)
    console.print(
        f"Database names {len(found)} Anthropic IDs (scan took {time.monotonic() - started:.1f}s)."
    )
    if by_column:
        columns: dict[str, int] = {}
        for found_in in found.values():
            for column in found_in:
                columns[column] = columns.get(column, 0) + 1
        for column, count in sorted(columns.items()):
            console.print(f"  {column}: {count} IDs", markup=False)
    return set(found)


async def _external_changes(rt: CliRuntime, *, undo: bool) -> dict[str, tuple[AgentIdChange, ...]]:
    async with rt.sessionmaker() as session:
        rows = await list_map(session)
    return external_agent_id_changes(
        rows,
        await list_tenants_by_platform(rt.sessionmaker),
        rt.settings.mcp_identity.ordinary_servers,
        undo=undo,
    )


def _remind_servers(
    console: Console,
    changes: Mapping[str, Sequence[AgentIdChange]],
    *,
    undo: bool,
    identity_servers: Iterable[SignedIdentityServer],
    checking: bool = False,
) -> None:
    """One line naming the signed-identity servers whose agent UUIDs must follow the database.

    A rewrite just changed the IDs, so it says which way to re-point. `checking`
    cannot tell which IDs the database is on or what the servers hold, so it
    names both directions.
    """
    names = sorted(name for name, found in changes.items() if found)
    if not names:
        return
    servers = f"Signed-identity server{'s' if len(names) > 1 else ''} {', '.join(names)}"
    if checking:
        line = (
            f"{servers} {'keep their' if len(names) > 1 else 'keeps its'} own record of agent "
            "IDs, which must match this database: after `rewrite`, re-point with the output of "
            "`daimon deployment move-workspace external-ids`; after `rewrite --undo`, with "
            "`external-ids --undo`."
        )
    elif undo:
        line = (
            f"{servers}: if re-pointed to the new agent IDs, point back with the output of "
            "`daimon deployment move-workspace external-ids --undo` before the bots start."
        )
    else:
        line = (
            f"{servers} {'know' if len(names) > 1 else 'knows'} agents by the old IDs. "
            "Re-point with the output of `daimon deployment move-workspace external-ids` "
            "before the bots start."
        )
    console.print(line, markup=False)
    # A server's `agents` list may hold an agent's UUID: that entry moves with the agent.
    identity_servers = list(identity_servers)
    listed = listed_agent_id_changes(identity_servers, changes)
    if checking:
        # A check does not know which way the move last went, so it states both ids and
        # changes nothing the operator already corrected.
        swapped = {
            name: tuple(AgentIdChange(c.workspace, old=c.new, new=c.old) for c in found)
            for name, found in changes.items()
        }
        held = [(name, c.old, c.old, c.new) for name, found in listed.items() for c in found] + [
            (name, c.old, c.new, c.old)
            for name, found in listed_agent_id_changes(identity_servers, swapped).items()
            for c in found
        ]
        for name, entry, before, after in sorted(held):
            console.print(
                f"Server {name} lists an agent by id in its agents: {entry}. After `rewrite` the "
                f"list must hold {after}; after `rewrite --undo`, {before}.",
                markup=False,
            )
        return
    for name, old, new in sorted(
        (name, c.old, c.new) for name, found in listed.items() for c in found
    ):
        console.print(
            f"Server {name} lists an agent by id in its agents: replace {old} with {new}.",
            markup=False,
        )


@move_workspace_app.command("plan")
def plan_command() -> None:
    """Show what a copy would take and what the database references. Changes nothing."""
    _run(_plan)


async def _plan(rt: CliRuntime, console: Console) -> None:
    referenced = await _referenced_ids(rt, console, by_column=True)
    inventory = await read_inventory(
        Workspace.of(rt.anthropic), tenant_ids=await _tenant_ids(rt), referenced_ids=referenced
    )
    console.print(
        f"Live in this workspace and this deployment's: {len(inventory.agents)} agents "
        f"(versions total {sum(agent.version for agent in inventory.agents)}), "
        f"{len(inventory.environments)} environments, {len(inventory.skill_ids)} custom skills, "
        f"{len(inventory.memory_stores)} memory stores."
    )
    reasons: dict[str, int] = {}
    for reason in inventory.not_live.values():
        reasons[reason] = reasons.get(reason, 0) + 1
    console.print(
        "Database references that are not live (left as they are): "
        + (", ".join(f"{count} {reason}" for reason, count in sorted(reasons.items())) or "none")
    )
    async with rt.sessionmaker() as session:
        rows = await list_map(session)
    console.print(f"Copies already recorded: {len(rows)}.")


@move_workspace_app.command("copy")
def copy_command() -> None:
    """Copy, or bring up to date, this deployment's resources in the target workspace.

    Reads the target key from DAIMON_MOVE_TARGET_ANTHROPIC_KEY. Nothing in
    this deployment's own workspace changes.
    """
    _run(_copy)


async def _copy(rt: CliRuntime, console: Console) -> None:
    referenced = await _referenced_ids(rt, console)
    async with rt.sessionmaker() as session:
        known = await list_map(session)

    async def record(row: WorkspaceMoveMapRow) -> None:
        async with rt.sessionmaker.begin() as session:
            await upsert_map_entry(session, row)

    started = time.monotonic()
    async with _target_client(rt.settings) as target:
        inventory, report = await copy_deployment(
            Workspace.of(rt.anthropic),
            Workspace.of(target),
            tenant_ids=await _tenant_ids(rt),
            referenced_ids=referenced,
            copies=known,
            record=record,
            progress=lambda line: _say(console, line),
            sessions=rt.sessionmaker,
        )
    console.print(f"Copy finished in {time.monotonic() - started:.0f}s.")
    for label, bucket in (
        ("created", report.created),
        ("updated", report.updated),
        ("retired", report.retired),
        ("unchanged", report.unchanged),
    ):
        console.print(f"{label}: " + (", ".join(f"{n} {k}" for k, n in bucket.items()) or "-"))
    if inventory.not_live:
        console.print(f"{len(inventory.not_live)} database references are not live; left as is.")
    for line in report.inexact_versions:
        console.print(f"version not exact: {line}", markup=False)
    if report.inexact_versions:
        raise WorkspaceMoveError(
            f"{len(report.inexact_versions)} agent copies are not on their source's version; "
            "rewrite refuses until a copy run lands them exactly"
        )


@move_workspace_app.command("rewrite")
def rewrite_command(
    dry_run: Annotated[
        bool, typer.Option("--dry-run", help="Rewrite, report and roll back.")
    ] = False,
    undo: Annotated[bool, typer.Option("--undo", help="Put the old IDs back (rollback).")] = False,
) -> None:
    """Rewrite every stored ID from the map, in one transaction, then prove none is left.

    Run only with every writer stopped. The transaction commits only when no
    mapped ID remains outside the tables kept as history.
    """

    async def _go(rt: CliRuntime, console: Console) -> None:
        await _rewrite(rt, console, dry_run=dry_run, undo=undo)

    _run(_go)


async def _rewrite(rt: CliRuntime, console: Console, *, dry_run: bool, undo: bool) -> None:
    started = time.monotonic()
    async with rt.sessionmaker() as session:
        rows = await list_map(session)
        unfinished = sorted(row.old_id for row in rows if row.source_version is None)
        if unfinished and not undo:
            raise WorkspaceMoveError(
                f"{len(unfinished)} copies are unfinished (first: {unfinished[0]}); "
                "run copy until it succeeds"
            )
        id_map = id_map_from_rows(rows, tenant_ids=await list_all_tenant_ids(session))
        if undo:
            id_map = IdMap(
                ids={new: old for old, new in id_map.ids.items()},
                versions={new: old for old, new in id_map.versions.items()},
            )
        if id_map.is_empty():
            raise WorkspaceMoveError("no copies recorded; run copy first")
        _say(console, f"Rewriting {len(id_map.ids)} IDs and {len(id_map.versions)} versions.")
        try:
            report = await rewrite_stored_ids(
                session, id_map, progress=_column_progress(console, "rewrite")
            )
            _say(console, f"Rewrite pass done at {time.monotonic() - started:.1f}s; rescanning.")
            left = await find_mapped_ids(
                session,
                id_map,
                refused=report.refused,
                progress=_column_progress(console, "rescan"),
            )
        except BaseException:
            await session.rollback()
            raise
        for column, count in sorted(report.rows_by_column.items()):
            console.print(f"{column}: {count}", markup=False)
        for refused in report.refused:
            console.print(f"refused in {refused.column}: {refused.error}", markup=False)
        console.print(
            f"Rewrote {report.rows} values in {len(report.rows_by_column)} columns "
            f"in {time.monotonic() - started:.1f}s; kept as history: "
            f"{', '.join(sorted(KEPT_AS_HISTORY))}."
        )
        if left:
            await session.rollback()
            columns = sorted({column for found in left.values() for column in found})
            raise WorkspaceMoveError(
                f"{len(left)} old IDs remain after the rewrite, in {', '.join(columns)}; "
                "rolled back"
            )
        if dry_run:
            await session.rollback()
            console.print("Dry run: rolled back.")
            return
        await session.commit()
    console.print("Committed. No mapped ID remains.")
    _remind_servers(
        console,
        await _external_changes(rt, undo=undo),
        undo=undo,
        identity_servers=rt.settings.mcp_identity.ordinary_servers,
    )


@move_workspace_app.command("check")
def check_command() -> None:
    """Report any stored old ID the map covers. Changes nothing."""
    _run(_check)


async def _check(rt: CliRuntime, console: Console) -> None:
    async with rt.sessionmaker() as session:
        id_map = id_map_from_rows(
            await list_map(session), tenant_ids=await list_all_tenant_ids(session)
        )
        left = await find_mapped_ids(session, id_map, progress=_column_progress(console, "check"))
    if not left:
        console.print("No mapped old ID is stored.")
    for token, columns in sorted(left.items()):
        console.print(f"{token}: {', '.join(sorted(columns))}", markup=False)
    # Those servers are out of sight here, so the reminder never fails the check.
    _remind_servers(
        console,
        await _external_changes(rt, undo=False),
        undo=False,
        identity_servers=rt.settings.mcp_identity.ordinary_servers,
        checking=True,
    )
    if left:
        raise typer.Exit(code=1)


@move_workspace_app.command("external-ids")
def external_ids_command(
    output: Annotated[
        Path | None, typer.Option("--output", help="Write the JSON to this file.")
    ] = None,
    undo: Annotated[
        bool, typer.Option("--undo", help="Swap old and new, to match `rewrite --undo`.")
    ] = False,
) -> None:
    """Print each moved agent's old and new UUID for every signed-identity server. Changes nothing.

    Such a server keeps its own record of agents by these UUIDs. The JSON is an
    object keyed by server name, each a list of {"workspace", "old", "new"}.
    Re-point every listed server with it before the bots start.
    """

    async def _go(rt: CliRuntime, console: Console) -> None:
        await _external_ids(rt, console, output=output, undo=undo)

    _run(_go)


async def _external_ids(
    rt: CliRuntime, console: Console, *, output: Path | None, undo: bool
) -> None:
    if not rt.settings.mcp_identity.ordinary_servers:
        console.print("No signed-identity server is configured; nothing to re-point.")
        return
    changes = await _external_changes(rt, undo=undo)
    if not any(changes.values()):
        console.print(
            "No copied agent is in a workspace a signed-identity server serves; "
            "nothing to re-point."
        )
        return
    rendered = json.dumps(
        {
            name: [
                {"workspace": change.workspace, "old": str(change.old), "new": str(change.new)}
                for change in found
            ]
            for name, found in changes.items()
        },
        indent=2,
    )
    if output is None:
        console.print(rendered, soft_wrap=True, markup=False, emoji=False)
        return
    output.write_text(rendered + "\n")
    console.print(
        f"Wrote {sum(len(found) for found in changes.values())} agent ID changes to {output}.",
        markup=False,
    )
