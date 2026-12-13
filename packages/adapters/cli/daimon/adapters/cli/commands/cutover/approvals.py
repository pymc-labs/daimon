"""The approval import: each routine tool approval the source system holds, as Daimon's own.

The export holds the source system's live approvals and the shared `identities`
(`source`); the code knows its shape, the file holds the content:

    {"approvals": [{"id": "<the source system's id>", "workspace": "discord:<server id>",
                    "routine": "<Daimon routine id>", "tool": "acme_send",
                    "revision": "<the routine revision it was approved at>",
                    "approved_by": "<person id>", "approved_at": "2026-12-01T10:00:00Z"}],
     "identities": [...]}

`revision` is the `rev` Daimon signed for the routine when the source system was called
(`mcp_identity.routine_revision`): a SHA-256 over Daimon's tenant id, the workspace, the
routine's id, owner, agent name, prompt and destination. The source system cannot compute
it any other way; an export with another hash matches no routine.

An approval names the routine as it was when the person approved it. It is imported only
while that still describes the routine:

- The routine's current revision is the approved one. The tool's new name then comes from
  the names file, and only if it is the file the workspace's latest rewording run recorded
  (same `Table.digest`) and that run is complete and still applied: every change written,
  none undone or left planned. Otherwise a person decides.
- Or the rewording step changed the routine since, by pure renames only
  (`stores.prompt_backups`, followed back across runs to the approved text). The tool's new
  name then comes from the tables those runs recorded, applied in order; the names file
  passed today is not used.

It is recorded at the routine's current revision through
`stores.routine_approvals.approve` with the source system's id, so running the import
again adds nothing. Anything else is listed for a person, never guessed: a routine changed
since, a tool with no successor or no proven new name, an approver with no account here,
two approvals for one routine and tool. A dry run works every approval out the same way,
writes it, and rolls it back.

What it prints: places (`routine <id>`), tool names, counts, fixed reasons, and an approval's
id when it is a UUID (else its position, `approvals[3]`). Never a prompt, a routine's name,
a names file's text, an email or a token.
"""

from __future__ import annotations

import re
import uuid
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Final, Literal, cast

from daimon.adapters.cli.commands.cutover import source
from daimon.adapters.cli.commands.cutover.names import (
    NamesFileError,
    Table,
    parse_table,
    tool_name,
)
from daimon.adapters.cli.commands.cutover.source import ExportError, Identity
from daimon.core.errors import StoreError
from daimon.core.mcp_identity import routine_revision
from daimon.core.stores import prompt_backups, routine_approvals
from daimon.core.stores.domain import RoutineRow, TenantRow
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.prompt_backups import Rewrite
from daimon.core.stores.routines import get_routine
from daimon.core.stores.tenants import get_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = ["ExportError", "Export", "OldApproval", "load_export", "parse_export", "run_import"]

REWORDINGS: Final = 20
"""How many rewordings of one routine the import follows back to the approved text."""
_REVISION: Final = re.compile(r"[0-9a-f]{64}")


@dataclass(frozen=True)
class OldApproval:
    id: str
    workspace: str
    routine: str
    tool: str
    revision: str
    approved_by: str
    approved_at: datetime
    position: int = 0

    def shown(self) -> str:
        return f"approval {self.id if source.uuid_text(self.id) else f'approvals[{self.position}]'}"


@dataclass(frozen=True)
class Export:
    approvals: list[OldApproval]
    identities: list[Identity]


def parse_export(doc: object) -> Export:
    """The export, checked strictly before anything is read or written."""
    approvals: list[OldApproval] = []
    first: dict[str, int] = {}
    for i, row in enumerate(source.rows(doc, "approvals")):
        entry = f"approvals[{i}]"
        old_id = source.ident(entry, row, "id")
        if old_id in first:
            raise ExportError(f"{entry}: id: the same as approvals[{first[old_id]}].")
        first[old_id] = i
        revision = source.text(entry, row, "revision")
        if not _REVISION.fullmatch(revision):
            raise ExportError(f"{entry}: revision: not a routine revision.")
        try:
            approved_at = datetime.fromisoformat(source.text(entry, row, "approved_at"))
        except ValueError as exc:
            raise ExportError(f"{entry}: approved_at: give an ISO date and time.") from exc
        if approved_at.tzinfo is None:
            raise ExportError(f"{entry}: approved_at: give a time zone.")
        tool = row.get("tool")
        if not tool_name(tool):
            raise ExportError(f"{entry}: tool: not a tool name.")
        approvals.append(
            OldApproval(
                old_id,
                source.ident(entry, row, "workspace"),
                source.ident(entry, row, "routine"),
                cast(str, tool),
                revision,
                source.ident(entry, row, "approved_by"),
                approved_at,
                i,
            )
        )
    return Export(approvals, source.identities(doc))


def load_export(path: Path) -> Export:
    try:
        return parse_export(source.read(path))
    except ExportError as exc:
        raise ExportError(f"{path}: {exc}") from exc


# ---- Importing ---------------------------------------------------------------------------------

Outcome = Literal["imported", "already", "person", "elsewhere"]


@dataclass(frozen=True)
class Result:
    """What became of one approval: where, which tool, and why when a person must look."""

    place: str
    tool: str
    outcome: Outcome
    why: str = ""


@dataclass(frozen=True)
class _Planned:
    old: OldApproval
    routine: RoutineRow
    tool: str
    approver: uuid.UUID


class _ForAPerson(Exception):
    pass


def _workspace(tenant: TenantRow) -> str:
    return f"{tenant.platform}:{tenant.external_id}"


def _place(routine: RoutineRow) -> str:
    return f"routine {routine.id}"


async def _rewordings(
    session: AsyncSession, tenant: TenantRow, routine: RoutineRow, revision: str
) -> list[Rewrite]:
    """The rewording step's changes from the approved text to the routine's current one,
    oldest first: none when the routine is as approved. A person decides when the approved
    text is not reached by the step's own changes."""
    workspace = _workspace(tenant)
    if routine_revision(routine, workspace=workspace) == revision:
        return []
    changes = await prompt_backups.written_at(session, tenant_id=tenant.id, place=_place(routine))
    text, walked = routine.trigger_message, list[Rewrite]()
    for _ in range(REWORDINGS):
        step = next(
            (c for c in changes if c.after == text and c.undo_facts.get("carry") is True), None
        )
        if step is None:
            break
        walked.append(step)
        text = step.before
        before = routine.model_copy(update={"trigger_message": text})
        if routine_revision(before, workspace=workspace) == revision:
            return walked[::-1]
    raise _ForAPerson("the routine changed since it was approved")


async def _recorded_digest(session: AsyncSession, tenant: TenantRow) -> str:
    """The digest of the names table the workspace's latest rewording run recorded, when
    that run is complete and still applied; else why a person decides."""
    run = await prompt_backups.latest_run(session, tenant_id=tenant.id)
    if run is None:
        raise _ForAPerson("no rewording run is recorded to prove the tool's new name")
    changes = await prompt_backups.load_run(session, tenant_id=tenant.id, run_id=run)
    if any(c.status != "written" for c in changes):
        raise _ForAPerson("the latest rewording run is unfinished or undone")
    try:
        return parse_table(changes[0].undo_facts.get("names")).digest()
    except (NamesFileError, IndexError) as exc:
        raise _ForAPerson("the rewording's record holds no usable names") from exc


def _successor(table: Table, tool: str) -> str:
    name = table.renamed(tool)
    if name.new is None:
        raise _ForAPerson("the tool has no successor")
    return name.new


async def _new_tool(
    session: AsyncSession, tenant: TenantRow, table: Table, steps: list[Rewrite], tool: str
) -> str:
    """The tool's name now: through each recorded rewording in order, or, for a routine the
    step never changed, through the names file the step recorded."""
    if not steps:
        if await _recorded_digest(session, tenant) != table.digest():
            raise _ForAPerson("the names file is not the one the rewording used")
        return _successor(table, tool)
    for step in steps:
        try:
            used = parse_table(step.undo_facts.get("names"))
        except NamesFileError as exc:
            raise _ForAPerson("the rewording's record holds no usable names") from exc
        tool = _successor(used, tool)
    return tool


async def _approver(
    session: AsyncSession, tenant: TenantRow, found: list[Identity], person: str
) -> uuid.UUID:
    accounts: set[uuid.UUID] = set()
    for user in source.chat_ids(found, person, tenant.platform, tenant.external_id):
        principal = await find_platform_principal(
            session, tenant_id=tenant.id, platform=tenant.platform, external_id=user
        )
        if principal is not None:
            accounts.add(principal.account_id)
    if len(accounts) == 1:
        return accounts.pop()
    if not accounts:
        raise _ForAPerson("the approver has no account in this workspace")
    raise _ForAPerson(f"the approver's chat ids are {len(accounts)} accounts here")


async def _plan(
    session: AsyncSession, tenant: TenantRow, export: Export, table: Table, old: OldApproval
) -> _Planned | Result:
    try:
        routine_id = uuid.UUID(old.routine)
    except ValueError:
        routine_id = None
    routine = await get_routine(session, routine_id, tenant_id=tenant.id) if routine_id else None
    if routine is None:
        return Result(old.shown(), old.tool, "person", "no such routine here")
    try:
        steps = await _rewordings(session, tenant, routine, old.revision)
        tool = await _new_tool(session, tenant, table, steps, old.tool)
        approver = await _approver(session, tenant, export.identities, old.approved_by)
    except _ForAPerson as exc:
        return Result(_place(routine), old.tool, "person", str(exc))
    return _Planned(old, routine, tool, approver)


async def _write(session: AsyncSession, tenant: TenantRow, plan: _Planned) -> Result:
    place, tool, routine = _place(plan.routine), plan.tool, plan.routine
    now = await get_routine(session, routine.id, tenant_id=tenant.id)
    revision = routine_revision(routine, workspace=_workspace(tenant))
    if now is None or routine_revision(now, workspace=_workspace(tenant)) != revision:
        return Result(place, tool, "person", "the routine changed during the import")
    made = await routine_approvals.approve(
        session,
        tenant_id=tenant.id,
        routine_id=routine.id,
        tool=tool,
        routine_revision=revision,
        approved_by_account_id=plan.approver,
        imported_from=plan.old.id,
        approved_at=plan.old.approved_at,
    )
    if made is not None:
        return Result(place, tool, "imported")
    live = await routine_approvals.live_approval(
        session, tenant_id=tenant.id, routine_id=routine.id, tool=tool, routine_revision=revision
    )
    if live is not None:
        return Result(place, tool, "already")
    # An import never replaces an approval on record (`approve`): one there for another
    # text of the routine, or one taken back since an earlier import, stays as it is.
    why = "an approval on record differs or was taken back; an admin approves again"
    return Result(place, tool, "person", why)


async def import_approvals(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    export: Export,
    table: Table,
    *,
    dry_run: bool,
) -> list[Result]:
    """Work every approval of the workspace out first, send two for one routine and tool to
    a person, then write each in its own transaction (rolled back with `dry_run`)."""
    async with sessions() as session:
        tenant = await get_tenant(session, tenant_id)
        if tenant is None or tenant.archived_at is not None:
            raise StoreError("Select an active tenant.")
        planned: list[_Planned | Result] = []
        for old in export.approvals:
            if old.workspace != _workspace(tenant):
                planned.append(Result(old.shown(), old.tool, "elsewhere"))
            else:
                planned.append(await _plan(session, tenant, export, table, old))
    targets = Counter((p.routine.id, p.tool) for p in planned if isinstance(p, _Planned))
    results: list[Result] = []
    for plan in planned:
        if isinstance(plan, Result):
            results.append(plan)
            continue
        if (n := targets[plan.routine.id, plan.tool]) > 1:
            why = f"the export has {n} approvals for this routine and tool"
            results.append(Result(_place(plan.routine), plan.tool, "person", why))
            continue
        async with sessions() as session:
            tx = await session.begin()
            try:
                results.append(await _write(session, tenant, plan))
            except BaseException:
                await tx.rollback()
                raise
            await (tx.rollback() if dry_run else tx.commit())
    return results


async def run_import(
    sessions: async_sessionmaker[AsyncSession],
    out: Callable[[str], None],
    *,
    tenant_id: uuid.UUID,
    export: Export,
    table: Table,
    dry_run: bool,
) -> int:
    """Import and say what became of each approval; 1 when one is left for a person."""
    results = await import_approvals(sessions, tenant_id, export, table, dry_run=dry_run)
    said = {"imported": "would be imported" if dry_run else "imported", "already": "already here"}
    for r in results:
        if r.outcome in said:
            out(f"{r.place}: {r.tool}: {said[r.outcome]}")
        elif r.outcome == "person":
            out(f"{r.place}: {r.tool}: for a person: {r.why}")
    count = Counter(r.outcome for r in results)
    verb = "Would import" if dry_run else "Imported"
    out(
        f"{verb} {count['imported']} approvals; {count['already']} already here; "
        f"{count['person']} for a person; {count['elsewhere']} for another workspace."
        + (" Nothing was written." if dry_run else "")
    )
    return 1 if count["person"] else 0
