"""The rewording step: text a model reads that names a tool the switch renames or removes.

`scan` reads each place and lists the old names in it. `install` records every change of a
run (`stores.prompt_backups`) before its first write, then writes each one through Daimon's
own path and marks it written in the same transaction, so a run stopped part way carries on
where it stopped. `undo` puts each written change back, last first, from the record alone,
and leaves a place someone edited since as they made it (`kept`). `drop` deletes a run's
record once it may no longer be undone.

What it writes: a routine's prompt, through the operator's reword
(`stores.routines.operator_reword_routine`: owner, destination and opt-in kept, audited).
A routine's tool approvals name its revision, which holds its prompt; they move to the new
revision only when the new prompt is exactly the names table's rewording of the old one
(`names`), so nothing a person typed rides on an approval given before.

What it only lists, for a person: an old name with no successor, and a watch's
instructions and the tool it checks (Daimon has no operator edit of a watch; its owner
makes the change).

A place's text belongs to whoever wrote it. It is read here only to be changed or counted:
the output names places, old names and counts, never the text, and the record keeps it
only for the undo.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Final, Literal

from daimon.adapters.cli.commands.cutover.names import Hit, Table
from daimon.core.errors import StoreError
from daimon.core.mcp_identity import routine_revision
from daimon.core.stores import prompt_backups, routine_approvals
from daimon.core.stores.domain import RoutineRow, TenantRow
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.prompt_backups import Rewrite
from daimon.core.stores.routines import (
    get_routine,
    list_routines_for_tenant,
    operator_reword_routine,
    prompt_sha256,
    reword_blocked_by,
)
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.watches import list_tenant_watches
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

REASON: Final = "the switch's rewording step"
"""The reason the routine's audit row keeps for each change and its undo."""
WATCH_LIMIT: Final = 500
"""`list_tenant_watches` returns at most this many: a full page is not a complete read."""


@dataclass(frozen=True)
class Place:
    """A place a model reads: its name (`routine <id>`), its text, the routine behind it
    when the step writes it, and whose text it is."""

    name: str
    text: str
    routine: RoutineRow | None = None
    owner_account_id: uuid.UUID | None = None

    @property
    def writes(self) -> bool:
        return self.routine is not None


@dataclass
class Reading:
    places: list[Place] = field(default_factory=list[Place])
    incomplete: dict[str, str] = field(default_factory=dict[str, str])


def routine_place(routine_id: uuid.UUID) -> str:
    return f"routine {routine_id}"


def _workspace(tenant: TenantRow) -> str:
    """The workspace as a routine's revision names it (`identity_relay`)."""
    return f"{tenant.platform}:{tenant.external_id}"


async def _owner(session: AsyncSession, tenant: TenantRow, routine: RoutineRow) -> uuid.UUID | None:
    if routine.created_by_user_id is None:
        return None
    owner = await find_platform_principal(
        session,
        tenant_id=tenant.id,
        platform=tenant.platform,
        external_id=routine.created_by_user_id,
    )
    return owner.account_id if owner is not None else None


async def _tenant(session: AsyncSession, tenant_id: uuid.UUID) -> TenantRow:
    tenant = await get_tenant(session, tenant_id)
    if tenant is None or tenant.archived_at is not None:
        raise StoreError("Select an active tenant.")
    return tenant


async def read(sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> Reading:
    """Every place this step reads in the workspace."""
    out = Reading()
    async with sessions() as session:
        tenant = await _tenant(session, tenant_id)
        for routine in await list_routines_for_tenant(session, tenant_id=tenant_id):
            out.places.append(
                Place(
                    routine_place(routine.id),
                    routine.trigger_message,
                    routine,
                    await _owner(session, tenant, routine),
                )
            )
        watches = await list_tenant_watches(session, tenant_id=tenant_id, now=datetime.now(UTC))
    if len(watches) >= WATCH_LIMIT:
        out.incomplete["watches"] = f"the list stops at {WATCH_LIMIT}"
    for activity in watches:
        watch = activity.watch
        out.places += watch_places(watch.id, watch.instructions, watch.source_state)
    return out


def watch_places(
    watch_id: uuid.UUID, instructions: str, source_state: Mapping[str, object]
) -> list[Place]:
    """A watch's instructions, and the tool it checks when it polls one: both for its
    owner to change (a polled tool's arguments may differ, so the owner makes it again)."""
    places = [Place(f"watch {watch_id}", instructions)]
    if (tool := source_state.get("tool")) is not None:
        places.append(Place(f"watch {watch_id} checks", str(tool)))
    return places


def plan(reading: Reading, table: Table) -> list[Place]:
    """The places the step rewrites: those it writes whose text holds a pure rename."""
    return [p for p in reading.places if p.writes and table.reword(p.text) != p.text]


def for_a_person(reading: Reading, table: Table) -> list[Hit]:
    """Every old name the step does not change itself."""
    return [
        h
        for p in reading.places
        for h in table.hits(p.name, p.text)
        if h.new is None or not p.writes
    ]


# ---- Writing ----------------------------------------------------------------------------------

Outcome = Literal["written", "undone", "kept", "skipped"]


@dataclass(frozen=True)
class Step:
    """What happened at one place: its outcome, and why when it was skipped or kept."""

    place: str
    outcome: Outcome
    why: str = ""
    approvals: int = 0


def _routine_id(place: str) -> uuid.UUID:
    kind, _, ident = place.partition(" ")
    if kind != "routine":
        raise StoreError(f"{place}: the step writes only routines.")
    return uuid.UUID(ident)


async def record(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    places: Sequence[Place],
    table: Table,
) -> uuid.UUID:
    """Record a new run's changes before any is written; the run's id. Each change is the
    table's rewording of the place, so the routine's approvals move with it. Each keeps the
    table it was planned with, so carrying the run on or undoing it needs no names file."""
    names = table.document()
    run_id = uuid.uuid4()
    async with sessions.begin() as session:
        await prompt_backups.record_run(
            session,
            tenant_id=tenant_id,
            run_id=run_id,
            rewrites=[
                # The table's own rewording: the routine's approvals ride on it (`carry`).
                Rewrite(
                    p.name,
                    p.text,
                    table.reword(p.text),
                    p.owner_account_id,
                    {"carry": True, "names": names},
                )
                for p in places
            ],
        )
    return run_id


async def _reword_routine(
    session: AsyncSession,
    tenant: TenantRow,
    routine_id: uuid.UUID,
    *,
    frm: str,
    to: str,
    operator: str,
    carry: bool,
    only: list[uuid.UUID] | None = None,
) -> list[uuid.UUID]:
    """Change the routine's prompt from `frm` to `to` under its row lock; when `carry`,
    move its live approvals (`only` those, when given) to the new revision. The ids moved."""
    current = await get_routine(session, routine_id, tenant_id=tenant.id)
    if current is None:
        raise StoreError("the routine is gone")
    workspace = _workspace(tenant)
    changed = await operator_reword_routine(
        session,
        routine_id,
        tenant_id=tenant.id,
        trigger_message=to,
        expected_sha256=prompt_sha256(frm),
        expected_updated_at=current.updated_at,
        operator=operator,
        reason=REASON,
    )
    if not carry:
        return []
    return await routine_approvals.move_revision(
        session,
        tenant_id=tenant.id,
        routine_id=routine_id,
        old_revision=routine_revision(current, workspace=workspace),
        new_revision=routine_revision(changed, workspace=workspace),
        ids=only,
    )


async def install(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    run_id: uuid.UUID,
    *,
    operator: str,
) -> list[Step]:
    """Write each change of the run still planned, each in its own transaction with its
    mark. A place changed since the plan, or with a run or post unfinished, is skipped and
    stays planned: install it again later. Whether approvals move was decided when the run
    was recorded (`record`), so carrying on needs no table."""
    async with sessions() as session:
        tenant = await _tenant(session, tenant_id)
        changes = await prompt_backups.load_run(session, tenant_id=tenant_id, run_id=run_id)
    steps: list[Step] = []
    for change in changes:
        if change.status != "planned":
            continue
        routine_id = _routine_id(change.place)
        try:
            async with sessions.begin() as session:
                current = await get_routine(session, routine_id, tenant_id=tenant_id)
                if current is None:
                    raise StoreError("the routine is gone")
                if current.trigger_message != change.before:
                    raise StoreError("it changed since the plan; scan again")
                if why := reword_blocked_by(current):
                    raise StoreError(why)
                moved = await _reword_routine(
                    session,
                    tenant,
                    routine_id,
                    frm=change.before,
                    to=change.after,
                    operator=operator,
                    carry=change.undo_facts.get("carry") is True,
                )
                await prompt_backups.mark(
                    session,
                    tenant_id=tenant_id,
                    run_id=run_id,
                    place=change.place,
                    status="written",
                    # Exactly which approvals moved, and to which revision: the undo moves
                    # back only these, and only while they are still there.
                    undo_facts={
                        **change.undo_facts,
                        "moved": [str(i) for i in moved],
                        "moved_to": routine_revision(
                            current.model_copy(update={"trigger_message": change.after}),
                            workspace=_workspace(tenant),
                        ),
                    },
                )
        except StoreError as exc:
            steps.append(Step(change.place, "skipped", str(exc)))
            continue
        steps.append(Step(change.place, "written", approvals=len(moved)))
    return steps


async def undo(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    run_id: uuid.UUID,
    *,
    operator: str,
    dry_run: bool = False,
) -> list[Step]:
    """Put back each written change of the run, last first, with the approvals it moved.
    A place someone changed since is left as they made it and marked `kept`. With
    `dry_run`, say what it would do and write nothing."""
    async with sessions() as session:
        tenant = await _tenant(session, tenant_id)
        changes = await prompt_backups.load_run(session, tenant_id=tenant_id, run_id=run_id)
    steps: list[Step] = []
    for change in reversed(changes):
        if change.status != "written":
            continue
        routine_id = _routine_id(change.place)
        moved = [uuid.UUID(i) for i in change.undo_facts.get("moved", [])]
        try:
            async with sessions.begin() as session:
                current = await get_routine(session, routine_id, tenant_id=tenant_id)
                if current is None or current.trigger_message != change.after:
                    why = "the routine is gone" if current is None else "someone changed it since"
                    if not dry_run:
                        await prompt_backups.mark(
                            session, tenant_id=tenant_id, run_id=run_id, place=change.place,
                            status="kept",
                        )  # fmt: skip
                    steps.append(Step(change.place, "kept", why))
                    continue
                if why := reword_blocked_by(current):
                    raise StoreError(why)
                # Only the approvals install moved, still at the revision it gave them; one
                # granted, withdrawn or replaced since is not this run's to move.
                at = routine_revision(current, workspace=_workspace(tenant))
                if change.undo_facts.get("moved_to") != at:
                    moved = []
                if dry_run:
                    still = await routine_approvals.live_at(
                        session, tenant_id=tenant_id, routine_id=routine_id, revision=at, ids=moved
                    )
                    steps.append(Step(change.place, "undone", approvals=len(still)))
                    continue
                back = await _reword_routine(
                    session,
                    tenant,
                    routine_id,
                    frm=change.after,
                    to=change.before,
                    operator=operator,
                    carry=bool(moved),
                    only=moved,
                )
                await prompt_backups.mark(
                    session, tenant_id=tenant_id, run_id=run_id, place=change.place, status="undone"
                )
        except StoreError as exc:
            steps.append(Step(change.place, "skipped", str(exc)))
            continue
        steps.append(Step(change.place, "undone", approvals=len(back)))
    return steps
