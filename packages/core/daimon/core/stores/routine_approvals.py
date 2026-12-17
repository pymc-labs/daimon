"""Store for a routine's approvals to make a confirmed write.

A routine runs with nobody present, so a write that waits for a person's press needs an
admin's approval for that routine first (`daimon.core.routine_approval`). An approval names
one routine, one tool and the routine's revision (`daimon.core.mcp_identity.routine_revision`):
a new prompt, agent, owner or destination gives the routine a new revision, and the old
approval no longer matches.
A routine holds at most one live approval per tool (a partial unique index); approving it
again marks the earlier one removed.

A fire's tool call asks `fire_approval` (`daimon.core.routine_approval`), one decision under
the routine's row lock; the rewording step moves approvals to a reworded routine's revision
(`move_revision`); the cutover's importer copies the source system's approvals (`approve`
with `imported_from`, safe to run again). Imports and rewording have no callers yet; the
privacy preview and erasure already count and clear the table (`daimon.core.erasure`).

Every change to a routine's approvals first locks the routine's row, so two changes to one
routine run one after the other. Every function runs in the caller's session and transaction.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Collection
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final, cast

from daimon.core._models import Routine, RoutineToolApproval
from daimon.core.errors import StoreError
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.lead_intake import fire_revision
from sqlalchemy import ColumnElement, CursorResult, func, insert, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

TABLES: Final[tuple[str, ...]] = ("routine_tool_approvals",)
"""The modelled tables erasure covers here, for the privacy guard (`test_privacy`)."""


@dataclass(frozen=True)
class RoutineApproval:
    """One approval. `approved_by_account_id` is None when the approver was erased or the
    import found no Daimon account for them; such an approval no longer counts."""

    id: uuid.UUID
    routine_id: uuid.UUID
    tool: str
    routine_revision: str
    approved_by_account_id: uuid.UUID | None
    approved_at: datetime
    vendor_account: str | None
    imported_from: str | None


def _of(row: RoutineToolApproval) -> RoutineApproval:
    return RoutineApproval(
        row.id,
        row.routine_id,
        row.tool,
        row.routine_revision,
        row.approved_by_account_id,
        row.approved_at,
        row.vendor_account,
        row.imported_from,
    )


def _live(tenant_id: uuid.UUID, routine_id: uuid.UUID) -> list[Any]:
    return [
        RoutineToolApproval.tenant_id == tenant_id,
        RoutineToolApproval.routine_id == routine_id,
        RoutineToolApproval.removed_at.is_(None),
    ]


async def live_approval(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    routine_id: uuid.UUID,
    tool: str,
    routine_revision: str,
) -> RoutineApproval | None:
    """The approval for this routine to use `tool` at `routine_revision`; None: not approved.

    An approval counts only while it names who gave it: once its approver is erased, or
    when an import found no Daimon account for them, the routine asks an admin again."""
    row = await session.scalar(
        select(RoutineToolApproval).where(
            *_live(tenant_id, routine_id),
            RoutineToolApproval.tool == tool,
            RoutineToolApproval.routine_revision == routine_revision,
            RoutineToolApproval.approved_by_account_id.is_not(None),
        )
    )
    return _of(row) if row is not None else None


async def fire_approval(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    routine_id: uuid.UUID,
    execution_id: uuid.UUID,
    tool: str,
    revision_of: Callable[[RoutineRow], str],
) -> RoutineApproval | None:
    """The approval a live fire of the routine may use for `tool`; None: not approved.

    One decision under the routine's row lock (FOR SHARE, held to the end of the caller's
    transaction): the fire's grant names the revision it started under, the routine is still
    enabled at that revision (`revision_of` the locked row), and an approval names that
    revision and who gave it. An edit, an approval or a withdrawal of this routine waits for
    the decision, so none lands between its reads."""
    orm = await session.scalar(
        select(Routine)
        .where(Routine.id == routine_id, Routine.tenant_id == tenant_id)
        .with_for_update(read=True)
        .execution_options(populate_existing=True)
    )
    if orm is None or not orm.enabled:
        return None
    started = await fire_revision(
        session, tenant_id, routine_id, execution_id, now=datetime.now(UTC)
    )
    if started is None or revision_of(RoutineRow.model_validate(orm)) != started:
        return None
    return await live_approval(
        session, tenant_id=tenant_id, routine_id=routine_id, tool=tool, routine_revision=started
    )


async def _lock_routine(session: AsyncSession, tenant_id: uuid.UUID, routine_id: uuid.UUID) -> None:
    """Hold the routine's row until the transaction ends (FOR NO KEY UPDATE: a concurrent
    change to its approvals waits; a write that only references the routine does not)."""
    found = await session.scalar(
        select(Routine.id)
        .where(Routine.id == routine_id, Routine.tenant_id == tenant_id)
        .with_for_update(key_share=True)
    )
    if found is None:
        raise StoreError(f"{routine_id}: no routine with this id in this workspace.")


async def _add(session: AsyncSession, values: dict[str, Any]) -> RoutineToolApproval:
    made = await session.scalar(
        insert(RoutineToolApproval).values(values).returning(RoutineToolApproval)
    )
    assert made is not None
    return made


async def approve(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    routine_id: uuid.UUID,
    tool: str,
    routine_revision: str,
    approved_by_account_id: uuid.UUID | None,
    imported_from: str | None = None,
    approved_at: datetime | None = None,
) -> RoutineApproval | None:
    """Approve the routine to use `tool` at `routine_revision`; the new approval, or None
    when nothing new counts: it was already approved at that revision, or that import ran.

    - An earlier live approval of `tool` (another revision, or this one with no approver
      left) is marked removed by the same person, then the new one is added.
    - An import (`imported_from`, the source system's id) runs once: its receipt stays on
      the row even after the approval is withdrawn. An import that meets a live approval at
      the same revision is recorded on that approval (or, if that one already holds a
      receipt, on a row marked removed at once), so a later withdrawal is not undone by
      running the import again. An import never replaces an approval: one that meets a live
      approval at another revision leaves it, and its receipt goes on a row marked removed.
    """
    await _lock_routine(session, tenant_id, routine_id)
    if imported_from is not None and await session.scalar(
        select(RoutineToolApproval.id).where(
            RoutineToolApproval.tenant_id == tenant_id,
            RoutineToolApproval.imported_from == imported_from,
        )
    ):
        return None
    live = await session.scalar(
        select(RoutineToolApproval).where(
            *_live(tenant_id, routine_id), RoutineToolApproval.tool == tool
        )
    )
    row: dict[str, Any] = {
        "tenant_id": tenant_id,
        "routine_id": routine_id,
        "tool": tool,
        "routine_revision": routine_revision,
        "approved_by_account_id": approved_by_account_id,
        "approved_at": approved_at or func.now(),
        "imported_from": imported_from,
    }
    if live is not None and imported_from is not None:
        # An import never replaces an approval: an approval already here is the newer fact.
        if live.routine_revision == routine_revision and live.imported_from is None:
            live.imported_from = imported_from
        else:
            await _add(session, {**row, "removed_at": func.now()})
        await session.flush()
        return None
    if (
        live is not None
        and live.routine_revision == routine_revision
        and live.approved_by_account_id is not None
    ):
        return None
    if live is not None:
        live.removed_at = func.now()
        live.removed_by_account_id = approved_by_account_id
        # The earlier row leaves the live index before the new one enters it.
        await session.flush()
    return _of(await _add(session, row))


async def remove(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    routine_id: uuid.UUID,
    tool: str | None = None,
    removed_by_account_id: uuid.UUID | None,
) -> int:
    """Withdraw the routine's live approvals, of `tool` or of every tool; how many."""
    await _lock_routine(session, tenant_id, routine_id)
    where = _live(tenant_id, routine_id)
    if tool is not None:
        where.append(RoutineToolApproval.tool == tool)
    done = await session.execute(
        update(RoutineToolApproval)
        .where(*where)
        .values(removed_at=func.now(), removed_by_account_id=removed_by_account_id)
    )
    return cast(CursorResult[Any], done).rowcount


async def move_revision(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    routine_id: uuid.UUID,
    old_revision: str,
    new_revision: str,
    ids: Collection[uuid.UUID] | None = None,
) -> list[uuid.UUID]:
    """Carry the routine's live approvals at `old_revision` to `new_revision` (the rewording
    step's own change of its prompt); the ids of those moved, each keeping its approver and
    vendor account. With `ids`, only those of them still live at `old_revision` move (that
    change's undo). One live approval per tool means none waits at `new_revision` already."""
    await _lock_routine(session, tenant_id, routine_id)
    where = [*_live(tenant_id, routine_id), RoutineToolApproval.routine_revision == old_revision]
    if ids is not None:
        where.append(RoutineToolApproval.id.in_(list(ids)))
    moved = await session.scalars(
        update(RoutineToolApproval)
        .where(*where)
        .values(routine_revision=new_revision)
        .returning(RoutineToolApproval.id)
    )
    return sorted(moved)


async def live_at(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    routine_id: uuid.UUID,
    revision: str,
    ids: Collection[uuid.UUID],
) -> list[uuid.UUID]:
    """Which of `ids` are live approvals of the routine at `revision`: what `move_revision`
    with these `ids` would move."""
    found = await session.scalars(
        select(RoutineToolApproval.id).where(
            *_live(tenant_id, routine_id),
            RoutineToolApproval.routine_revision == revision,
            RoutineToolApproval.id.in_(list(ids)),
        )
    )
    return sorted(found)


async def pin_vendor_account(
    session: AsyncSession, *, tenant_id: uuid.UUID, approval_id: uuid.UUID, vendor_account: str
) -> bool:
    """Pin the approval to the vendor account its first write acts as. True when the
    approval acts as `vendor_account` (pinned now or before), False when it is pinned to
    another one or is no longer live."""
    pinned = await session.scalar(
        update(RoutineToolApproval)
        .where(
            RoutineToolApproval.tenant_id == tenant_id,
            RoutineToolApproval.id == approval_id,
            RoutineToolApproval.removed_at.is_(None),
        )
        .values(vendor_account=func.coalesce(RoutineToolApproval.vendor_account, vendor_account))
        .returning(RoutineToolApproval.vendor_account)
    )
    return pinned == vendor_account


# ---- Erasure ----------------------------------------------------------------------------------
# An approval is the workspace's record of its routine; erasure keeps it and removes the
# person from it, after which it no longer counts (`live_approval`). The routine's own
# deletion removes its approvals (routine_id ON DELETE CASCADE).


def _named(account_id: uuid.UUID) -> ColumnElement[bool]:
    return or_(
        RoutineToolApproval.approved_by_account_id == account_id,
        RoutineToolApproval.removed_by_account_id == account_id,
    )


async def count_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """How many approvals name the account as who approved or withdrew them."""
    return (
        await session.scalar(
            select(func.count()).select_from(RoutineToolApproval).where(_named(account_id))
        )
    ) or 0


async def erase_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """Remove the account from every approval it gave or withdrew; how many changed."""
    approved = RoutineToolApproval.approved_by_account_id
    removed = RoutineToolApproval.removed_by_account_id
    done = await session.execute(
        update(RoutineToolApproval)
        .where(_named(account_id))
        .values(
            approved_by_account_id=func.nullif(approved, account_id),
            removed_by_account_id=func.nullif(removed, account_id),
        )
    )
    return cast(CursorResult[Any], done).rowcount
