"""Store for the rewording step's backups: each place it changes, before and after.

The cutover's rewording step changes text that names a tool the switch renames: routine
prompts, agent instructions, memory notes. Before its first write it records every change
of the run here as `planned`; after each write it marks that change `written`. Run again
after a stop, it carries on from the record; its undo reads only the record, last change
first, and marks each change `undone`, or `kept` when a person has edited the place since.

A change of one person's text names them (`owner_account_id`) and goes with their account.
`delete_run` drops a run once it is no longer to be undone.

Every function runs in the caller's session and transaction.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Final, Literal, cast

from daimon.core._models import PromptRewriteBackup
from sqlalchemy import CursorResult, delete, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

TABLES: Final[tuple[str, ...]] = ("prompt_rewrite_backups",)
"""The modelled tables erasure covers here, for the privacy guard (`test_privacy`)."""

Status = Literal["planned", "written", "undone", "kept"]


@dataclass(frozen=True)
class Rewrite:
    """One place's change: where (the step's own name for the place), its text before and
    after, what undoing it needs, whose text it is, and how far it got."""

    place: str
    before: str
    after: str
    owner_account_id: uuid.UUID | None = None
    undo_facts: Mapping[str, Any] = field(default_factory=dict[str, Any])
    status: Status = "planned"


def _of(row: PromptRewriteBackup) -> Rewrite:
    return Rewrite(
        row.place,
        row.before_text,
        row.after_text,
        row.owner_account_id,
        row.undo_facts,
        cast(Status, row.status),
    )


async def record_run(
    session: AsyncSession, *, tenant_id: uuid.UUID, run_id: uuid.UUID, rewrites: Sequence[Rewrite]
) -> int:
    """Record a run's changes in order; how many were new. Recording the same run again
    adds nothing and leaves each change's progress as it is."""
    if not rewrites:
        return 0
    rows = [
        {
            "tenant_id": tenant_id,
            "run_id": run_id,
            "position": position,
            "place": r.place,
            "before_text": r.before,
            "after_text": r.after,
            "undo_facts": dict(r.undo_facts),
            "status": r.status,
            "owner_account_id": r.owner_account_id,
            # The moment itself, not the transaction's start: `latest_run` orders by it.
            "made_at": func.clock_timestamp(),
        }
        for position, r in enumerate(rewrites)
    ]
    done = await session.execute(insert(PromptRewriteBackup).values(rows).on_conflict_do_nothing())
    return cast(CursorResult[Any], done).rowcount


async def mark(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    run_id: uuid.UUID,
    place: str,
    status: Status,
    undo_facts: Mapping[str, Any] | None = None,
) -> bool:
    """Set how far one change got, and what undoing it needs when given. False: the run
    has no such place (erased with its owner, or never recorded)."""
    values: dict[str, Any] = {"status": status, "updated_at": func.now()}
    if undo_facts is not None:
        values["undo_facts"] = dict(undo_facts)
    done = await session.execute(
        update(PromptRewriteBackup)
        .where(
            PromptRewriteBackup.tenant_id == tenant_id,
            PromptRewriteBackup.run_id == run_id,
            PromptRewriteBackup.place == place,
        )
        .values(values)
    )
    return cast(CursorResult[Any], done).rowcount == 1


async def load_run(
    session: AsyncSession, *, tenant_id: uuid.UUID, run_id: uuid.UUID
) -> list[Rewrite]:
    """The run's changes, in the order they were recorded."""
    rows = await session.scalars(
        select(PromptRewriteBackup)
        .where(PromptRewriteBackup.tenant_id == tenant_id, PromptRewriteBackup.run_id == run_id)
        .order_by(PromptRewriteBackup.position)
    )
    return [_of(row) for row in rows]


async def written_at(session: AsyncSession, *, tenant_id: uuid.UUID, place: str) -> list[Rewrite]:
    """Every change of one place that is written and not undone, in any run, newest first:
    how its text came to be what it is."""
    rows = await session.scalars(
        select(PromptRewriteBackup)
        .where(
            PromptRewriteBackup.tenant_id == tenant_id,
            PromptRewriteBackup.place == place,
            PromptRewriteBackup.status == "written",
        )
        .order_by(PromptRewriteBackup.updated_at.desc(), PromptRewriteBackup.made_at.desc())
    )
    return [_of(row) for row in rows]


async def latest_run(session: AsyncSession, *, tenant_id: uuid.UUID) -> uuid.UUID | None:
    """The workspace's most recently recorded run."""
    return await session.scalar(
        select(PromptRewriteBackup.run_id)
        .where(PromptRewriteBackup.tenant_id == tenant_id)
        .order_by(PromptRewriteBackup.made_at.desc())
        .limit(1)
    )


async def delete_run(session: AsyncSession, *, tenant_id: uuid.UUID, run_id: uuid.UUID) -> int:
    """Drop a run's backups; how many changes went."""
    done = await session.execute(
        delete(PromptRewriteBackup).where(
            PromptRewriteBackup.tenant_id == tenant_id, PromptRewriteBackup.run_id == run_id
        )
    )
    return cast(CursorResult[Any], done).rowcount


# ---- Erasure ----------------------------------------------------------------------------------


async def count_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """How many backed-up changes hold the account's own text."""
    return (
        await session.scalar(
            select(func.count())
            .select_from(PromptRewriteBackup)
            .where(PromptRewriteBackup.owner_account_id == account_id)
        )
    ) or 0


async def erase_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """Remove every backed-up change of the account's own text (the account row would
    cascade them too); how many went. Undo then leaves those places as they are."""
    done = await session.execute(
        delete(PromptRewriteBackup).where(PromptRewriteBackup.owner_account_id == account_id)
    )
    return cast(CursorResult[Any], done).rowcount
