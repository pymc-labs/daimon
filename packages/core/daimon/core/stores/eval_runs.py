"""Store for running eval items: the queue the workers claim from, item results and caps."""

from __future__ import annotations

import uuid
from collections.abc import Iterable
from datetime import datetime
from decimal import Decimal
from typing import Any, cast

from daimon.core._models import EvalRun, EvalRunItem
from daimon.core.stores.evals import Document, ItemRow
from sqlalchemy import ColumnElement, CursorResult, func, literal, select, update
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession

#: Run statuses whose items the workers may start.
OPEN_RUNS = ("approved", "running")
MAX_ATTEMPTS = 2
"""An item is tried at most twice: once more after its worker was lost."""
ITEM_SESSIONS = "daimon.sessions"
"""The sessions an item's turns ran in (`ext`), whose usage its workspace is billed for."""


def _merged(fields: Document) -> ColumnElement[Document]:
    """The item document with `fields` set, in SQL."""
    return EvalRunItem.document.op("||")(literal(fields, JSONB))


async def set_cap(session: AsyncSession, *, run_id: uuid.UUID, cap_usd: float | None) -> None:
    await session.execute(
        update(EvalRun)
        .where(EvalRun.id == run_id)
        .values(cap_usd=None if cap_usd is None else Decimal(str(cap_usd)))
    )


async def cap_of(session: AsyncSession, *, run_id: uuid.UUID) -> float | None:
    cap = await session.scalar(select(EvalRun.cap_usd).where(EvalRun.id == run_id))
    return None if cap is None else float(cap)


async def prior_item_costs(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    arm_id: str,
    config_hash: str,
    case_keys: Iterable[str],
) -> list[float]:
    """What finished items of earlier local runs of this arm config cost on these cases."""
    cost = EvalRunItem.document["usage"]["cost_usd"].astext
    rows = await session.scalars(
        select(cost)
        .join(EvalRun, EvalRun.id == EvalRunItem.run_id)
        .where(
            EvalRunItem.tenant_id == tenant_id,
            EvalRun.origin == "local",
            EvalRunItem.arm_key == arm_id,
            EvalRunItem.status == "done",
            EvalRunItem.case_key.in_(list(case_keys)),
            EvalRun.document["arms"].contains([{"id": arm_id, "config_hash": config_hash}]),
            cost.is_not(None),
        )
    )
    return [float(c) for c in rows]


async def fail_lost_items(
    session: AsyncSession, *, stale_before: datetime
) -> list[tuple[uuid.UUID, uuid.UUID]]:
    """End in error the running items whose worker went quiet before `stale_before` with no
    try left; their run and item ids, so their holds are released and their runs ended."""
    lost = (EvalRunItem.status == "running") & (EvalRunItem.claimed_at < stale_before)
    rows = await session.execute(
        update(EvalRunItem)
        .where(lost, EvalRunItem.attempts >= MAX_ATTEMPTS)
        .values(
            status="error",
            document=_merged(
                {"status": "error", "error": {"kind": "other", "message": "worker lost"}}
            ),
        )
        .returning(EvalRunItem.run_id, EvalRunItem.id)
    )
    return [(run_id, item_id) for run_id, item_id in rows.tuples()]


async def claim_item(
    session: AsyncSession, *, now: datetime, stale_before: datetime
) -> ItemRow | None:
    """Claim one item to run, skipping rows other workers hold: a pending item of an open
    local run, or a running one whose worker went quiet before `stale_before` and has a try
    left (`fail_lost_items` ends the others first)."""
    lost = (EvalRunItem.status == "running") & (EvalRunItem.claimed_at < stale_before)
    row = await session.scalar(
        select(EvalRunItem)
        .join(EvalRun, EvalRun.id == EvalRunItem.run_id)
        .where(
            EvalRun.origin == "local",
            EvalRun.status.in_(OPEN_RUNS),
            (EvalRunItem.status == "pending") | (lost & (EvalRunItem.attempts < MAX_ATTEMPTS)),
        )
        .order_by(EvalRunItem.created_at, EvalRunItem.key)
        .limit(1)
        .with_for_update(of=EvalRunItem, skip_locked=True)
    )
    if row is None:
        return None
    row.status = "running"
    row.attempts += 1
    row.claimed_at = now
    row.document = {**row.document, "status": "running"}
    await session.flush()
    return ItemRow.model_validate(row)


async def heartbeat(
    session: AsyncSession, *, item_id: uuid.UUID, attempt: int, now: datetime
) -> bool:
    """Keep an item's claim fresh; False when another worker has taken it over."""
    done = await session.execute(
        update(EvalRunItem)
        .where(EvalRunItem.id == item_id, EvalRunItem.attempts == attempt,
               EvalRunItem.status == "running")
        .values(claimed_at=now)
    )  # fmt: skip
    return cast(CursorResult[Any], done).rowcount > 0


async def save_item(
    session: AsyncSession,
    *,
    item_id: uuid.UUID,
    document: Document,
    blob_shas: Iterable[str] = (),
    attempt: int | None = None,
) -> bool:
    """An item's result; its status column follows the document. With `attempt`, only while
    that try still holds the item: False when another worker has taken it over."""
    kept = await session.scalar(
        select(EvalRunItem.document["ext"][ITEM_SESSIONS]).where(EvalRunItem.id == item_id)
    )
    ext: Document = document.get("ext") or {}  # pyright: ignore[reportAssignmentType]
    if kept is not None and ITEM_SESSIONS not in ext:
        # Results are built from the claimed document: sessions added since are kept.
        document = {**document, "ext": {**ext, ITEM_SESSIONS: kept}}
    query = update(EvalRunItem).where(EvalRunItem.id == item_id)
    if attempt is not None:
        query = query.where(EvalRunItem.attempts == attempt, EvalRunItem.status == "running")
    done = await session.execute(
        query.values(document=document, status=str(document["status"]),
                     blob_shas=sorted(set(blob_shas)))
    )  # fmt: skip
    return cast(CursorResult[Any], done).rowcount > 0


async def add_item_session(session: AsyncSession, *, item_id: uuid.UUID, session_id: str) -> None:
    """Keep a session the item's turns run in (`ITEM_SESSIONS`)."""
    document = await session.scalar(
        select(EvalRunItem.document).where(EvalRunItem.id == item_id).with_for_update()
    )
    if document is None:
        return
    ext: Document = document.get("ext") or {}
    held: list[str] = ext.get(ITEM_SESSIONS) or []  # pyright: ignore[reportAssignmentType]
    if session_id not in held:
        ext = {**ext, ITEM_SESSIONS: [*held, session_id]}
        await session.execute(
            update(EvalRunItem).where(EvalRunItem.id == item_id).values(
                document={**document, "ext": ext})
        )  # fmt: skip


async def lock_item(session: AsyncSession, *, item_id: uuid.UUID) -> None:
    await session.execute(select(EvalRunItem.id).where(EvalRunItem.id == item_id).with_for_update())


async def get_item(session: AsyncSession, *, item_id: uuid.UUID) -> ItemRow | None:
    row = await session.get(EvalRunItem, item_id)
    return None if row is None else ItemRow.model_validate(row)


async def close_items(
    session: AsyncSession, *, run_id: uuid.UUID, status: str, error: Document
) -> None:
    """End every pending item of a run with `status` and `error`."""
    await session.execute(
        update(EvalRunItem)
        .where(EvalRunItem.run_id == run_id, EvalRunItem.status == "pending")
        .values(
            status=status,
            document=_merged({"status": status, "error": error}),
        )
    )


async def status_counts(session: AsyncSession, *, run_id: uuid.UUID) -> dict[str, int]:
    rows = await session.execute(
        select(EvalRunItem.status, func.count())
        .where(EvalRunItem.run_id == run_id)
        .group_by(EvalRunItem.status)
    )
    return {status: count for status, count in rows.tuples()}


async def item_status(session: AsyncSession, *, item_id: uuid.UUID) -> str | None:
    return await session.scalar(select(EvalRunItem.status).where(EvalRunItem.id == item_id))
