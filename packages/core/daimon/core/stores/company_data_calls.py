"""One row for each call to a company-data server: who, which tool, where, how it ended.

Rows hold ids, fixed words and times. Nothing here takes arguments, answers or names, so a
caller cannot store them by mistake. Deleting an account clears its id from its rows
(ON DELETE SET NULL); the rows go with the workspace or after the retention window.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Final, Literal, cast

from daimon.core._models import Account, CompanyDataCall, CompanyDataChange, Tenant
from sqlalchemy import (
    ARRAY,
    ColumnElement,
    Integer,
    and_,
    case,
    column,
    delete,
    exists,
    extract,
    func,
    literal,
    literal_column,
    null,
    or_,
    select,
)
from sqlalchemy import cast as cast_as
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute

type Outcome = Literal["answered", "tool_error", "refused", "failed", "unknown"]
"""`tool_error`: the server answered with an error. `refused`: Daimon said no. `failed`: Daimon or
the connection broke and nothing was changed. `unknown`: a change may have happened."""
type Place = Literal["room", "private", "app"]
type Entry = Literal["chat", "routine", "workflow", "coding_tool"]

PRUNE_BATCH: Final = 5000
_SETTLE_WITHIN: Final = timedelta(minutes=10)
"""Longer than a confirmed change can still be sent and settled."""
_COUNT_WITHIN: Final = timedelta(days=2)
"""How far back a sweep looks. Never further than calls are kept."""


@dataclass(frozen=True, slots=True)
class Call:
    """A finished call, ready to store."""

    id: uuid.UUID
    at: datetime
    tenant_id: uuid.UUID
    account_id: uuid.UUID | None
    agent_id: uuid.UUID | None
    server: str
    tool: str
    place: Place | None
    entry: Entry
    routine_id: uuid.UUID | None
    platform: str
    outcome: Outcome
    reason: str | None
    sitting_id: uuid.UUID | None
    ms: int | None
    server_ms: int | None


_NAMES: Final = tuple(Call.__slots__)


async def add_calls(session: AsyncSession, calls: Sequence[Call]) -> None:
    """Store calls in one statement. Repeating it stores nothing twice. A call of a workspace that
    is gone is left out, and one of a person who is gone keeps no account."""
    table = CompanyDataCall.__table__
    columns = [column(name, table.c[name].type) for name in _NAMES]
    given = (
        func.unnest(
            *(
                literal([getattr(call, name) for call in calls], ARRAY(table.c[name].type))
                for name in _NAMES
            )
        )
        .table_valued(*columns, name="given")
        .render_derived()
    )
    values = {name: given.c[name] for name in _NAMES} | {"account_id": Account.id}
    await session.execute(
        insert(CompanyDataCall)
        .from_select(
            list(values),
            select(*values.values())
            .select_from(given)
            .join(Tenant, Tenant.id == given.c.tenant_id)
            .outerjoin(Account, Account.id == given.c.account_id),
        )
        .on_conflict_do_nothing(index_elements=[CompanyDataCall.id])
    )


async def add_confirmed_changes(session: AsyncSession, *, keep_days: int) -> None:
    """Count each change a person confirmed in their own app, once, from its stored row.

    The stored row outlives a process that stops while sending, so no confirmed change is
    missed. The change's id is the call's id. A change older than `keep_days` is left out, or a
    row that retention removed would come back; 0 keeps calls forever.
    """
    within = min(_COUNT_WITHIN, timedelta(days=keep_days)) if keep_days else _COUNT_WITHIN
    change = CompanyDataChange
    settled = change.status != "claimed"
    outcome = case(
        (change.status.in_(("changed", "unchanged")), "answered"),
        (change.status.in_(("needs_input", "partial", "refused")), "tool_error"),
        (change.status == "not_sent", "failed"),
        (and_(change.status == "claimed", change.dispatch_started_at.is_(None)), "failed"),
        else_="unknown",
    )
    reason = case(
        (change.status == "changed", None),
        (and_(change.status == "claimed", change.dispatch_started_at.is_(None)), "not_sent"),
        (change.status == "claimed", "unknown"),
        else_=change.status,
    )

    def ms(start: InstrumentedAttribute[datetime | None]) -> ColumnElement[int | None]:
        took = cast_as(extract("epoch", change.finished_at - start) * 1000, Integer)
        return case((settled, took), else_=null())

    values: dict[str, ColumnElement[Any] | InstrumentedAttribute[Any]] = {
        "id": change.id,
        "at": change.claimed_at,
        "tenant_id": change.tenant_id,
        "account_id": change.account_id,
        "agent_id": change.agent_id,
        "server": change.server,
        "tool": change.tool,
        "place": literal("app"),
        "entry": literal("coding_tool"),
        "platform": Tenant.platform,
        "outcome": outcome,
        "reason": reason,
        "ms": ms(change.claimed_at),
        "server_ms": ms(change.dispatch_started_at),
    }
    await session.execute(
        insert(CompanyDataCall)
        .from_select(
            list(values),
            select(*values.values())
            .join(Tenant, Tenant.id == change.tenant_id)
            .where(
                change.claimed_at > func.clock_timestamp() - within,
                change.kind != "file",
                or_(settled, change.claimed_at < func.clock_timestamp() - _SETTLE_WITHIN),
                ~exists().where(CompanyDataCall.id == change.id),
            ),
        )
        .on_conflict_do_nothing(index_elements=[CompanyDataCall.id])
    )


async def prune_calls(session: AsyncSession, *, before: datetime, limit: int = PRUNE_BATCH) -> int:
    """Delete up to `limit` calls made before `before`; the caller commits. By row address, so it
    needs no index on the time: old rows lie at the front of the table."""
    if before.tzinfo is None:
        raise ValueError("the cutoff needs a time zone")
    address: ColumnElement[str] = literal_column("ctid")
    old = (
        select(address).select_from(CompanyDataCall).where(CompanyDataCall.at < before).limit(limit)
    )
    gone = delete(CompanyDataCall).where(address == func.any(func.array(old.scalar_subquery())))
    result = await session.execute(gone.execution_options(synchronize_session=False))
    return cast(CursorResult[Any], result).rowcount
