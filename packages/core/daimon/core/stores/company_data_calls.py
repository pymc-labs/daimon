"""One row for each call to a company-data server: who, which tool, where, how it ended.

Rows hold ids, fixed words and times. Nothing here takes arguments, answers or names, so a
caller cannot store them by mistake. Deleting an account clears its id from its rows
(ON DELETE SET NULL); the rows go with the workspace or after the retention window.
"""

from __future__ import annotations

import uuid
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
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
from sqlalchemy.dialects.postgresql import array, insert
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


TOOL_USAGE_MAX_DAYS: Final = 90
TOOL_USAGE_MAX_TOOLS: Final = 200
_TOOL_USAGE_NOTE: Final = "Calls made while the database was unavailable may be missing."


@dataclass(frozen=True, slots=True)
class ToolUsageLine:
    tool: str
    calls: int
    people: int
    former_member_calls: int
    by_place: dict[str, int]
    by_entry: dict[str, int]
    outcomes: list[tuple[str, str | None, int]]
    p50_ms: float | None
    p95_ms: float | None
    server_p50_ms: float | None
    server_p95_ms: float | None


@dataclass(frozen=True, slots=True)
class ToolUsage:
    days: int
    tools: list[ToolUsageLine]
    total_tools: int
    note: str


async def tool_usage(
    session: AsyncSession, *, tenant_id: uuid.UUID, days: int, limit: int
) -> ToolUsage:
    """Report a workspace's tool calls of the last `days` days. Give it a session that reads one
    snapshot (`read_only_snapshot`), or a call stored between the two queries is in only one."""
    since = datetime.now(UTC) - timedelta(days=days)
    call = CompanyDataCall
    window = (call.tenant_id == tenant_id, call.at >= since)
    calls = func.count()
    fractions = array([0.5, 0.95])
    totals = (
        await session.execute(
            select(
                call.tool,
                calls,
                func.count(call.account_id.distinct()),
                calls.filter(call.account_id.is_(None)),
                func.percentile_cont(fractions).within_group(call.ms),
                func.percentile_cont(fractions).within_group(call.server_ms),
                func.count().over(),
            )
            .where(*window)
            .group_by(call.tool)
            .order_by(calls.desc(), call.tool)
            .limit(limit)
        )
    ).all()
    if not totals:
        return ToolUsage(days, [], 0, _TOOL_USAGE_NOTE)

    details = await session.execute(
        select(call.tool, call.place, call.entry, call.outcome, call.reason, calls)
        .where(*window, call.tool.in_([row[0] for row in totals]))
        .group_by(call.tool, call.place, call.entry, call.outcome, call.reason)
        .order_by(call.outcome, call.reason)
    )
    places: dict[str, Counter[str]] = {row[0]: Counter() for row in totals}
    entries: dict[str, Counter[str]] = {row[0]: Counter() for row in totals}
    outcomes: dict[str, Counter[tuple[str, str | None]]] = {row[0]: Counter() for row in totals}
    for tool, place, entry, outcome, reason, count in details:
        places[tool][place or "unknown"] += count
        entries[tool][entry] += count
        outcomes[tool][outcome, reason] += count

    lines: list[ToolUsageLine] = []
    for tool, count, people, former, latencies, server_latencies, _ in totals:
        p50, p95 = latencies if latencies is not None else (None, None)
        server_p50, server_p95 = server_latencies if server_latencies is not None else (None, None)
        lines.append(
            ToolUsageLine(
                tool=tool,
                calls=count,
                people=people,
                former_member_calls=former,
                by_place=dict(places[tool]),
                by_entry=dict(entries[tool]),
                outcomes=[(outcome, reason, n) for (outcome, reason), n in outcomes[tool].items()],
                p50_ms=p50,
                p95_ms=p95,
                server_p50_ms=server_p50,
                server_p95_ms=server_p95,
            )
        )
    return ToolUsage(days, lines, totals[0][-1], _TOOL_USAGE_NOTE)
