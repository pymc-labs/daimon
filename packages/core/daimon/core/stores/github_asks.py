"""Reviews and questions asked on GitHub, their money and the model runs they paid for.

The month's limit is kept here: `claim` takes one lock for the whole deployment, adds up
what the month spent and what running asks may still spend, and starts an ask only when its
own limit fits as well. An ask whose process died is charged all it had reserved, because
what it spent is unknown."""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Literal, cast

from daimon.core._models import GithubAsk, GithubAskRun
from pydantic import BaseModel, ConfigDict
from sqlalchemy import (
    ColumnElement,
    CursorResult,
    Text,
    case,
    func,
    literal,
    select,
    text,
    union_all,
    update,
)
from sqlalchemy import cast as cast_sql
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

LEASE = timedelta(minutes=3)
"""How long an ask stays its runner's without a heartbeat."""

type State = Literal[
    "queued",
    "running",
    "done",
    "stopped",
    "failed",
    "over_budget",
    "timed_out",
    "refused",
    "ignored",
]
type Step = Literal["review", "check", "answer"]
type Refusal = Literal["month_spent", "already_running"]
SpendBy = Literal["repo", "person", "model", "month", "ask"]


class GithubAskRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    comment_key: str
    installation_id: int
    repo_id: int
    repo_full_name: str
    pr_number: int
    asker_id: int
    asker_login: str
    kind: Literal["review", "question", "stop"]
    question: str
    comment_path: str
    reply_to: int | None
    state: State
    note: str | None
    head_sha: str | None
    ran_code: bool | None
    reserved_usd: Decimal
    cost_usd: Decimal
    status_comment_id: int | None
    result_url: str | None
    findings: list[dict[str, Any]] | None
    stop_requested: bool
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None


class RunCost(BaseModel):
    """One model run as its provider reported it."""

    model_config = ConfigDict(frozen=True)

    step: Step
    provider: str
    model: str
    native_id: str
    outcome: str
    input_tokens: int = 0
    cached_tokens: int = 0
    cache_write_tokens: int = 0
    output_tokens: int = 0
    cost_usd: Decimal = Decimal(0)
    seconds: float = 0.0


class SpendRow(BaseModel):
    model_config = ConfigDict(frozen=True)

    name: str
    asks: int
    cost_usd: Decimal


def month_start(now: datetime) -> datetime:
    return now.astimezone(UTC).replace(day=1, hour=0, minute=0, second=0, microsecond=0)


async def add(session: AsyncSession, *, tenant_id: uuid.UUID, values: dict[str, object]) -> bool:
    """Save an ask; False when its comment is already saved."""
    inserted = await session.execute(
        pg_insert(GithubAsk)
        .values(tenant_id=tenant_id, **values)
        .on_conflict_do_nothing(constraint="uq_github_asks_comment_key")
        .returning(GithubAsk.id)
    )
    return inserted.scalar_one_or_none() is not None


async def get(session: AsyncSession, ask_id: uuid.UUID) -> GithubAskRow | None:
    row = await session.get(GithubAsk, ask_id, populate_existing=True)
    return GithubAskRow.model_validate(row) if row is not None else None


async def queued(session: AsyncSession, *, limit: int) -> list[GithubAskRow]:
    """Waiting asks, oldest first; a stop goes before everything else."""
    rows = await session.scalars(
        select(GithubAsk)
        .where(GithubAsk.state == "queued")
        .order_by(case((GithubAsk.kind == "stop", 0), else_=1), GithubAsk.created_at)
        .limit(limit)
    )
    return [GithubAskRow.model_validate(row) for row in rows]


async def month_spent(session: AsyncSession, *, now: datetime) -> Decimal:
    """What this UTC month's asks spent, plus all that running ones may still spend."""
    start = month_start(now)
    counted = case((GithubAsk.state == "running", GithubAsk.reserved_usd), else_=GithubAsk.cost_usd)
    total = await session.scalar(
        select(func.coalesce(func.sum(counted), 0)).where(
            (GithubAsk.started_at >= start) | (GithubAsk.state == "running")
        )
    )
    return Decimal(total or 0)


async def claim(
    session: AsyncSession,
    ask_id: uuid.UUID,
    *,
    owner: uuid.UUID,
    now: datetime,
    max_usd: Decimal,
    monthly_usd: Decimal,
    max_running: int,
) -> GithubAskRow | Refusal | None:
    """Start a waiting ask and reserve its limit, or say why it is refused.

    None leaves it waiting: too many run now, or another process took it."""
    await session.execute(text("SELECT pg_advisory_xact_lock(hashtext('github_asks.claim'))"))
    ask = await session.get(GithubAsk, ask_id, populate_existing=True)
    if ask is None or ask.state != "queued":
        return None
    running = (await session.scalars(select(GithubAsk).where(GithubAsk.state == "running"))).all()
    if ask.kind == "review" and any(
        other.kind == "review" and other.repo_id == ask.repo_id and other.pr_number == ask.pr_number
        for other in running
    ):
        return "already_running"
    if await month_spent(session, now=now) + max_usd > monthly_usd:
        return "month_spent"
    if len(running) >= max_running:
        return None
    ask.state = "running"
    ask.reserved_usd = max_usd
    ask.started_at = now
    ask.lease_owner, ask.lease_expires_at = owner, now + LEASE
    await session.flush()
    return GithubAskRow.model_validate(ask)


async def heartbeat(
    session: AsyncSession, ask_id: uuid.UUID, *, owner: uuid.UUID, now: datetime
) -> bool | None:
    """Keep the lease. Whether a stop was asked, or None when the ask is no longer ours."""
    return (
        await session.execute(
            update(GithubAsk)
            .where(
                GithubAsk.id == ask_id,
                GithubAsk.state == "running",
                GithubAsk.lease_owner == owner,
            )
            .values(lease_expires_at=now + LEASE)
            .returning(GithubAsk.stop_requested)
        )
    ).scalar_one_or_none()


async def note(session: AsyncSession, ask_id: uuid.UUID, **values: object) -> None:
    """Save facts learned while an ask runs: its commit, its status comment, its findings."""
    await session.execute(update(GithubAsk).where(GithubAsk.id == ask_id).values(**values))


async def record_run(
    session: AsyncSession, ask_id: uuid.UUID, *, tenant_id: uuid.UUID, run: RunCost
) -> None:
    """Save one model run and add its cost to the ask, once per step."""
    added = await session.execute(
        pg_insert(GithubAskRun)
        .values(ask_id=ask_id, tenant_id=tenant_id, **run.model_dump())
        .on_conflict_do_nothing(constraint="uq_github_ask_runs_ask_step")
        .returning(GithubAskRun.id)
    )
    if added.scalar_one_or_none() is not None:
        await session.execute(
            update(GithubAsk)
            .where(GithubAsk.id == ask_id)
            .values(cost_usd=GithubAsk.cost_usd + run.cost_usd)
        )


async def charge_reserve(session: AsyncSession, ask_id: uuid.UUID) -> None:
    """Charge a running ask all it had reserved: what its last model run cost is unknown."""
    await session.execute(
        update(GithubAsk)
        .where(GithubAsk.id == ask_id, GithubAsk.state == "running")
        .values(cost_usd=func.greatest(GithubAsk.cost_usd, GithubAsk.reserved_usd))
    )


async def finish(
    session: AsyncSession,
    ask_id: uuid.UUID,
    *,
    state: State,
    now: datetime,
    note: str | None = None,
    result_url: str | None = None,
) -> bool:
    """End an ask that has not ended; False when it already had."""
    done = await session.execute(
        update(GithubAsk)
        .where(GithubAsk.id == ask_id, GithubAsk.state.in_(("queued", "running")))
        .values(
            state=state,
            note=note[:500] if note else None,
            result_url=result_url,
            finished_at=now,
            reserved_usd=0,
            lease_owner=None,
            lease_expires_at=None,
        )
    )
    return bool(cast(CursorResult[Any], done).rowcount)


async def take_lost(session: AsyncSession, *, now: datetime) -> list[GithubAskRow]:
    """End asks whose process went away, each charged all it had reserved."""
    rows = await session.scalars(
        update(GithubAsk)
        .where(GithubAsk.state == "running", GithubAsk.lease_expires_at < now)
        .values(
            state="failed",
            note="the process running it went away",
            cost_usd=func.greatest(GithubAsk.cost_usd, GithubAsk.reserved_usd),
            reserved_usd=0,
            finished_at=now,
            lease_owner=None,
            lease_expires_at=None,
        )
        .returning(GithubAsk)
    )
    return [GithubAskRow.model_validate(row) for row in rows]


async def request_stop(session: AsyncSession, *, repo_id: int, pr_number: int) -> int:
    """Ask every running or waiting ask on a pull request to stop."""
    result = await session.execute(
        update(GithubAsk)
        .where(
            GithubAsk.repo_id == repo_id,
            GithubAsk.pr_number == pr_number,
            GithubAsk.kind != "stop",
            GithubAsk.state.in_(("queued", "running")),
        )
        .values(stop_requested=True)
    )
    return cast(CursorResult[Any], result).rowcount


async def last_review(
    session: AsyncSession, *, repo_id: int, pr_number: int
) -> GithubAskRow | None:
    """The last finished review of a pull request, for what it found."""
    row = await session.scalar(
        select(GithubAsk)
        .where(
            GithubAsk.repo_id == repo_id,
            GithubAsk.pr_number == pr_number,
            GithubAsk.kind == "review",
            GithubAsk.state == "done",
        )
        .order_by(GithubAsk.created_at.desc())
        .limit(1)
    )
    return GithubAskRow.model_validate(row) if row is not None else None


async def spend(
    session: AsyncSession, *, tenant_id: uuid.UUID, by: SpendBy, since: datetime
) -> Sequence[SpendRow]:
    """What GitHub reviews and questions cost since a time, highest first (months in order)."""
    names: dict[SpendBy, ColumnElement[str]] = {
        "repo": GithubAsk.repo_full_name.expression,
        "person": GithubAsk.asker_login.expression,
        "month": func.to_char(func.timezone("UTC", GithubAsk.started_at), "YYYY-MM"),
        "ask": GithubAsk.repo_full_name
        + "#"
        + cast_sql(GithubAsk.pr_number, Text)
        + " "
        + GithubAsk.kind
        + " "
        + cast_sql(GithubAsk.id, Text),
    }
    counted = (GithubAsk.tenant_id == tenant_id, GithubAsk.started_at >= since)
    if by == "model":
        runs = select(GithubAskRun.model, GithubAsk.id, GithubAskRun.cost_usd).join(
            GithubAsk, GithubAskRun.ask_id == GithubAsk.id
        )
        # A lost run left no row: what its ask was charged beyond its other runs is unknown.
        recorded = (
            select(func.coalesce(func.sum(GithubAskRun.cost_usd), 0))
            .where(GithubAskRun.ask_id == GithubAsk.id)
            .scalar_subquery()
        )
        lost = select(
            literal("unknown (the run was lost)"), GithubAsk.id, GithubAsk.cost_usd - recorded
        ).where(GithubAsk.cost_usd > recorded)
        parts = union_all(runs.where(*counted), lost.where(*counted)).subquery()
        name, ask_id, cost = parts.c
        query = select(name, func.count(ask_id.distinct()), func.sum(cost))
    else:
        name, cost = names[by], GithubAsk.cost_usd
        query = select(name, func.count(), func.sum(cost)).where(*counted)
    rows = await session.execute(
        query.group_by(name).order_by(name if by == "month" else func.sum(cost).desc())
    )
    return [SpendRow(name=n, asks=c, cost_usd=t) for n, c, t in rows]
