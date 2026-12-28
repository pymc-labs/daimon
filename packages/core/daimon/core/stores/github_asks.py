"""Reviews and questions asked on GitHub, their money and the model runs they paid for.

The month's limit is kept here: `claim` takes one lock for the whole deployment, adds up
what the month spent and what running asks may still spend, and starts an ask only when its
own limit fits as well. Settlement writes the ask and workspace debit in one transaction.
Provider runs and saved publication payloads survive process restarts."""

from __future__ import annotations

import json
import uuid
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Literal, cast

from daimon.core._models import GithubAsk, GithubAskRun, TenantLedger
from daimon.core.pricing import UsageTokens
from daimon.core.stores import tenant_ledger, usage_events
from daimon.core.stores.tenants import live_tenant_ids
from pydantic import BaseModel, ConfigDict, JsonValue
from sqlalchemy import (
    ColumnElement,
    CursorResult,
    Text,
    case,
    func,
    literal,
    or_,
    select,
    text,
    union_all,
    update,
)
from sqlalchemy import cast as cast_sql
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

LEASE = timedelta(minutes=3)
"""How long an ask stays its runner's without a heartbeat."""


class LostLease(RuntimeError):
    """The caller no longer owns the ask it tried to change."""


def _owned_change(result: CursorResult[Any]) -> bool:
    if not result.rowcount:
        raise LostLease("github ask lease lost")
    return True


type State = Literal[
    "queued",
    "running",
    "delivering",
    "done",
    "stopped",
    "failed",
    "over_budget",
    "timed_out",
    "refused",
    "ignored",
]
type Step = Literal["review", "answer"]
type Refusal = Literal["month_spent", "already_running", "stopped"]
SpendBy = Literal["repo", "person", "model", "month", "ask"]


def without_nul[T](value: T) -> T:
    """Postgres JSONB and text reject NUL; remove it from provider and comment data."""
    if isinstance(value, str):
        return cast(T, value.replace("\x00", ""))
    if isinstance(value, dict):
        items = cast(dict[object, object], value).items()
        return cast(
            T,
            {without_nul(key): without_nul(item) for key, item in items},
        )
    if isinstance(value, (list, tuple)):
        return cast(T, [without_nul(item) for item in cast(Sequence[object], value)])
    return value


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
    cost_estimated: bool
    """Part of it is a guess: a run's limit, for a run nobody could ask what it spent."""
    environment_id: str | None
    run_id: str | None
    run_context: dict[str, Any] | None
    plain_result: dict[str, Any] | None
    cleanup_pending: bool
    cleanup_owner: uuid.UUID | None
    cleanup_expires_at: datetime | None
    status_comment_id: int | None
    result_url: str | None
    delivery_payload: dict[str, Any] | None
    delivery_kind: str | None
    delivery_result_state: str | None
    delivery_expires_at: datetime | None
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
    output_tokens: int = 0
    cost_usd: Decimal = Decimal(0)
    cost_estimated: bool = False
    seconds: float = 0.0


class SpendRow(BaseModel):
    model_config = ConfigDict(frozen=True)

    name: str
    asks: int
    cost_usd: Decimal
    estimated: bool


def month_start(now: datetime) -> datetime:
    return now.astimezone(UTC).replace(day=1, hour=0, minute=0, second=0, microsecond=0)


async def add(session: AsyncSession, *, tenant_id: uuid.UUID, values: dict[str, object]) -> bool:
    """Save an ask; False when its comment is already saved."""
    inserted = await session.execute(
        pg_insert(GithubAsk)
        .values(tenant_id=tenant_id, **without_nul(values))
        .on_conflict_do_nothing(constraint="uq_github_asks_comment_key")
        .returning(GithubAsk.id)
    )
    return inserted.scalar_one_or_none() is not None


async def get(session: AsyncSession, ask_id: uuid.UUID) -> GithubAskRow | None:
    row = await session.get(GithubAsk, ask_id, populate_existing=True)
    return GithubAskRow.model_validate(row) if row is not None else None


async def has_unfinished(session: AsyncSession) -> bool:
    """Whether an off deployment still has review work to recover or clean up."""
    return bool(
        await session.scalar(
            select(
                select(GithubAsk.id)
                .where(
                    or_(
                        GithubAsk.state.in_(("queued", "running", "delivering")),
                        GithubAsk.cleanup_pending.is_(True),
                    )
                )
                .exists()
            )
        )
    )


async def queued(session: AsyncSession, *, limit: int) -> list[GithubAskRow]:
    """Waiting asks, oldest first; a stop goes before everything else."""
    rows = await session.scalars(
        select(GithubAsk)
        .where(
            GithubAsk.state == "queued",
            GithubAsk.tenant_id.in_(live_tenant_ids()),
            or_(
                GithubAsk.cleanup_pending.is_(False),
                GithubAsk.note == "the process running it went away",
            ),
        )
        .order_by(case((GithubAsk.kind == "stop", 0), else_=1), GithubAsk.created_at)
        .limit(limit)
    )
    return [GithubAskRow.model_validate(row) for row in rows]


async def archived_queued(session: AsyncSession, *, limit: int) -> list[GithubAskRow]:
    """List archived asks only to let the leased resolver stop and settle them."""
    rows = await session.scalars(
        select(GithubAsk)
        .where(GithubAsk.state == "queued", ~GithubAsk.tenant_id.in_(live_tenant_ids()))
        .order_by(GithubAsk.created_at)
        .limit(limit)
    )
    return [GithubAskRow.model_validate(row) for row in rows]


async def deliveries(session: AsyncSession, *, limit: int) -> list[GithubAskRow]:
    """Saved results and notices that GitHub has not taken yet."""
    rows = await session.scalars(
        select(GithubAsk)
        .where(GithubAsk.state == "delivering")
        .order_by(GithubAsk.created_at)
        .limit(limit)
    )
    return [GithubAskRow.model_validate(row) for row in rows]


async def pending_cleanup(session: AsyncSession, *, limit: int) -> list[GithubAskRow]:
    """Resources a previous sweep could not confirm deleted."""
    rows = await session.scalars(
        select(GithubAsk)
        .where(
            GithubAsk.cleanup_pending.is_(True),
            or_(
                GithubAsk.run_id.is_not(None),
                GithubAsk.run_context.is_(None),
                ~GithubAsk.run_context.has_key("create_sent"),
                GithubAsk.state.in_(
                    ("delivering", "done", "failed", "stopped", "over_budget", "timed_out")
                ),
            ),
        )
        .order_by(GithubAsk.created_at)
        .limit(limit)
    )
    return [GithubAskRow.model_validate(row) for row in rows]


async def claim_cleanup(
    session: AsyncSession, ask_id: uuid.UUID, *, owner: uuid.UUID, now: datetime
) -> GithubAskRow | None:
    """Lease cleanup independently of publication, so either can make progress."""
    row = await session.scalar(
        select(GithubAsk)
        .where(
            GithubAsk.id == ask_id,
            GithubAsk.cleanup_pending.is_(True),
            or_(GithubAsk.cleanup_owner.is_(None), GithubAsk.cleanup_expires_at <= now),
        )
        .with_for_update()
    )
    if row is None:
        return None
    row.cleanup_owner = owner
    row.cleanup_expires_at = now + LEASE
    await session.flush()
    return GithubAskRow.model_validate(row)


async def release_cleanup(session: AsyncSession, ask_id: uuid.UUID, *, owner: uuid.UUID) -> None:
    result = await session.execute(
        update(GithubAsk)
        .where(GithubAsk.id == ask_id, GithubAsk.cleanup_owner == owner)
        .values(cleanup_owner=None, cleanup_expires_at=None)
    )
    _owned_change(cast(CursorResult[Any], result))


async def lease_cleanup_row(
    session: AsyncSession, ask_id: uuid.UUID, *, owner: uuid.UUID, now: datetime
) -> GithubAskRow | None:
    row = await session.scalar(
        update(GithubAsk)
        .where(
            GithubAsk.id == ask_id,
            GithubAsk.cleanup_pending.is_(True),
            GithubAsk.cleanup_owner == owner,
            GithubAsk.cleanup_expires_at > now,
        )
        .values(cleanup_expires_at=now + LEASE)
        .returning(GithubAsk)
        .execution_options(populate_existing=True)
    )
    if row is None:
        raise LostLease("github ask cleanup lease lost")
    return GithubAskRow.model_validate(row)


async def cleaned(
    session: AsyncSession,
    ask_id: uuid.UUID,
    *,
    owner: uuid.UUID,
    now: datetime,
    environment_id: str,
    run_id: str | None,
    confirmed_absent: bool = False,
) -> bool:
    """Never discard a provider identifier while its run could still be uncharged."""
    row = await session.scalar(
        select(GithubAsk)
        .where(
            GithubAsk.id == ask_id,
            GithubAsk.cleanup_pending.is_(True),
            GithubAsk.cleanup_owner == owner,
            GithubAsk.cleanup_expires_at > now,
            GithubAsk.environment_id == environment_id,
            GithubAsk.run_id == run_id,
        )
        .with_for_update()
    )
    if row is None:
        raise LostLease("github ask cleanup lease lost")
    if not await _cleanup_settled(session, row, confirmed_absent=confirmed_absent):
        return False
    row.cleanup_pending = False
    row.environment_id = None
    row.run_id = None
    row.run_context = None
    row.cleanup_owner = None
    row.cleanup_expires_at = None
    await session.flush()
    return True


async def cleanup_settled(
    session: AsyncSession,
    ask_id: uuid.UUID,
    *,
    owner: uuid.UUID,
    confirmed_absent: bool = False,
) -> bool:
    row = await session.scalar(
        select(GithubAsk).where(
            GithubAsk.id == ask_id,
            GithubAsk.cleanup_pending.is_(True),
            GithubAsk.cleanup_owner == owner,
        )
    )
    if row is None:
        raise LostLease("github ask cleanup lease lost")
    return await _cleanup_settled(session, row, confirmed_absent=confirmed_absent)


async def _cleanup_settled(
    session: AsyncSession, row: GithubAsk, *, confirmed_absent: bool = False
) -> bool:
    if row.run_id is not None:
        if confirmed_absent:
            return True
        measured = await session.scalar(
            select(GithubAskRun.id).where(
                GithubAskRun.ask_id == row.id,
                GithubAskRun.native_id == row.run_id,
                GithubAskRun.cost_estimated.is_(False),
            )
        )
        if measured is not None:
            return True
    elif not (row.run_context and row.run_context.get("create_sent")):
        return True
    keys = [f"github-ask:{row.id}:reserve:{row.run_id or 'create'}"]
    if row.run_id is not None:
        recorded = await session.scalar(
            select(GithubAskRun.id).where(
                GithubAskRun.ask_id == row.id,
                GithubAskRun.native_id == row.run_id,
                GithubAskRun.cost_estimated.is_(True),
            )
        )
        if recorded is not None:
            keys.append(f"github-ask:{row.id}:run:{row.run_id}")
    estimated = await session.scalar(
        select(TenantLedger.id).where(TenantLedger.idempotency_key.in_(keys))
    )
    return bool(row.cost_estimated and estimated)


async def claim_delivery(
    session: AsyncSession, ask_id: uuid.UUID, *, owner: uuid.UUID, now: datetime
) -> GithubAskRow | None:
    """Lease one saved post in a short transaction, without holding its row during HTTP."""
    row = await session.scalar(
        select(GithubAsk)
        .where(
            GithubAsk.id == ask_id,
            GithubAsk.state == "delivering",
            (GithubAsk.lease_expires_at.is_(None)) | (GithubAsk.lease_expires_at <= now),
        )
        .with_for_update()
    )
    if row is None:
        return None
    row.lease_owner = owner
    row.lease_expires_at = now + LEASE
    await session.flush()
    return GithubAskRow.model_validate(row)


async def release_delivery(session: AsyncSession, ask_id: uuid.UUID, *, owner: uuid.UUID) -> bool:
    """Let the next sweep retry a failed external call."""
    released = await session.execute(
        update(GithubAsk)
        .where(
            GithubAsk.id == ask_id,
            GithubAsk.state == "delivering",
            GithubAsk.lease_owner == owner,
        )
        .values(lease_owner=None, lease_expires_at=None)
    )
    return _owned_change(cast(CursorResult[Any], released))


async def stop_delivery(
    session: AsyncSession, ask_id: uuid.UUID, *, owner: uuid.UUID
) -> GithubAskRow | None:
    """Replace a paid result with the person's stopped notice under its delivery lease."""
    row = await session.scalar(
        select(GithubAsk)
        .where(
            GithubAsk.id == ask_id,
            GithubAsk.state == "delivering",
            GithubAsk.lease_owner == owner,
        )
        .with_for_update()
    )
    if row is None:
        return None
    row.delivery_kind = "notice"
    row.delivery_payload = {"body": "Stopped."}
    row.delivery_result_state = "stopped"
    row.plain_result = None
    row.run_context = None
    row.findings = None
    await session.flush()
    return GithubAskRow.model_validate(row)


async def renew_delivery(
    session: AsyncSession, ask_id: uuid.UUID, *, owner: uuid.UUID, now: datetime
) -> bool:
    """Keep the delivery lease while GitHub searches or accepts a post."""
    updated = await session.execute(
        update(GithubAsk)
        .where(
            GithubAsk.id == ask_id,
            GithubAsk.state == "delivering",
            GithubAsk.lease_owner == owner,
            GithubAsk.lease_expires_at > now,
        )
        .values(lease_expires_at=now + LEASE)
    )
    return _owned_change(cast(CursorResult[Any], updated))


async def owns_delivery(
    session: AsyncSession, ask_id: uuid.UUID, *, owner: uuid.UUID, now: datetime
) -> bool:
    return bool(
        await session.scalar(
            select(GithubAsk.id).where(
                GithubAsk.id == ask_id,
                GithubAsk.state == "delivering",
                GithubAsk.lease_owner == owner,
                GithubAsk.lease_expires_at > now,
                GithubAsk.tenant_id.in_(live_tenant_ids()),
            )
        )
    )


async def save_delivery(
    session: AsyncSession,
    ask_id: uuid.UUID,
    *,
    owner: uuid.UUID,
    kind: str,
    payload: dict[str, Any],
    result_state: State,
    now: datetime,
    findings: list[dict[str, Any]] | None = None,
) -> bool:
    """Keep the complete publication payload before any GitHub write."""
    row = await session.scalar(
        select(GithubAsk)
        .where(
            GithubAsk.id == ask_id,
            GithubAsk.state == "running",
            GithubAsk.lease_owner == owner,
        )
        .with_for_update()
    )
    if row is None:
        raise LostLease("github ask lease lost")
    erased = row.asker_id == 0
    row.state = "delivering"
    row.delivery_kind = "notice" if erased else kind
    row.delivery_payload = {"body": "Stopped."} if erased else without_nul(payload)
    row.delivery_result_state = "stopped" if erased else result_state
    row.delivery_expires_at = row.delivery_expires_at or now + timedelta(hours=24)
    row.reserved_usd = Decimal(0)
    row.run_context = (
        {"create_sent": True}
        if row.run_context
        and row.run_context.get("create_sent")
        and row.run_id is None
        and row.environment_id is not None
        else None
    )
    row.cleanup_pending = row.environment_id is not None
    row.lease_owner = None
    row.lease_expires_at = None
    if erased or findings is not None:
        row.findings = None if erased else without_nul(findings)
    await session.flush()
    return True


async def month_spent(session: AsyncSession, *, now: datetime) -> tuple[Decimal, Decimal]:
    """What this UTC month's asks spent, and that plus all that running ones may still spend."""
    start = month_start(now)
    active = _active_reservation()
    most = case(
        (
            active,
            func.greatest(GithubAsk.cost_usd, GithubAsk.reserved_usd),
        ),
        else_=GithubAsk.cost_usd,
    )
    spent, held = (
        await session.execute(
            select(
                func.coalesce(func.sum(GithubAsk.cost_usd), 0), func.coalesce(func.sum(most), 0)
            ).where((GithubAsk.started_at >= start) | active)
        )
    ).one()
    return Decimal(spent), Decimal(held)


def _active_reservation():
    """An accepted or uncertain start still occupies money and a run slot."""
    return (GithubAsk.state == "running") | (
        (GithubAsk.state == "queued")
        & (
            GithubAsk.run_id.is_not(None)
            | GithubAsk.run_context["create_sent"].as_boolean().is_(True)
        )
    )


async def claim(
    session: AsyncSession,
    ask_id: uuid.UUID,
    *,
    owner: uuid.UUID,
    now: datetime,
    max_usd: Decimal,
    monthly_usd: Decimal,
    max_running: int,
) -> GithubAskRow | None:
    """Start a waiting ask and reserve its limit, or say why it is refused.

    None leaves it waiting: too many run now, running ones may still spend the month's last
    money, or another process took it."""
    await session.execute(text("SELECT pg_advisory_xact_lock(hashtext('github_asks.claim'))"))
    ask = await session.scalar(
        select(GithubAsk).where(
            GithubAsk.id == ask_id,
            GithubAsk.tenant_id.in_(live_tenant_ids()),
        )
    )
    if (
        ask is None
        or ask.state != "queued"
        or ask.cleanup_pending
        or (ask.lease_owner is not None and ask.lease_owner != owner)
    ):
        return None
    if ask.stop_requested:
        return await _refuse(session, ask, "stopped", owner=owner, now=now)
    running = (
        await session.scalars(
            select(GithubAsk).where(
                (
                    (GithubAsk.state == "running")
                    & (
                        GithubAsk.note.is_(None)
                        | ~GithubAsk.note.in_(("stopped", "already_running", "month_spent"))
                    )
                )
                | (_active_reservation() & (GithubAsk.state == "queued"))
            )
        )
    ).all()
    if ask.kind == "review" and any(
        other.kind == "review" and other.repo_id == ask.repo_id and other.pr_number == ask.pr_number
        for other in running
    ):
        return await _refuse(session, ask, "already_running", owner=owner, now=now)
    spent, held = await month_spent(session, now=now)
    # An ask that starts again already counts with what it spent.
    more = max_usd - ask.cost_usd
    if spent + more > monthly_usd:
        return await _refuse(session, ask, "month_spent", owner=owner, now=now)
    if held + more > monthly_usd or len(running) >= max_running:
        return None
    ask.state = "running"
    ask.reserved_usd = max_usd
    ask.started_at = now
    ask.lease_owner, ask.lease_expires_at = owner, now + LEASE
    await session.flush()
    return GithubAskRow.model_validate(ask)


async def _refuse(
    session: AsyncSession, ask: GithubAsk, reason: Refusal, *, owner: uuid.UUID, now: datetime
) -> GithubAskRow:
    """Lease the one refusal under the admission lock; resolution builds its notice."""
    ask.state = "running"
    ask.note = reason
    ask.started_at = now
    ask.lease_owner, ask.lease_expires_at = owner, now + LEASE
    await session.flush()
    return GithubAskRow.model_validate(ask)


async def claim_resume(
    session: AsyncSession, ask_id: uuid.UUID, *, owner: uuid.UUID, now: datetime
) -> GithubAskRow | None:
    """Take started work without another admission or reservation."""
    row = await session.scalar(
        select(GithubAsk)
        .where(
            GithubAsk.id == ask_id,
            GithubAsk.state == "queued",
            or_(
                GithubAsk.run_id.is_not(None),
                GithubAsk.plain_result.is_not(None),
                GithubAsk.note.in_(
                    (
                        "the process running it went away",
                        "stopped",
                        "already_running",
                        "month_spent",
                    )
                ),
            ),
        )
        .with_for_update()
    )
    if row is None:
        return None
    if not await session.scalar(
        select(literal(True)).where(literal(row.tenant_id).in_(live_tenant_ids()))
    ):
        row.stop_requested = True
    row.state = "running"
    row.lease_owner = owner
    row.lease_expires_at = now + LEASE
    await session.flush()
    return GithubAskRow.model_validate(row)


async def claim_preparation(
    session: AsyncSession, ask_id: uuid.UUID, *, owner: uuid.UUID, now: datetime
) -> GithubAskRow | None:
    """Lease an untouched queued ask before checking GitHub or preparing work."""
    row = await session.scalar(
        select(GithubAsk)
        .where(
            GithubAsk.id == ask_id,
            GithubAsk.state == "queued",
            or_(GithubAsk.lease_owner.is_(None), GithubAsk.lease_expires_at <= now),
            GithubAsk.run_id.is_(None),
            GithubAsk.plain_result.is_(None),
            or_(GithubAsk.run_context.is_(None), ~GithubAsk.run_context.has_key("create_sent")),
            GithubAsk.note.is_(None),
        )
        .with_for_update(skip_locked=True)
    )
    if row is None:
        return None
    row.lease_owner = owner
    row.lease_expires_at = now + LEASE
    await session.flush()
    return GithubAskRow.model_validate(row)


async def lease_row(
    session: AsyncSession, ask_id: uuid.UUID, *, owner: uuid.UUID, now: datetime
) -> GithubAskRow:
    """Renew this owner's live lease and return the current row in one write."""
    row = await session.scalar(
        update(GithubAsk)
        .where(
            GithubAsk.id == ask_id,
            GithubAsk.state.in_(("queued", "running", "delivering")),
            GithubAsk.lease_owner == owner,
            GithubAsk.lease_expires_at > now,
        )
        .values(lease_expires_at=now + LEASE)
        .returning(GithubAsk)
        .execution_options(populate_existing=True)
    )
    if row is None:
        raise LostLease("github ask lease lost")
    return GithubAskRow.model_validate(row)


async def release_preparation(
    session: AsyncSession, ask_id: uuid.UUID, *, owner: uuid.UUID
) -> bool:
    released = await session.execute(
        update(GithubAsk)
        .where(
            GithubAsk.id == ask_id,
            GithubAsk.state == "queued",
            GithubAsk.lease_owner == owner,
            GithubAsk.run_id.is_(None),
        )
        .values(lease_owner=None, lease_expires_at=None)
    )
    return _owned_change(cast(CursorResult[Any], released))


async def heartbeat(
    session: AsyncSession, ask_id: uuid.UUID, *, owner: uuid.UUID, now: datetime
) -> bool:
    """Keep the lease and report whether the ask must stop."""
    stopped = (
        await session.execute(
            update(GithubAsk)
            .where(
                GithubAsk.id == ask_id,
                GithubAsk.state.in_(("queued", "running")),
                GithubAsk.lease_owner == owner,
            )
            .values(lease_expires_at=now + LEASE)
            .returning(GithubAsk.stop_requested | ~GithubAsk.tenant_id.in_(live_tenant_ids()))
        )
    ).scalar_one_or_none()
    if stopped is None:
        raise LostLease("github ask lease lost")
    return bool(stopped)


async def note(
    session: AsyncSession, ask_id: uuid.UUID, *, owner: uuid.UUID, **values: object
) -> bool:
    """Save facts learned while an ask runs: its commit, its status comment, its findings."""
    if values.get("run_id") is not None:
        # A saved provider id resolves the uncertain-create mark atomically.
        run_id = cast(str, values["run_id"])
        context = values.get("run_context")
        existing = func.coalesce(GithubAsk.run_context, cast_sql(literal("{}"), JSONB)).op("-")(
            "create_sent"
        )
        same_run = GithubAsk.run_context["usage_run_id"].astext == run_id
        base = case(
            (same_run, existing),
            else_=existing.op("-")("usage_run_id")
            .op("-")("usage_observed_at")
            .op("-")("usage_snapshot"),
        )
        if isinstance(context, dict):
            supplied = {
                key: value
                for key, value in cast(Mapping[str, object], context).items()
                if key != "create_sent"
            }
            base = base.op("||")(cast_sql(literal(json.dumps(without_nul(supplied))), JSONB))
        prior_observation = case(
            (same_run, GithubAsk.run_context["usage_observed_at"].astext),
            else_=None,
        )
        values["run_context"] = base.op("||")(
            func.jsonb_build_object(
                "usage_run_id",
                run_id,
                "usage_observed_at",
                func.coalesce(prior_observation, datetime.now(UTC).isoformat()),
            )
        )
    result = await session.execute(
        update(GithubAsk)
        .where(
            GithubAsk.id == ask_id,
            GithubAsk.state.in_(("running", "delivering")),
            GithubAsk.lease_owner == owner,
        )
        .values(**without_nul(values))
    )
    return _owned_change(cast(CursorResult[Any], result))


async def usage_seen(
    session: AsyncSession,
    ask_id: uuid.UUID,
    *,
    owner: uuid.UUID,
    run_id: str,
    at: datetime,
    usage: Mapping[str, JsonValue],
) -> bool:
    """Keep the last readable cost observation across runner restarts."""
    result = await session.execute(
        update(GithubAsk)
        .where(
            GithubAsk.id == ask_id,
            GithubAsk.state == "running",
            GithubAsk.lease_owner == owner,
            GithubAsk.run_id == run_id,
        )
        .values(
            run_context=func.coalesce(GithubAsk.run_context, cast_sql(literal("{}"), JSONB)).op(
                "||"
            )(
                cast_sql(
                    literal(
                        json.dumps(
                            {
                                "usage_run_id": run_id,
                                "usage_observed_at": at.isoformat(),
                                "usage_snapshot": without_nul(usage),
                            }
                        )
                    ),
                    JSONB,
                )
            )
        )
    )
    return _owned_change(cast(CursorResult[Any], result))


async def mark_create_sent(
    session: AsyncSession,
    ask_id: uuid.UUID,
    *,
    owner: uuid.UUID,
    needs_environment: bool = True,
) -> bool:
    """Persist uncertainty before the external create call can reach the provider."""
    updated = await session.execute(
        update(GithubAsk)
        .where(
            GithubAsk.id == ask_id,
            GithubAsk.state == "running",
            GithubAsk.lease_owner == owner,
            GithubAsk.environment_id.is_not(None) if needs_environment else literal(True),
            GithubAsk.run_id.is_(None),
            GithubAsk.stop_requested.is_(False),
        )
        .values(
            run_context=func.coalesce(GithubAsk.run_context, cast_sql(literal("{}"), JSONB)).op(
                "||"
            )({"create_sent": True})
        )
    )
    if cast(CursorResult[Any], updated).rowcount:
        return True
    owned = await session.scalar(
        select(GithubAsk.id)
        .where(
            GithubAsk.id == ask_id,
            GithubAsk.state == "running",
            GithubAsk.lease_owner == owner,
        )
        .with_for_update()
    )
    if owned is None:
        raise LostLease("github ask lease lost")
    return False


async def clear_create_sent(session: AsyncSession, ask_id: uuid.UUID, *, owner: uuid.UUID) -> None:
    """An explicit refusal proved no provider run exists."""
    cleared = await session.execute(
        update(GithubAsk)
        .where(
            GithubAsk.id == ask_id,
            GithubAsk.state == "running",
            GithubAsk.lease_owner == owner,
            GithubAsk.run_id.is_(None),
        )
        .values(run_context=GithubAsk.run_context.op("-")("create_sent"))
    )
    _owned_change(cast(CursorResult[Any], cleared))


async def record_run(
    session: AsyncSession,
    ask_id: uuid.UUID,
    *,
    tenant_id: uuid.UUID,
    owner: uuid.UUID | None,
    run: RunCost,
    plain_result: dict[str, str] | None = None,
    markup: Decimal = Decimal(1),
    now: datetime | None = None,
    cleanup_environment_id: str | None = None,
) -> bool:
    """Settle a run on the ask and workspace in the runner's transaction, once."""
    ask = await session.scalar(
        select(GithubAsk)
        .where(
            GithubAsk.id == ask_id,
            or_(
                (GithubAsk.state == "running")
                & (GithubAsk.lease_owner == owner)
                & (owner is not None),
                (GithubAsk.cleanup_pending.is_(True))
                & GithubAsk.state.in_(
                    ("delivering", "done", "failed", "stopped", "over_budget", "timed_out")
                )
                & (GithubAsk.environment_id == cleanup_environment_id)
                & (GithubAsk.run_id == run.native_id)
                & (cleanup_environment_id is not None)
                & (GithubAsk.cleanup_owner == owner)
                & (GithubAsk.cleanup_expires_at > (now or datetime.now(UTC)))
                & (owner is not None),
            ),
        )
        .with_for_update()
    )
    if ask is None:
        raise LostLease("github ask lease lost")
    if plain_result is not None:
        ask.plain_result = without_nul(plain_result)
        ask.delivery_expires_at = ask.delivery_expires_at or (now or datetime.now(UTC)) + timedelta(
            hours=24
        )
    if ask.run_context and "create_sent" in ask.run_context:
        ask.run_context = {
            key: value for key, value in ask.run_context.items() if key != "create_sent"
        }
    added = await session.execute(
        pg_insert(GithubAskRun)
        .values(ask_id=ask_id, tenant_id=tenant_id, **run.model_dump())
        .on_conflict_do_nothing(constraint="uq_github_ask_runs_ask_native")
        .returning(GithubAskRun.id)
    )
    before = ask.cost_usd
    inserted = added.scalar_one_or_none() is not None
    corrected = False
    if not inserted and not run.cost_estimated:
        previous = await session.scalar(
            select(GithubAskRun)
            .where(GithubAskRun.ask_id == ask_id, GithubAskRun.native_id == run.native_id)
            .with_for_update()
        )
        if previous is not None and previous.cost_estimated:
            old_cost = previous.cost_usd
            for name, value in run.model_dump().items():
                setattr(previous, name, value)
            await session.flush()
            ask.cost_usd += run.cost_usd - old_cost
            ask.cost_estimated = bool(
                await session.scalar(
                    select(func.bool_or(GithubAskRun.cost_estimated)).where(
                        GithubAskRun.ask_id == ask_id
                    )
                )
            )
            corrected = True
    if inserted or corrected:
        if inserted:
            if ask.cost_estimated and not run.cost_estimated:
                recorded = await session.scalar(
                    select(func.coalesce(func.sum(GithubAskRun.cost_usd), 0)).where(
                        GithubAskRun.ask_id == ask_id
                    )
                )
                ask.cost_usd = Decimal(recorded or 0)
                ask.cost_estimated = False
            else:
                ask.cost_usd += run.cost_usd
                ask.cost_estimated = ask.cost_estimated or run.cost_estimated
        key = f"run:{run.native_id}" + (":correction" if corrected else "")
        await _debit(session, ask, ask.cost_usd - before, key=key, markup=markup)
        if not run.cost_estimated:
            await usage_events.record(
                session,
                tenant_id=tenant_id,
                platform_user_id=None,
                managed_session_id=run.native_id,
                model=run.model,
                model_usage=UsageTokens(run.input_tokens, run.output_tokens, 0, run.cached_tokens),
                event_id=run.step,
            )
        await session.flush()
    return True


async def recorded_cost_for_run(session: AsyncSession, ask_id: uuid.UUID, run_id: str) -> Decimal:
    """The cumulative cost already recorded for one provider run."""
    value = await session.scalar(
        select(func.coalesce(func.sum(GithubAskRun.cost_usd), 0)).where(
            GithubAskRun.ask_id == ask_id, GithubAskRun.native_id == run_id
        )
    )
    return Decimal(value or 0)


async def has_recorded_run(session: AsyncSession, ask_id: uuid.UUID, run_id: str) -> bool:
    """A measured zero is recorded too, unlike a run whose result was lost."""
    return bool(
        await session.scalar(
            select(GithubAskRun.id).where(
                GithubAskRun.ask_id == ask_id, GithubAskRun.native_id == run_id
            )
        )
    )


async def _debit(
    session: AsyncSession,
    ask: GithubAsk,
    amount: Decimal,
    *,
    key: str,
    markup: Decimal = Decimal(1),
) -> None:
    if not amount:
        return
    await tenant_ledger.insert_entry(
        session,
        tenant_id=ask.tenant_id,
        delta_usd=-(amount * markup).quantize(Decimal("0.000001")),
        reason=f"github_{'answer' if ask.kind == 'question' else 'review'}_debit",
        idempotency_key=f"github-ask:{ask.id}:{key}",
    )


async def charge_reserve(
    session: AsyncSession,
    ask_id: uuid.UUID,
    *,
    owner: uuid.UUID,
    markup: Decimal = Decimal(1),
) -> None:
    """Settle an unread created run at its reservation, idempotently."""
    ask = await session.scalar(
        select(GithubAsk)
        .where(
            GithubAsk.id == ask_id,
            GithubAsk.state == "running",
            GithubAsk.lease_owner == owner,
        )
        .with_for_update()
    )
    if ask is None:
        raise LostLease("github ask lease lost")
    before = ask.cost_usd
    ask.cost_usd = max(ask.cost_usd, ask.reserved_usd)
    ask.cost_estimated = True
    await _debit(
        session,
        ask,
        ask.cost_usd - before,
        key=f"reserve:{ask.run_id or 'create'}",
        markup=markup,
    )
    await session.flush()


async def put_back(
    session: AsyncSession, ask_id: uuid.UUID, *, owner: uuid.UUID, keep_run: bool = False
) -> bool:
    """Let a running ask wait again; False when it is not this runner's. What it spent stays."""
    back = await session.execute(
        update(GithubAsk)
        .where(GithubAsk.id == ask_id, GithubAsk.state == "running", GithubAsk.lease_owner == owner)
        .values(
            state="queued",
            note=case(
                (
                    GithubAsk.run_context["create_sent"].as_boolean().is_(True),
                    "the process running it went away",
                ),
                else_=GithubAsk.note,
            ),
            reserved_usd=case(
                (
                    GithubAsk.run_id.is_not(None)
                    | GithubAsk.run_context["create_sent"].as_boolean().is_(True),
                    GithubAsk.reserved_usd,
                ),
                else_=0,
            ),
            lease_owner=None,
            lease_expires_at=None,
            cleanup_pending=GithubAsk.cleanup_pending
            | (GithubAsk.environment_id.is_not(None) & GithubAsk.run_id.is_(None)),
            environment_id=GithubAsk.environment_id,
            run_id=GithubAsk.run_id,
            run_context=GithubAsk.run_context
            if keep_run
            else case(
                (
                    or_(GithubAsk.run_id.is_not(None), GithubAsk.plain_result.is_not(None)),
                    GithubAsk.run_context,
                ),
                else_=None,
            ),
        )
    )
    return _owned_change(cast(CursorResult[Any], back))


async def finish(
    session: AsyncSession,
    ask_id: uuid.UUID,
    *,
    state: State,
    now: datetime,
    note: str | None = None,
    result_url: str | None = None,
    owner: uuid.UUID | None = None,
    delivering: bool = False,
    drop_delivery: bool = False,
) -> bool:
    """End an ask that has not ended; False when it already had. Its question is not kept."""
    done = await session.execute(
        update(GithubAsk)
        .where(
            GithubAsk.id == ask_id,
            (
                (GithubAsk.state == "queued")
                & GithubAsk.lease_owner.is_(None)
                & GithubAsk.run_id.is_(None)
                & or_(
                    GithubAsk.run_context.is_(None), ~GithubAsk.run_context.has_key("create_sent")
                )
                & (owner is None)
            )
            | (
                (GithubAsk.state == "queued")
                & (GithubAsk.lease_owner == owner)
                & (owner is not None)
                & GithubAsk.run_id.is_(None)
                & or_(
                    GithubAsk.run_context.is_(None), ~GithubAsk.run_context.has_key("create_sent")
                )
            )
            | (
                (GithubAsk.state == "running")
                & (GithubAsk.lease_owner == owner)
                & (owner is not None)
            )
            | (
                (GithubAsk.state == "delivering")
                & delivering
                & (GithubAsk.lease_owner == owner)
                & (owner is not None)
            ),
        )
        .values(
            state=state,
            note=note[:500] if note else GithubAsk.note,
            result_url=result_url,
            question="",
            run_context=case(
                (
                    GithubAsk.run_id.is_(None)
                    & GithubAsk.environment_id.is_not(None)
                    & GithubAsk.run_context["create_sent"].as_boolean().is_(True),
                    cast_sql(literal('{"create_sent":true}'), JSONB),
                ),
                else_=None,
            ),
            plain_result=GithubAsk.plain_result if state == "failed" else None,
            delivery_payload=None
            if drop_delivery or state == "stopped"
            else GithubAsk.delivery_payload,
            finished_at=now,
            reserved_usd=0,
            lease_owner=None,
            lease_expires_at=None,
            cleanup_pending=GithubAsk.cleanup_pending | GithubAsk.environment_id.is_not(None),
        )
    )
    return _owned_change(cast(CursorResult[Any], done))


async def take_lost(session: AsyncSession, *, now: datetime) -> list[GithubAskRow]:
    """Return every lost ask to leased resolution, including unfinished preparation."""
    rows = (
        await session.scalars(
            select(GithubAsk)
            .where(
                GithubAsk.state == "running",
                GithubAsk.lease_expires_at < now,
            )
            .with_for_update(skip_locked=True)
        )
    ).all()
    for ask in rows:
        ask.state = "queued"
        ask.lease_owner = None
        ask.lease_expires_at = None
        if ask.run_id is None and ask.plain_result is None:
            if ask.note not in ("stopped", "already_running", "month_spent"):
                ask.note = "the process running it went away"
            ask.cleanup_pending = ask.environment_id is not None
    await session.flush()
    return [GithubAskRow.model_validate(row) for row in rows]


async def request_stop(session: AsyncSession, *, repo_id: int, pr_number: int) -> int:
    """Ask every unfinished ask on a pull request to stop."""
    result = await session.execute(
        update(GithubAsk)
        .where(
            GithubAsk.repo_id == repo_id,
            GithubAsk.pr_number == pr_number,
            GithubAsk.kind != "stop",
            GithubAsk.state.in_(("queued", "running", "delivering")),
        )
        .values(stop_requested=True)
    )
    return cast(CursorResult[Any], result).rowcount


async def forget_person(session: AsyncSession, *, github_user_id: int) -> None:
    """Take a person's name off what they asked. The costs stay, for the workspace's books."""
    await session.execute(
        update(GithubAsk)
        .where(GithubAsk.asker_id == github_user_id)
        .values(
            asker_id=0,
            asker_login="(deleted person)",
            question="",
            run_context=case(
                (
                    GithubAsk.run_context["create_sent"].as_boolean().is_(True),
                    cast_sql(literal('{"create_sent":true}'), JSONB),
                ),
                else_=None,
            ),
            stop_requested=True,
            state=case((GithubAsk.state == "delivering", "stopped"), else_=GithubAsk.state),
            finished_at=case(
                (GithubAsk.state == "delivering", func.now()), else_=GithubAsk.finished_at
            ),
            cleanup_pending=case(
                (GithubAsk.state == "delivering", GithubAsk.environment_id.is_not(None)),
                else_=GithubAsk.cleanup_pending,
            ),
            lease_owner=case((GithubAsk.state == "delivering", None), else_=GithubAsk.lease_owner),
            lease_expires_at=case(
                (GithubAsk.state == "delivering", None), else_=GithubAsk.lease_expires_at
            ),
            delivery_payload=None,
            plain_result=None,
            delivery_kind=None,
            delivery_result_state=None,
            delivery_expires_at=None,
            findings=None,
            note=case(
                (GithubAsk.note == "the process running it went away", GithubAsk.note),
                else_=None,
            ),
        )
    )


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
        runs = select(
            GithubAskRun.model, GithubAsk.id, GithubAskRun.cost_usd, GithubAskRun.cost_estimated
        ).join(GithubAsk, GithubAskRun.ask_id == GithubAsk.id)
        # A lost run left no row: what its ask was charged beyond its other runs is unknown.
        recorded = (
            select(func.coalesce(func.sum(GithubAskRun.cost_usd), 0))
            .where(GithubAskRun.ask_id == GithubAsk.id)
            .scalar_subquery()
        )
        lost = select(
            literal("unknown (the run was lost)"),
            GithubAsk.id,
            GithubAsk.cost_usd - recorded,
            GithubAsk.cost_estimated,
        ).where(GithubAsk.cost_usd > recorded)
        parts = union_all(runs.where(*counted), lost.where(*counted)).subquery()
        name, ask_id, cost, guess = parts.c
        query = select(name, func.count(ask_id.distinct()), func.sum(cost), func.bool_or(guess))
    else:
        name, cost = names[by], GithubAsk.cost_usd
        query = select(
            name, func.count(), func.sum(cost), func.bool_or(GithubAsk.cost_estimated)
        ).where(*counted)
    rows = await session.execute(
        query.group_by(name).order_by(name if by == "month" else func.sum(cost).desc())
    )
    return [SpendRow(name=n, asks=c, cost_usd=t, estimated=e) for n, c, t, e in rows]
