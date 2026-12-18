"""Read-only per-turn telemetry queries. Billing remains authoritative elsewhere."""

from dataclasses import dataclass, replace
from datetime import datetime
from decimal import Decimal
from typing import Final, Literal
from uuid import UUID

from daimon.core._models import (
    AccountingOutbox,
    TenantLedger,
    TurnOutcome,
    UsageEvent,
    UsageObservation,
    WorkflowLane,
)
from daimon.core.context_prompt import TurnContext
from daimon.core.stores import mux_state, read_persisted_columns
from daimon.core.stores.domain import TenantLedgerRow, UsageEventRow
from mux.contracts.resources import ProviderBinding
from mux.state.store import binding_slot
from mux.state.usage_ledger import AppliedUsage, OutboxRow
from pydantic import BaseModel, ConfigDict
from sqlalchemy import Select, case, column, func, select, tuple_
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute
from sqlalchemy.sql.elements import ColumnElement


@dataclass(frozen=True)
class AccountingRevision:
    row: OutboxRow
    settled: bool


@dataclass(frozen=True)
class UsageAccountingRows:
    """Persisted facts only: no pricing, root closure or settlement inferred."""

    binding: ProviderBinding | None
    revisions: tuple[AppliedUsage, ...]
    outbox: tuple[AccountingRevision, ...]
    ledger: tuple[TenantLedgerRow, ...]
    usage_events: tuple[UsageEventRow, ...] = ()
    usage_refs: tuple[tuple[str, str], ...] = ()
    attribution_complete: bool | None = None


async def _outcome_usage_refs(
    session: AsyncSession,
    *,
    tenant_id: UUID,
    account_id: UUID,
    binding: ProviderBinding,
    outcome_ids: tuple[UUID | None, ...],
) -> tuple[frozenset[tuple[str, str]], bool]:
    native = binding.native_refs.get("session")
    if not native or binding.legacy_account_id not in (None, str(account_id)):
        raise ValueError("root outcome admission differs from its binding")
    requested = {identity for identity in outcome_ids if identity is not None}
    rows = await read_persisted_columns(
        session,
        select(TurnOutcome.id, TurnOutcome.usage_refs).where(
            TurnOutcome.tenant_id == tenant_id,
            TurnOutcome.account_id == account_id,
            TurnOutcome.session_id == native,
            TurnOutcome.id.in_(requested),
        ),
    )
    found: set[UUID] = set()
    refs: set[tuple[str, str]] = set()
    complete = bool(outcome_ids) and None not in outcome_ids
    for identity, values in rows:
        found.add(identity)
        complete = complete and bool(values)
        for value in values:
            if set(value) != {"session_id", "event_id"} or any(
                not isinstance(part, str) or not part for part in value.values()
            ):
                raise ValueError("root outcome usage reference is malformed")
            if value["session_id"] != native:
                raise ValueError("root outcome usage reference differs from its session")
            refs.add((value["session_id"], value["event_id"]))
    return frozenset(refs), complete and found == requested


async def read_accounting_revisions(
    session: AsyncSession,
    *,
    tenant_id: UUID,
    binding: ProviderBinding,
    outcome_ids: tuple[UUID | None, ...] | None = None,
    account_id: UUID | None = None,
) -> UsageAccountingRows:
    """Read all binding revisions without applier locks, claims or writes.

    Caller owns transaction consistency and authorization. Without outcome_ids,
    include all revisions. Root selectors come only from the original counted
    operation's immutable observer association, with its admitted account.
    attribution_complete certifies only that join, never final spend/coverage,
    price or infrastructure; unknown association stays pending. No writer,
    synthetic observation or session-wide attribution is introduced.
    """
    if binding.thread.channel.tenant_id != str(tenant_id):
        raise ValueError("accounting binding must belong to the requested tenant")
    # SELECTs must not implicitly flush pending objects in the caller's session.
    with session.no_autoflush:
        refs = None
        complete = None
        if outcome_ids is not None:
            if account_id is None:
                raise ValueError("root outcome attribution requires its admitted account")
            refs, complete = await _outcome_usage_refs(
                session,
                tenant_id=tenant_id,
                account_id=account_id,
                binding=binding,
                outcome_ids=outcome_ids,
            )
        rows = await _read_accounting_revisions(
            session,
            tenant_id=tenant_id,
            binding=binding,
            usage_refs=refs,
        )
        if refs is not None:
            found = {(item.managed_session_id, item.event_id) for item in rows.usage_events}
            found.update(
                (item.observation.session.id, item.observation_id) for item in rows.revisions
            )
            rows = replace(
                rows,
                usage_refs=tuple(sorted(refs)),
                attribution_complete=bool(complete) and refs <= found,
            )
        return rows


async def _read_accounting_revisions(
    session: AsyncSession,
    *,
    tenant_id: UUID,
    binding: ProviderBinding,
    usage_refs: frozenset[tuple[str, str]] | None = None,
) -> UsageAccountingRows:
    revision_query = (
        select(UsageObservation.observation_id, UsageObservation.revision, UsageObservation.applied)
        .where(UsageObservation.tenant_id == tenant_id, UsageObservation.binding_id == binding.id)
        .where(
            *(
                ()
                if usage_refs is None
                else (UsageObservation.observation_id.in_({event for _, event in usage_refs}),)
            )
        )
        .order_by(UsageObservation.observation_id, UsageObservation.revision)
    )
    revision_rows = await read_persisted_columns(session, revision_query)
    revisions: list[AppliedUsage] = []
    for identity, revision, body in revision_rows:
        value = AppliedUsage.model_validate(body)
        if (value.binding_id, value.observation_id, value.revision) != (
            binding.id,
            identity,
            revision,
        ) or (value.observation.id, value.observation.revision) != (identity, revision):
            raise ValueError("durable usage row identity mismatch")
        if (
            usage_refs is not None
            and (value.observation.session.id, value.observation_id) not in usage_refs
        ):
            raise ValueError("root usage revision differs from its retained reference")
        revisions.append(value)
    current = await mux_state.get_binding(session, binding_slot(binding), read_persisted=True)
    outbox_query = (
        select(
            AccountingOutbox.observation_id,
            AccountingOutbox.revision,
            AccountingOutbox.row,
            AccountingOutbox.applied_at,
        )
        .where(AccountingOutbox.tenant_id == tenant_id, AccountingOutbox.binding_id == binding.id)
        .where(
            *(
                ()
                if usage_refs is None
                else (AccountingOutbox.observation_id.in_({event for _, event in usage_refs}),)
            )
        )
        .order_by(AccountingOutbox.observation_id, AccountingOutbox.revision)
    )
    rows = await read_persisted_columns(session, outbox_query)
    outbox: list[AccountingRevision] = []
    for identity, revision, body, applied_at in rows:
        row = OutboxRow.model_validate(body)
        if row.key != (binding.id, identity, revision) or (
            row.observation.id,
            row.observation.revision,
        ) != (identity, revision):
            raise ValueError("durable outbox row identity mismatch")
        if (
            usage_refs is not None
            and (row.observation.session.id, row.observation_id) not in usage_refs
        ):
            raise ValueError("root outbox differs from its retained reference")
        outbox.append(AccountingRevision(row, applied_at is not None))
    keys = {
        f"turn:{item.row.observation.session.id}:{item.row.observation_id}"
        if item.row.revision == 1
        else f"adjust:{binding.id}:{item.row.observation_id}:{item.row.revision}"
        for item in outbox
    }
    legacy = (
        tuple(
            UsageEventRow.model_validate(dict(row))
            for row in (
                await read_persisted_columns(
                    session,
                    select(UsageEvent).where(
                        UsageEvent.tenant_id == tenant_id,
                        tuple_(UsageEvent.managed_session_id, UsageEvent.event_id).in_(usage_refs),
                    ),
                )
            ).mappings()
        )
        if usage_refs
        else ()
    )
    keys.update(f"turn:{row.managed_session_id}:{row.event_id}" for row in legacy)
    ledger: tuple[TenantLedgerRow, ...] = ()
    if keys:
        ledger_query = select(TenantLedger).where(
            TenantLedger.tenant_id == tenant_id, TenantLedger.idempotency_key.in_(keys)
        )
        ledger_rows = (await read_persisted_columns(session, ledger_query)).mappings()
        ledger = tuple(TenantLedgerRow.model_validate(dict(row)) for row in ledger_rows)
    return UsageAccountingRows(current, tuple(revisions), tuple(outbox), ledger, legacy)


#: A workflow step's turn. Its outcome row says `routine` (the framing it runs under), so
#: the filter finds it by the lane session that a workflow run holds.
WORKFLOW: Final = "workflow"
UsageOrigin = TurnContext | Literal["workflow"]


class TurnUsageRow(BaseModel):
    model_config = ConfigDict(frozen=True)
    id: UUID
    tenant_id: UUID | None
    account_id: UUID | None
    platform: str
    channel_id: str | None
    thread_id: str | None
    origin: str
    agent_id: str | None
    session_id: str | None
    reason: str
    started_at: datetime
    duration_ms: int
    input_tokens: int | None
    output_tokens: int | None
    cache_read_input_tokens: int | None
    cache_creation_input_tokens: int | None
    model_calls: int | None
    model_ids: list[str] | None
    cost_usd: Decimal | None
    unpriced_calls: int | None
    billing_posture: str | None
    estimated_calls: int
    capped_calls: int


class ChannelUsageRow(BaseModel):
    model_config = ConfigDict(frozen=True)
    platform: str
    channel_id: str | None
    origin: str
    turns: int
    measured_turns: int
    input_tokens: int
    output_tokens: int
    cache_read_input_tokens: int
    cache_creation_input_tokens: int
    model_calls: int
    cost_usd: Decimal | None
    known_cost_usd: Decimal
    unpriced_calls: int
    estimated_calls: int
    capped_calls: int


def marked_calls(mark: InstrumentedAttribute[bool]) -> ColumnElement[int]:
    """The turn's requests with `mark`: billed at an estimate until reported
    (`UsageEvent.estimated`), or at their bound (`UsageEvent.capped`)."""
    return _over_requests(func.count()).where(mark).scalar_subquery()


def turn_cost() -> ColumnElement[Decimal | None]:
    """The turn's cost: its requests' settled costs once each has one, so a request read
    after the turn ended corrects it in any process; the cost stored at its end otherwise."""
    settled = (
        _over_requests(func.sum(UsageEvent.settled_usd))
        .having(
            func.count(UsageEvent.settled_usd) == func.jsonb_array_length(TurnOutcome.usage_refs)
        )
        .scalar_subquery()
    )
    return func.coalesce(settled, TurnOutcome.cost_usd)


def turn_unpriced() -> ColumnElement[int | None]:
    """The turn's unpriced requests: none once `turn_cost` prices each from its usage."""
    return case((turn_cost().is_not(None), 0), else_=TurnOutcome.unpriced_calls)


def _over_requests[T](value: ColumnElement[T]) -> Select[tuple[T]]:
    """`value` over the outer turn's usage rows, one per request it made."""
    ref = (
        func.jsonb_array_elements(TurnOutcome.usage_refs)
        .table_valued(column("value", JSONB))
        .alias("ref")
    )
    return (
        select(value)
        .select_from(ref)
        .join(
            UsageEvent,
            (UsageEvent.managed_session_id == ref.c.value["session_id"].astext)
            & (UsageEvent.event_id == ref.c.value["event_id"].astext),
        )
        .where(UsageEvent.tenant_id == TurnOutcome.tenant_id)
        .correlate(TurnOutcome)
    )


def _filters(
    tenant_id: UUID,
    since: datetime,
    channel_id: str | None,
    origin: UsageOrigin | None,
    until: datetime | None = None,
    account_id: UUID | None = None,
) -> list[ColumnElement[bool]]:
    filters: list[ColumnElement[bool]] = [
        TurnOutcome.tenant_id == tenant_id,
        TurnOutcome.started_at >= since,
    ]
    if until is not None:
        filters.append(TurnOutcome.started_at < until)
    if account_id is not None:
        filters.append(TurnOutcome.account_id == account_id)
    if channel_id is not None:
        filters.append(TurnOutcome.channel_id == channel_id)
    if origin == WORKFLOW:
        lanes = select(WorkflowLane.session_id).where(
            WorkflowLane.tenant_id == tenant_id, WorkflowLane.session_id.is_not(None)
        )
        filters.append(TurnOutcome.session_id.in_(lanes))
    elif origin is not None:
        filters.append(TurnOutcome.origin == origin)
    return filters


async def list_turn_usage(
    session: AsyncSession,
    *,
    tenant_id: UUID,
    since: datetime,
    channel_id: str | None = None,
    origin: UsageOrigin | None = None,
    limit: int = 100,
    account_id: UUID | None = None,
    priced_only: bool = False,
) -> list[TurnUsageRow]:
    """Recent turns, newest first; `account_id` narrows to one person's, `priced_only` to
    those that recorded a cost."""
    if not 1 <= limit <= 1000:
        raise ValueError("limit must be between 1 and 1000")
    extra = [turn_cost().is_not(None)] if priced_only else []
    stmt = (
        select(
            *(c for c in TurnOutcome.__table__.c if c.name not in ("cost_usd", "unpriced_calls")),
            turn_cost().label("cost_usd"),
            turn_unpriced().label("unpriced_calls"),
            marked_calls(UsageEvent.estimated).label("estimated_calls"),
            marked_calls(UsageEvent.capped).label("capped_calls"),
        )
        .where(*_filters(tenant_id, since, channel_id, origin, account_id=account_id), *extra)
        .order_by(TurnOutcome.started_at.desc(), TurnOutcome.id)
        .limit(limit)
    )
    rows = (await session.execute(stmt)).mappings()
    shown = {"origin": WORKFLOW} if origin == WORKFLOW else {}
    return [TurnUsageRow.model_validate(dict(row) | shown) for row in rows]


async def usage_by_channel(
    session: AsyncSession,
    *,
    tenant_id: UUID,
    since: datetime,
    channel_id: str | None = None,
    origin: UsageOrigin | None = None,
    until: datetime | None = None,
) -> list[ChannelUsageRow]:
    # Workflow turns are stored as `routine`: group by channel only and name the origin after.
    keys = (TurnOutcome.platform, TurnOutcome.channel_id)
    keys += () if origin == WORKFLOW else (TurnOutcome.origin,)
    known_cost = func.coalesce(func.sum(turn_cost()), 0)
    unknown_cost = func.count().filter(turn_cost().is_(None))
    stmt = (
        select(
            *keys,
            func.count().label("turns"),
            func.count(TurnOutcome.model_calls).label("measured_turns"),
            func.coalesce(func.sum(TurnOutcome.input_tokens), 0).label("input_tokens"),
            func.coalesce(func.sum(TurnOutcome.output_tokens), 0).label("output_tokens"),
            func.coalesce(func.sum(TurnOutcome.cache_read_input_tokens), 0).label(
                "cache_read_input_tokens"
            ),
            func.coalesce(func.sum(TurnOutcome.cache_creation_input_tokens), 0).label(
                "cache_creation_input_tokens"
            ),
            func.coalesce(func.sum(TurnOutcome.model_calls), 0).label("model_calls"),
            case((unknown_cost > 0, None), else_=known_cost).label("cost_usd"),
            known_cost.label("known_cost_usd"),
            func.coalesce(func.sum(turn_unpriced()), 0).label("unpriced_calls"),
            func.coalesce(func.sum(marked_calls(UsageEvent.estimated)), 0).label("estimated_calls"),
            func.coalesce(func.sum(marked_calls(UsageEvent.capped)), 0).label("capped_calls"),
        )
        .where(*_filters(tenant_id, since, channel_id, origin, until=until))
        .group_by(*keys)
        .order_by(*keys)
    )
    rows = (await session.execute(stmt)).mappings()
    named = {"origin": WORKFLOW} if origin == WORKFLOW else {}
    return [ChannelUsageRow.model_validate(dict(row) | named) for row in rows]
