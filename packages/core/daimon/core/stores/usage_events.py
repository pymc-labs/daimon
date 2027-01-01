"""Per-turn usage events store. BILL-01.

Cost is computed at read time against MODEL_PRICING, and provider models against
the dated tariff they settled at — repricing is a query change, no backfill
needed. A self-hosted request, priced from the tariff admitted with its turn,
keeps the cost it settled at instead. Writes are idempotent on
(managed_session_id, event_id) so SSE replay is a no-op.

Per `guideline:architecture` Error Propagation: this module does NOT
swallow exceptions — the cma predecessor's `try/except: log; return` pattern
is dropped.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from typing import Any, cast

from daimon.core._models import TurnOutcome, UsageEvent
from daimon.core.pricing import (
    AGENT_WEB_SEARCH_USD,
    LONG_CONTEXT_PROMPT_TOKENS,
    MODEL_PRICING,
    PROVIDER_PRICED_INPUT_LIMITS,
    LegacyUsage,
    ProviderPrice,
    UsageTokens,
    cost_of_bucket,
    provider_cost_of_bucket,
    tariff_at,
    usage_tokens,
)
from daimon.core.stores.domain import UsageEventRow
from mux.contracts.usage import UsageObservation
from mux.errors import ScopeViolation
from sqlalchemy import (
    ColumnElement,
    Date,
    Select,
    String,
    case,
    delete,
    exists,
    func,
    literal,
    or_,
    select,
    tuple_,
    update,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute


@dataclass(frozen=True)
class SearchTally:
    """A usage row's web searches.

    `counted` is the most any revision reported, all counted against the free
    allowance; `free` is how many of those it covered; `paid` is the latest
    revision's billed searches.
    """

    counted: int = 0
    free: int = 0
    paid: int = 0


def _dated(occurred_at: datetime | None) -> dict[str, datetime]:
    """The row's own time, or nothing: the database then stamps when it is stored."""
    return {} if occurred_at is None else {"occurred_at": occurred_at}


async def record(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform_user_id: str | None,
    managed_session_id: str,
    model: str,
    model_usage: LegacyUsage | None = None,
    observation: UsageObservation | None = None,
    event_id: str,
    channel_id: str | None = None,
    agent_id: str | None = None,
    paid_web_searches: int = 0,
    workflow_run_id: uuid.UUID | None = None,
    workflow_step_id: uuid.UUID | None = None,
    settled_usd: Decimal | None = None,
    capped: bool = False,
    occurred_at: datetime | None = None,
) -> bool:
    """Insert one usage row idempotently on (managed_session_id, event_id); True if new.

    `agent_id` is the agent whose turn or tool call spent it; None when unknown.
    `workflow_run_id`/`workflow_step_id` tag a workflow lane's model call.
    `paid_web_searches` is the row's billed searches, none of them free. `settled_usd` as in
    `project_revision`; `capped` as in `mark_capped`. `occurred_at` is when the usage was
    observed, whose day's tariff prices the row; the time it is stored when not given."""
    if observation is not None:
        if model_usage is not None:
            raise ValueError("supply either an observation or legacy usage")
        model_usage = usage_tokens(observation)
    if model_usage is None:
        raise ValueError("usage rows require all four reported token stages")
    stmt = (
        pg_insert(UsageEvent)
        .values(
            tenant_id=tenant_id,
            platform_user_id=platform_user_id,
            managed_session_id=managed_session_id,
            model=model,
            input_tokens=model_usage.input_tokens,
            output_tokens=model_usage.output_tokens,
            cache_creation_input_tokens=model_usage.cache_creation_input_tokens,
            cache_read_input_tokens=model_usage.cache_read_input_tokens,
            event_id=event_id,
            channel_id=channel_id,
            agent_id=agent_id,
            web_searches=paid_web_searches,
            paid_web_searches=paid_web_searches,
            workflow_run_id=workflow_run_id,
            workflow_step_id=workflow_step_id,
            settled_usd=settled_usd,
            capped=capped,
            **_dated(occurred_at),
        )
        .on_conflict_do_nothing(
            index_elements=["managed_session_id", "event_id"],
        )
        .returning(UsageEvent.id)
    )
    inserted = await session.scalar(stmt)
    await session.flush()
    return inserted is not None


async def mark_capped(
    session: AsyncSession, *, tenant_id: uuid.UUID, event_id: str, capped: bool
) -> None:
    """Mark a request's row billed at its bound, not the cost its gateway reported
    (`UsageEvent.capped`), or clear the mark when a later revision is within it."""
    await session.execute(
        update(UsageEvent)
        .where(UsageEvent.tenant_id == tenant_id, UsageEvent.event_id == event_id)
        .values(capped=capped)
    )


async def is_estimated(session: AsyncSession, observation: UsageObservation) -> bool:
    """Whether a request's usage row bills it at an estimate (`UsageEvent.estimated`)."""
    return bool(
        await session.scalar(
            select(UsageEvent.estimated).where(
                UsageEvent.managed_session_id == observation.session.id,
                UsageEvent.event_id == observation.id,
            )
        )
    )


async def project_revision(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform_user_id: str | None,
    observation: UsageObservation,
    initial: bool,
    channel_id: str | None,
    projected_tokens: UsageTokens | None = None,
    agent_id: str | None = None,
    searches: SearchTally | None = None,
    workflow_run_id: uuid.UUID | None = None,
    workflow_step_id: uuid.UUID | None = None,
    settled_usd: Decimal | None = None,
    occurred_at: datetime | None = None,
) -> None:
    """Project complete effective counts, preserving the original row identity.

    `workflow_run_id`/`workflow_step_id` tag a provider workflow lane's first revision.
    `settled_usd` is the revision's whole cost before markup when no table can price the
    row again (`UsageEvent.settled_usd`); it replaces the previous revision's.
    `occurred_at` dates usage at a listed tariff as its ledger entry is: spend reads price
    the row on that day, as its debit was. A newer revision sets it again, so a row once
    dated when it was stored then reads as it was debited. Without it the row keeps the
    time it is stored.

    The row also keeps `searches`, which `web_search_tally` reads back. An older
    revision still records the searches it counted against the allowance.

    Partial measurements live only in the neutral store: legacy integer columns
    cannot represent unknown. An older pending row may still debit its delta,
    but never rewinds the latest projected counts.
    """
    if observation.model is None:
        raise ValueError("a billable usage observation requires a model")
    model = observation.model.id
    searches = searches or SearchTally()
    tokens = projected_tokens if projected_tokens is not None else usage_tokens(observation)
    where = (
        UsageEvent.managed_session_id == observation.session.id,
        UsageEvent.event_id == observation.id,
    )

    def check(existing: UsageEvent) -> None:
        if (
            existing.tenant_id != tenant_id
            or existing.platform_user_id != platform_user_id
            or existing.channel_id != channel_id
            or existing.model != model
        ):
            raise ScopeViolation(observation.id, "usage row belongs to another billing context")
        if (
            initial
            and (
                existing.observation_revision is None
                or existing.observation_revision <= observation.revision
            )
            and (
                observation.revision != 1
                or tokens is None
                or (
                    existing.input_tokens,
                    existing.output_tokens,
                    existing.cache_creation_input_tokens,
                    existing.cache_read_input_tokens,
                )
                != (
                    tokens.input_tokens,
                    tokens.output_tokens,
                    tokens.cache_creation_input_tokens,
                    tokens.cache_read_input_tokens,
                )
            )
        ):
            raise ValueError("historical usage must be adopted from its unchanged first revision")

    if tokens is None:
        existing = await session.scalar(select(UsageEvent).where(*where).with_for_update())
        if existing is not None:
            check(existing)
        return
    values = dict(
        input_tokens=tokens.input_tokens,
        output_tokens=tokens.output_tokens,
        cache_creation_input_tokens=tokens.cache_creation_input_tokens,
        cache_read_input_tokens=tokens.cache_read_input_tokens,
        observation_revision=observation.revision,
        web_searches=searches.counted,
        free_web_searches=searches.free,
        paid_web_searches=searches.paid,
        settled_usd=settled_usd,
        estimated=observation.estimated,
    )
    inserted = await session.scalar(
        pg_insert(UsageEvent)
        .values(
            tenant_id=tenant_id,
            platform_user_id=platform_user_id,
            managed_session_id=observation.session.id,
            model=model,
            event_id=observation.id,
            channel_id=channel_id,
            agent_id=agent_id,
            workflow_run_id=workflow_run_id,
            workflow_step_id=workflow_step_id,
            **_dated(occurred_at),
            **values,
        )
        .on_conflict_do_nothing(index_elements=["managed_session_id", "event_id"])
        .returning(UsageEvent.id)
    )
    if inserted is not None:
        return
    # Read after the insert has waited for any concurrent legacy writer. Lock
    # and validate before updating, including a historical baseline adoption.
    existing = await session.scalar(select(UsageEvent).where(*where).with_for_update())
    assert existing is not None
    check(existing)
    if (
        existing.observation_revision is None
        or existing.observation_revision < observation.revision
    ):
        # Adopting a historical row is no correction: it keeps its date.
        dated = {} if existing.observation_revision is None else _dated(occurred_at)
        await session.execute(update(UsageEvent).where(*where).values(**dated, **values))
    elif searches.counted > existing.web_searches:
        await session.execute(
            update(UsageEvent)
            .where(*where)
            .values(web_searches=searches.counted, free_web_searches=searches.free)
        )


async def web_search_tally(session: AsyncSession, observation: UsageObservation) -> SearchTally:
    """The searches the observation's row settled; zeros before its first.

    Locks the row, so the caller's next revision builds on the latest tally.
    """
    row = (
        await session.execute(
            select(
                UsageEvent.web_searches, UsageEvent.free_web_searches, UsageEvent.paid_web_searches
            )
            .where(
                UsageEvent.managed_session_id == observation.session.id,
                UsageEvent.event_id == observation.id,
            )
            .with_for_update()
        )
    ).first()
    if row is None:
        return SearchTally()
    return SearchTally(row.web_searches, row.free_web_searches, row.paid_web_searches)


async def list_event_ids_for_session(
    session: AsyncSession, *, managed_session_id: str
) -> frozenset[str]:
    """Event ids already recorded for one managed session (unique-key index scan)."""
    result = await session.execute(
        select(UsageEvent.event_id).where(UsageEvent.managed_session_id == managed_session_id)
    )
    return frozenset(result.scalars().all())


async def recorded_among(
    session: AsyncSession, *, managed_session_id: str, event_ids: Sequence[str]
) -> frozenset[str]:
    """Which of `event_ids` already have a usage row for the session."""
    if not event_ids:
        return frozenset()
    result = await session.execute(
        select(UsageEvent.event_id).where(
            UsageEvent.managed_session_id == managed_session_id,
            UsageEvent.event_id.in_(event_ids),
        )
    )
    return frozenset(result.scalars().all())


async def cost_of_events(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    managed_session_id: str,
    event_ids: Sequence[str],
) -> tuple[float, bool]:
    """The recorded cost before markup of a session's `event_ids`, and whether it holds an
    estimate."""
    marked: set[str | None] = set()
    costs = await _costs_by(
        session,
        None,
        UsageEvent.tenant_id == tenant_id,
        UsageEvent.managed_session_id == managed_session_id,
        UsageEvent.event_id.in_(event_ids),
        estimated=marked,
    )
    return sum(costs.values(), 0.0), bool(marked)


async def _select_rows(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform_user_id: str | None = None,
    since: datetime | None = None,
) -> Sequence[UsageEventRow]:
    stmt: Select[tuple[UsageEvent]] = select(UsageEvent).where(UsageEvent.tenant_id == tenant_id)
    if platform_user_id is not None:
        stmt = stmt.where(UsageEvent.platform_user_id == platform_user_id)
    if since is not None:
        stmt = stmt.where(UsageEvent.occurred_at >= since)
    result = await session.execute(stmt)
    return [UsageEventRow.model_validate(r, from_attributes=True) for r in result.scalars().all()]


async def list_for_tenant(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform_user_id: str | None = None,
    since: datetime | None = None,
) -> Sequence[UsageEventRow]:
    """Public row-list read (e.g. test assertions on individual event fields)."""
    return await _select_rows(
        session, tenant_id=tenant_id, platform_user_id=platform_user_id, since=since
    )


def _long_prompt() -> ColumnElement[bool]:
    """Whether one row's prompt crossed its model's long-context threshold.

    A provider model's threshold is its tariff's priced input limit; every other
    model's is LONG_CONTEXT_PROMPT_TOKENS.
    """
    limits = {model: n for model, n in PROVIDER_PRICED_INPUT_LIMITS.items() if n is not None}
    threshold = case(limits, value=UsageEvent.model, else_=LONG_CONTEXT_PROMPT_TOKENS)
    prompt = (
        UsageEvent.input_tokens
        + UsageEvent.cache_creation_input_tokens
        + UsageEvent.cache_read_input_tokens
    )
    # A tiered provider model's observation row is a turn total (the OpenAI meter),
    # settled at the base rates whatever its size (`provider_cost_of`).
    aggregate = UsageEvent.model.in_(limits) & UsageEvent.observation_revision.is_not(None)
    return case((aggregate, False), else_=prompt > threshold).label("long_prompt")


def _tariff_day() -> ColumnElement[date | None]:
    """The UTC day a provider model's row is priced on; NULL for list-priced models.

    Provider tariffs are dated, so their rows are bucketed per day.
    """
    day = func.date(func.timezone("UTC", UsageEvent.occurred_at), type_=Date)
    return case(dict.fromkeys(PROVIDER_PRICED_INPUT_LIMITS, day), value=UsageEvent.model).label(
        "tariff_day"
    )


def _bucket_cost(
    model: str, day: date | None, usage: UsageTokens, *, long_prompt: bool, paid_searches: int
) -> float:
    """One table-priced bucket's cost before markup, as the ledger debited it; unpriced
    tokens add 0.

    Paid searches are priced at the model's search rate (Claude's for list-priced
    models), as their debit was, whether or not the tokens are priced.
    """
    if day is None:
        tokens = cost_of_bucket(usage, MODEL_PRICING.get(model), long_prompt=long_prompt) or 0.0
        return tokens + float(paid_searches * AGENT_WEB_SEARCH_USD)
    price = tariff_at(model, datetime.combine(day, time.min, UTC))
    return listed_bucket_cost(price, usage, long_prompt=long_prompt, paid_searches=paid_searches)


def listed_bucket_cost(
    price: ProviderPrice | None, usage: UsageTokens, *, long_prompt: bool, paid_searches: int
) -> float:
    """`_bucket_cost` at a listed tariff; None, for a day without one, prices nothing."""
    cost = None if price is None else provider_cost_of_bucket(usage, price, long_prompt=long_prompt)
    searches = (
        paid_searches * price.web_search.usd
        if price is not None and price.web_search is not None
        else 0
    )
    return float((cost or 0) + searches)


async def _costs_by_keys(
    session: AsyncSession,
    keys: Sequence[ColumnElement[Any] | InstrumentedAttribute[Any]],
    *where: ColumnElement[bool],
    estimated: set[tuple[Any, ...]] | None = None,
) -> dict[tuple[Any, ...], float]:
    """Spend of the matching rows by the `keys` columns (one empty-tuple total without any);
    the keys whose spend holds an estimate go into `estimated`, when given.

    Priced per (model, long-prompt tier, tariff day) bucket: cost is linear in each
    token count within a bucket, so summing tokens in SQL and pricing each bucket once
    equals pricing every row, without loading a window's worth of rows on the per-turn
    cap gate. Buckets must not merge tiers: summing first would push short requests
    into the long tier. Rows that kept their settled cost (`UsageEvent.settled_usd`) form
    their own buckets and count at it.
    """
    long_prompt, day = _long_prompt(), _tariff_day()
    settled = UsageEvent.settled_usd.is_not(None).label("settled")
    groups: list[ColumnElement[Any] | InstrumentedAttribute[Any]] = [
        UsageEvent.model,
        long_prompt,
        day,
        settled,
        *keys,
    ]
    stmt = (
        select(
            *groups,
            func.sum(UsageEvent.input_tokens).label("in_tok"),
            func.sum(UsageEvent.output_tokens).label("out_tok"),
            func.sum(UsageEvent.cache_creation_input_tokens).label("cw_tok"),
            func.sum(UsageEvent.cache_read_input_tokens).label("cr_tok"),
            func.sum(UsageEvent.paid_web_searches).label("paid_ws"),
            func.sum(UsageEvent.settled_usd).label("settled_usd"),
            func.bool_or(UsageEvent.estimated).label("any_estimated"),
        )
        .where(*where)
        .group_by(*groups)
    )
    costs: dict[tuple[Any, ...], float] = {}
    for row in (await session.execute(stmt)).all():
        usage = UsageTokens(
            input_tokens=int(row.in_tok or 0),
            output_tokens=int(row.out_tok or 0),
            cache_creation_input_tokens=int(row.cw_tok or 0),
            cache_read_input_tokens=int(row.cr_tok or 0),
        )
        name = tuple(row[4 : 4 + len(keys)])
        cost = (
            float(row.settled_usd)
            if row.settled
            else _bucket_cost(
                row.model,
                row.tariff_day,
                usage,
                long_prompt=bool(row.long_prompt),
                paid_searches=int(row.paid_ws or 0),
            )
        )
        costs[name] = costs.get(name, 0.0) + cost
        if estimated is not None and row.any_estimated:
            estimated.add(name)
    return costs


async def _costs_by(
    session: AsyncSession,
    key: InstrumentedAttribute[str | None] | None,
    *where: ColumnElement[bool],
    estimated: set[str | None] | None = None,
) -> dict[str | None, float]:
    """Spend of the matching rows by `key` (all under None without one); see `_costs_by_keys`."""
    marked: set[tuple[Any, ...]] = set()
    costs = await _costs_by_keys(session, [] if key is None else [key], *where, estimated=marked)
    if estimated is not None:
        estimated.update(name[0] if name else None for name in marked)
    return {(name[0] if name else None): cost for name, cost in costs.items()}


async def _cost_since(session: AsyncSession, *where: ColumnElement[bool]) -> float:
    """Sum of every matching row's cost."""
    return sum((await _costs_by(session, None, *where)).values(), 0.0)


async def cost_for_user_in_tenant_since(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform_user_id: str,
    since: datetime,
    agent_id: str | None = None,
) -> float:
    """One person's spend since `since`; with `agent_id`, only on that agent."""
    agent_filter = [] if agent_id is None else [UsageEvent.agent_id == agent_id]
    return await _cost_since(
        session,
        UsageEvent.tenant_id == tenant_id,
        UsageEvent.platform_user_id == platform_user_id,
        UsageEvent.occurred_at >= since,
        *agent_filter,
    )


async def cost_for_users_in_tenant_since(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform_user_ids: Collection[str],
    since: datetime,
    agent_id: str | None = None,
) -> float:
    """One person's spend since `since` across every id they spend under."""
    agent_filter = [] if agent_id is None else [UsageEvent.agent_id == agent_id]
    return await _cost_since(
        session,
        UsageEvent.tenant_id == tenant_id,
        UsageEvent.platform_user_id.in_(list(platform_user_ids)),
        UsageEvent.occurred_at >= since,
        *agent_filter,
    )


async def turn_count_for_user_in_tenant_since(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform_user_id: str,
    since: datetime,
) -> int:
    """Distinct managed_session count for (tenant, user) since `since`.

    A "turn" is one managed_session. A single session may produce multiple
    usage_events rows (model-call fan-out); they collapse to one turn.
    """
    stmt = select(func.count(func.distinct(UsageEvent.managed_session_id))).where(
        UsageEvent.tenant_id == tenant_id,
        UsageEvent.platform_user_id == platform_user_id,
        UsageEvent.occurred_at >= since,
    )
    return int((await session.execute(stmt)).scalar_one())


async def cost_for_tenant_since(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    since: datetime,
    until: datetime | None = None,
) -> float:
    """Total tenant spend since `since` (before `until`, when given), including rows
    with no person recorded.

    Those rows were debited too (usage settled after its turn, calls made for no
    one), so the total matches the ledger and the agents add up to it; the
    per-person reads alone leave them out. Reprices in Python at read time.
    """
    return await _cost_since(session, UsageEvent.tenant_id == tenant_id, *_window(since, until))


async def estimated_in_tenant_since(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    since: datetime,
    platform_user_ids: Collection[str] | None = None,
    agent_id: str | None = None,
) -> bool:
    """Whether the tenant's spend since `since` holds an estimate; with `platform_user_ids`,
    only those people's, and with `agent_id`, only that agent's."""
    where = [UsageEvent.tenant_id == tenant_id, UsageEvent.estimated, *_window(since, None)]
    if platform_user_ids is not None:
        where.append(UsageEvent.platform_user_id.in_(list(platform_user_ids)))
    if agent_id is not None:
        where.append(UsageEvent.agent_id == agent_id)
    return bool((await session.execute(select(exists().where(*where)))).scalar())


async def turn_count_for_tenant_since(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    since: datetime,
    until: datetime | None = None,
) -> int:
    """Distinct managed_session count for the tenant since `since`.

    Counts rows with no person recorded, as `cost_for_tenant_since` does.
    """
    stmt = select(func.count(func.distinct(UsageEvent.managed_session_id))).where(
        UsageEvent.tenant_id == tenant_id, *_window(since, until)
    )
    return int((await session.execute(stmt)).scalar_one())


def _window(since: datetime, until: datetime | None) -> list[ColumnElement[bool]]:
    """`occurred_at` from `since`, up to but not including `until` when given."""
    window = [UsageEvent.occurred_at >= since]
    if until is not None:
        window.append(UsageEvent.occurred_at < until)
    return window


async def costs_by_user_in_tenant_since(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    since: datetime,
    until: datetime | None = None,
    estimated: set[str | None] | None = None,
) -> dict[str, float]:
    """Per-user spend for a tenant since `since` (before `until`, when given); users whose
    spend holds an estimate go into `estimated`.

    EXCLUDES NULL platform_user_id.

    Pair with `turns_by_user_in_tenant_since` to assemble per-user (cost, turns)
    rows — turn counts cannot be derived from this aggregate without
    double-counting sessions that span multiple models.
    """
    costs = await _costs_by(
        session,
        UsageEvent.platform_user_id,
        UsageEvent.tenant_id == tenant_id,
        UsageEvent.platform_user_id.is_not(None),
        *_window(since, until),
        estimated=estimated,
    )
    return {user_id: cost for user_id, cost in costs.items() if user_id is not None}


async def turns_by_user_in_tenant_since(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    since: datetime,
    until: datetime | None = None,
) -> dict[str, int]:
    """Per-user distinct-session count for a tenant since `since` (before `until`).

    EXCLUDES NULL platform_user_id. GROUP BY platform_user_id ONLY (not by
    model) so sessions spanning multiple models stay collapsed to one turn.
    """
    stmt = (
        select(
            UsageEvent.platform_user_id,
            func.count(func.distinct(UsageEvent.managed_session_id)).label("turns"),
        )
        .where(
            UsageEvent.tenant_id == tenant_id,
            UsageEvent.platform_user_id.is_not(None),
            *_window(since, until),
        )
        .group_by(UsageEvent.platform_user_id)
    )
    result = await session.execute(stmt)
    out: dict[str, int] = {}
    for row in result.all():
        if row.platform_user_id is None:
            continue
        out[row.platform_user_id] = int(row.turns)
    return out


async def delete_all_for_user(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform_user_id: str,
) -> int:
    """GDPR purge. Returns rowcount; never raises on 0.

    `tenant_id` is required: `platform_user_id` is NOT globally unique — Slack
    user ids are workspace-scoped, so `U123` in two workspaces are two different
    humans. Deleting without a tenant filter would erase another tenant's rows.
    """
    result = await session.execute(
        delete(UsageEvent).where(
            UsageEvent.tenant_id == tenant_id,
            UsageEvent.platform_user_id == platform_user_id,
        )
    )
    rowcount = cast(CursorResult[Any], result).rowcount
    await session.flush()
    return rowcount


async def last_use_in_tenant(session: AsyncSession, *, tenant_id: uuid.UUID) -> datetime | None:
    """When the workspace last used a model, or None when it never did."""
    return (
        await session.execute(
            select(func.max(UsageEvent.occurred_at)).where(UsageEvent.tenant_id == tenant_id)
        )
    ).scalar_one()


async def count_all(session: AsyncSession) -> int:
    """Return the total number of usage_events rows, unscoped by tenant.

    Read-only. Intended for regression tests asserting "no usage_events row
    was written anywhere" (e.g. a CLI path that must never bill) — production
    code should prefer the tenant-scoped helpers above.
    """
    return int((await session.execute(select(func.count()).select_from(UsageEvent))).scalar_one())


async def cost_by_request(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    requests: Collection[tuple[str, str]],
    estimated: set[tuple[str, str]] | None = None,
) -> dict[tuple[str, str], float]:
    """The spend of each (session, event) request in `requests` that has a usage row, priced
    as every spend view prices it; `estimated` gets those holding an estimate."""
    if not requests:
        return {}
    keys = [UsageEvent.managed_session_id, UsageEvent.event_id]
    marked: set[tuple[Any, ...]] = set()
    costs = await _costs_by_keys(
        session,
        keys,
        UsageEvent.tenant_id == tenant_id,
        tuple_(*keys).in_(list(requests)),
        estimated=marked,
    )
    if estimated is not None:
        estimated.update((str(s), str(e)) for s, e in marked)
    return {(str(s), str(e)): cost for (s, e), cost in costs.items()}


async def cost_for_session(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    session_id: str,
    estimated: set[str | None] | None = None,
) -> float:
    """Price one tenant-owned session using the same buckets as the monthly cap; `estimated`
    gets an entry when that cost holds an estimate."""
    costs = await _costs_by(
        session,
        None,
        UsageEvent.tenant_id == tenant_id,
        UsageEvent.managed_session_id == session_id,
        estimated=estimated,
    )
    return sum(costs.values(), 0.0)


async def copy_channel_events(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    channel_id: str,
    to_tenant_id: uuid.UUID,
    platform_user_id: str | None,
    prefix: str,
) -> None:
    """Copy the rows spent on this channel to another tenant under `platform_user_id`, as
    session `{prefix}{session}`, with no channel or agent. An upsert: a later revision of a row
    (the outbox updates rows in place) updates its copy."""
    counts = (
        "model", "input_tokens", "output_tokens", "cache_read_input_tokens",
        "cache_creation_input_tokens", "observation_revision", "web_searches",
        "free_web_searches", "paid_web_searches", "settled_usd", "estimated", "capped",
    )  # fmt: skip
    source = select(
        literal(to_tenant_id).label("tenant_id"),
        UsageEvent.occurred_at,
        literal(platform_user_id, String).label("platform_user_id"),
        (literal(prefix) + UsageEvent.managed_session_id).label("managed_session_id"),
        UsageEvent.event_id,
        *(getattr(UsageEvent, name) for name in counts),
    ).where(UsageEvent.tenant_id == tenant_id, UsageEvent.channel_id == channel_id)
    insert = pg_insert(UsageEvent).from_select(
        ["tenant_id", "occurred_at", "platform_user_id", "managed_session_id", "event_id",
         *counts], source,
    )  # fmt: skip
    await session.execute(
        insert.on_conflict_do_update(
            index_elements=["managed_session_id", "event_id"],
            set_={name: getattr(insert.excluded, name) for name in counts},
        )
    )


async def costs_by_agent_for_user_since(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform_user_id: str,
    since: datetime,
    until: datetime | None = None,
    estimated: set[str | None] | None = None,
) -> dict[str | None, float]:
    """One person's spend since `since`, by agent (provider cost, before markup); agents
    whose spend holds an estimate go into `estimated`."""
    return await _costs_by(
        session,
        UsageEvent.agent_id,
        UsageEvent.tenant_id == tenant_id,
        UsageEvent.platform_user_id == platform_user_id,
        *_window(since, until),
        estimated=estimated,
    )


async def costs_by_agent_in_tenant_since(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    since: datetime,
    until: datetime | None = None,
    estimated: set[str | None] | None = None,
) -> dict[str | None, float]:
    """A tenant's spend since `since`, by agent (provider cost, before markup).

    `None` keys spend no agent was recorded for. Counts rows with no person
    recorded, so the agents add up to `cost_for_tenant_since`. Agents whose spend holds
    an estimate go into `estimated`.
    """
    return await _costs_by(
        session,
        UsageEvent.agent_id,
        UsageEvent.tenant_id == tenant_id,
        *_window(since, until),
        estimated=estimated,
    )


async def _turns_by_agent(
    session: AsyncSession, *where: ColumnElement[bool]
) -> dict[str | None, int]:
    """Distinct managed sessions per agent for the matching rows; None keys unattributed."""
    stmt = (
        select(
            UsageEvent.agent_id,
            func.count(func.distinct(UsageEvent.managed_session_id)).label("turns"),
        )
        .where(*where)
        .group_by(UsageEvent.agent_id)
    )
    return {row.agent_id: int(row.turns) for row in (await session.execute(stmt)).all()}


async def turns_by_agent_for_user_since(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform_user_id: str,
    since: datetime,
    until: datetime | None = None,
) -> dict[str | None, int]:
    """One person's turn count since `since`, by agent; pairs with the cost read."""
    return await _turns_by_agent(
        session,
        UsageEvent.tenant_id == tenant_id,
        UsageEvent.platform_user_id == platform_user_id,
        *_window(since, until),
    )


async def turns_by_agent_in_tenant_since(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    since: datetime,
    until: datetime | None = None,
) -> dict[str | None, int]:
    """A tenant's turn count since `since`, by agent, rows with no person included."""
    return await _turns_by_agent(session, UsageEvent.tenant_id == tenant_id, *_window(since, until))


async def costs_by_user_with_unrecorded_in_tenant_since(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    since: datetime,
    until: datetime | None = None,
    estimated: set[str | None] | None = None,
) -> dict[str | None, float]:
    """A tenant's spend by user since `since` (before `until`); `None` keys spend no
    person was recorded for, so the users add up to `cost_for_tenant_since`. Users whose
    spend holds an estimate go into `estimated`."""
    return await _costs_by(
        session,
        UsageEvent.platform_user_id,
        UsageEvent.tenant_id == tenant_id,
        *_window(since, until),
        estimated=estimated,
    )


async def turns_by_user_with_unrecorded_in_tenant_since(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    since: datetime,
    until: datetime | None = None,
) -> dict[str | None, int]:
    """Distinct sessions per user for a tenant, `None` for spend with no person recorded."""
    stmt = (
        select(
            UsageEvent.platform_user_id,
            func.count(func.distinct(UsageEvent.managed_session_id)).label("turns"),
        )
        .where(UsageEvent.tenant_id == tenant_id, *_window(since, until))
        .group_by(UsageEvent.platform_user_id)
    )
    return {row.platform_user_id: int(row.turns) for row in (await session.execute(stmt)).all()}


#: How long before a window a turn may have started and still spend inside it.
_TURN_START_MARGIN = timedelta(days=1)


def _origin(tenant_id: uuid.UUID, since: datetime) -> ColumnElement[str]:
    """`routine` for rows spent in a session a routine run opened, else `chat`.

    A routine run opens its own session, so the turn outcome that names it says which
    rows are routine spend without a join on the usage refs.
    """
    routine_sessions = select(TurnOutcome.session_id).where(
        TurnOutcome.tenant_id == tenant_id,
        TurnOutcome.origin == "routine",
        TurnOutcome.session_id.is_not(None),
        TurnOutcome.started_at >= since - _TURN_START_MARGIN,
    )
    return case((UsageEvent.managed_session_id.in_(routine_sessions), "routine"), else_="chat")


async def costs_by_channel_in_tenant_since(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    since: datetime,
    until: datetime | None = None,
    estimated: set[tuple[Any, ...]] | None = None,
) -> dict[tuple[str | None, str], float]:
    """A tenant's spend by `(channel_id, origin)`, rows with no channel under `None`.

    Counts every row, as `cost_for_tenant_since` does, so the channels add up to it.
    Keys whose spend holds an estimate go into `estimated`.
    """
    costs = await _costs_by_keys(
        session,
        [UsageEvent.channel_id, _origin(tenant_id, since).label("origin")],
        UsageEvent.tenant_id == tenant_id,
        *_window(since, until),
        estimated=estimated,
    )
    return {(channel, origin): cost for (channel, origin), cost in costs.items()}


async def channel_costs_by_day_agent_user(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    channel_ids: Sequence[str] = (),
    channel_prefix: str | None = None,
    since: datetime,
    estimated: set[tuple[Any, ...]] | None = None,
) -> dict[tuple[date, str | None, str | None], float]:
    """Spend on the channels (or ids under `channel_prefix`) by (UTC day, agent, person);
    the keys whose spend holds an estimate go into `estimated`."""
    places: list[ColumnElement[bool]] = []
    if channel_ids:
        places.append(UsageEvent.channel_id.in_(channel_ids))
    if channel_prefix is not None:
        places.append(UsageEvent.channel_id.startswith(channel_prefix, autoescape=True))
    if not places:
        return {}
    day = func.date(func.timezone("UTC", UsageEvent.occurred_at)).label("spend_day")
    costs = await _costs_by_keys(
        session,
        [day, UsageEvent.agent_id, UsageEvent.platform_user_id],
        UsageEvent.tenant_id == tenant_id,
        or_(*places),
        *_window(since, None),
        estimated=estimated,
    )
    return {(d, agent, user): cost for (d, agent, user), cost in costs.items()}


@dataclass(frozen=True)
class ChannelCostTotals:
    """One channel's raw model cost since two points in time, and when it last spent."""

    month_cost: float
    days_cost: float
    last_at: datetime
    month_estimated: bool = False
    days_estimated: bool = False
    """Whether the cost holds an estimate."""


async def channel_cost_totals(
    session: AsyncSession, *, tenant_id: uuid.UUID, month_start: datetime, days_start: datetime
) -> dict[str, ChannelCostTotals]:
    """Every channel's cost since `month_start` and since `days_start`, from usage rows.

    Only channels with usage since the earlier of the two are returned. Priced like every
    other usage read, so it does not depend on the ledger having a debit.
    """
    since = min(month_start, days_start)
    in_month = (UsageEvent.occurred_at >= month_start).label("in_month")
    in_days = (UsageEvent.occurred_at >= days_start).label("in_days")
    marked: set[tuple[Any, ...]] = set()
    costs = await _costs_by_keys(
        session,
        [UsageEvent.channel_id, in_month, in_days],
        UsageEvent.tenant_id == tenant_id,
        UsageEvent.channel_id.is_not(None),
        *_window(since, None),
        estimated=marked,
    )
    month: dict[str, float] = {}
    days: dict[str, float] = {}
    month_marked = {key[0] for key in marked if key[1]}
    days_marked = {key[0] for key in marked if key[2]}
    for (channel_id, month_flag, days_flag), cost in costs.items():
        month[channel_id] = month.get(channel_id, 0.0) + (cost if month_flag else 0.0)
        days[channel_id] = days.get(channel_id, 0.0) + (cost if days_flag else 0.0)
    latest = await session.execute(
        select(UsageEvent.channel_id, func.max(UsageEvent.occurred_at))
        .where(
            UsageEvent.tenant_id == tenant_id,
            UsageEvent.channel_id.is_not(None),
            *_window(since, None),
        )
        .group_by(UsageEvent.channel_id)
    )
    return {
        channel_id: ChannelCostTotals(
            month.get(channel_id, 0.0),
            days.get(channel_id, 0.0),
            last,
            channel_id in month_marked,
            channel_id in days_marked,
        )
        for channel_id, last in latest.tuples()
        if channel_id is not None
    }


async def turns_by_channel_in_tenant_since(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    since: datetime,
    until: datetime | None = None,
) -> dict[tuple[str | None, str], int]:
    """Distinct sessions per `(channel_id, origin)`; pairs with the cost read."""
    origin = _origin(tenant_id, since).label("origin")
    stmt = (
        select(
            UsageEvent.channel_id,
            origin,
            func.count(func.distinct(UsageEvent.managed_session_id)).label("turns"),
        )
        .where(UsageEvent.tenant_id == tenant_id, *_window(since, until))
        .group_by(UsageEvent.channel_id, origin)
    )
    return {
        (row.channel_id, row.origin): int(row.turns) for row in (await session.execute(stmt)).all()
    }


async def costs_by_day_in_tenant_since(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    since: datetime,
    until: datetime | None = None,
    estimated: set[tuple[Any, ...]] | None = None,
) -> dict[date, float]:
    """A tenant's spend per UTC day (provider cost, before markup); days without use are
    absent. Days whose spend holds an estimate go into `estimated` as `(day,)`."""
    day = func.date(func.timezone("UTC", UsageEvent.occurred_at), type_=Date).label("day")
    costs = await _costs_by_keys(
        session,
        [day],
        UsageEvent.tenant_id == tenant_id,
        *_window(since, until),
        estimated=estimated,
    )
    return {key[0]: cost for key, cost in costs.items()}
