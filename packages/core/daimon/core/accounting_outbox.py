"""Host usage accounting composed in the caller's AsyncSession transaction.

The default M0 live recorder remains unchanged. Neutral backends use
record_observation_usage, or apply_usage_outbox to drain durable pending rows
after a restart. Callers bind the event's tenant, attribution, rates and markup
and billing grain, retaining that context across revisions. Nothing here commits
a transaction.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal, localcontext
from typing import Literal

from daimon.core.pricing import (
    ModelRates,
    ProviderPrice,
    awaits_cache_write_rate,
    dated_by_list,
    provider_cost_of,
    provider_usage_tokens,
    tariff_at,
    uncached_input_tokens,
    unreported_cache_writes,
    usage_tokens,
)
from daimon.core.stores import (
    accounting_outbox,
    mux_state,
    tenant_ledger,
    usage_events,
    web_search_usage,
    workflow_runs,
)
from daimon.core.tenant_balance import debit_amount
from daimon.core.usage_recording import TurnLedgerReason
from mux.contracts.usage import UsageObservation
from mux.errors import ScopeViolation
from mux.profiles import accounting_mode_for
from mux.state.usage_ledger import AppliedUsage, OutboxRow, UsageRevisionConflict
from sqlalchemy.ext.asyncio import AsyncSession

type BillingGrain = Literal["model_request", "turn", "session"]


def _effective(applied: AppliedUsage) -> UsageObservation:
    return applied.observation.model_copy(update=dict(applied.tokens))


def _amount(applied: AppliedUsage | None, rates: ModelRates | None, markup: Decimal) -> Decimal:
    if applied is None or rates is None:
        return Decimal("0.000000")
    observation = _effective(applied)
    uncached = uncached_input_tokens(observation)
    # Unknown stages stay unknown in the durable snapshots. Price each known
    # disjoint stage once; inclusive input cannot price uncached units until
    # both cache subsets are known. Keep the legacy float operation order.
    cost = (
        (uncached * rates.input / 1_000_000 if uncached is not None else 0.0)
        + (
            observation.output_tokens * rates.output / 1_000_000
            if observation.output_tokens is not None
            else 0.0
        )
        + (
            observation.input_cache_write_tokens * rates.cache_write / 1_000_000
            if observation.input_cache_write_tokens is not None
            else 0.0
        )
        + (
            observation.input_cached_tokens * rates.cache_read / 1_000_000
            if observation.input_cached_tokens is not None
            else 0.0
        )
    )
    return debit_amount(cost, markup=markup)


async def _search_tally(
    session: AsyncSession, observation: UsageObservation, price: ProviderPrice
) -> usage_events.SearchTally:
    """The observation's searches, claiming free ones for searches no revision counted yet.

    Runs under load_revisions' observation lock after the revision's outbox claim,
    so a replayed or retried revision claims nothing twice. Claims follow the most
    searches any revision reported, so a lower revision never claims them again.
    """
    rate = price.web_search
    searches = observation.web_searches
    if rate is None or not rate.free_monthly:
        return usage_events.SearchTally(searches, 0, searches)
    prior = await usage_events.web_search_tally(session, observation)
    counted, free = prior.counted, prior.free
    if searches > counted:
        free += await web_search_usage.claim(
            session,
            provider=observation.session.provider,
            account_scope_id=observation.session.account_scope_id,
            pool=rate.pool,
            # The month the provider ran the work, not when a late read or replay saw it.
            at=observation.occurred_at or observation.observed_at,
            searches=searches - counted,
            free_monthly=rate.free_monthly,
        )
        counted = searches
    return usage_events.SearchTally(counted, free, max(0, searches - free))


async def apply_usage_outbox(
    session: AsyncSession,
    row: OutboxRow,
    *,
    tenant_id: uuid.UUID | None,
    platform_user_id: str | None,
    pricing: ModelRates | None,
    markup: Decimal = Decimal("1"),
    reason: TurnLedgerReason = "turn_debit",
    channel_id: str | None = None,
    billing_grain: BillingGrain = "model_request",
    provider_price: ProviderPrice | None = None,
    infrastructure_usd: Decimal | None = None,
    agent_id: str | None = None,
) -> bool:
    """Claim, project and debit one durable revision atomically. True if claimed.

    The caller selects one billing grain, retaining it across revisions.
    Covered aggregates remain durable without charging their covered leaves
    again. Unresolved coverage and a mismatched grain fail before claiming.
    DM exemption is host-owned. A rollback reopens the outbox claim along with
    rolling back both host writes, so a restarted worker can apply it once.
    """
    if tenant_id is None:
        return False
    if not session.in_transaction():
        raise ValueError("accounting requires a caller-owned transaction")
    revisions = await accounting_outbox.load_revisions(session, row, tenant_id=tenant_id)
    if accounting_mode_for(row.observation.session.provider).settles_natively:
        await accounting_outbox.check_provider_ingest(
            session, row.binding_id, row.observation, tenant_id=tenant_id
        )
    observation = revisions.current.observation
    if observation.session.kind != "session":
        raise ValueError("usage requires a session reference")
    if observation.session.tenant_id not in (None, str(tenant_id)):
        raise ScopeViolation(observation.id, "usage observation belongs to another tenant")
    if observation.covers:
        if not await accounting_outbox.check_covered_usage(
            session,
            row,
            tenant_id=tenant_id,
            billing_grain=billing_grain,
            require_settled=accounting_mode_for(observation.session.provider).settles_natively,
        ):
            return False
    elif observation.grain != billing_grain:
        raise ValueError(
            "usage requires the caller's configured billing grain or explicit coverage"
        )
    current = _effective(revisions.current)
    # Usage at a listed, dated tariff is priced and dated at one time (`usage_date`) and charged
    # to one person and channel (`billed_to`), whenever and by whom it is settled; the caller's
    # price only says which model. Any other price stands as given, for the caller's person and
    # channel: its entry has its first reading's time, and its usage row the time it is stored.
    priced = observation
    listed_at: datetime | None = None
    if provider_price is not None and dated_by_list(provider_price):
        listed_at = await accounting_outbox.usage_date(
            session, row, first_read=revisions.occurred_at, tenant_id=tenant_id
        )
        provider_price = tariff_at(provider_price.model, listed_at)
        priced = observation.model_copy(update={"observed_at": listed_at})
        platform_user_id, channel_id = await accounting_outbox.billed_to(
            session,
            row,
            tenant_id=tenant_id,
            platform_user_id=platform_user_id,
            channel_id=channel_id,
        )
    actual: Decimal | None = None
    settled = Decimal(0)
    exact_amount: Decimal | None = None
    # A host-admitted tariff lives only in its receipt: the row keeps what it settled at.
    settled_usd: Decimal | None = None
    searches = usage_events.SearchTally()
    first_exact_settlement = False
    if (
        not observation.covers
        and accounting_mode_for(observation.session.provider).settles_natively
    ):
        if provider_price is None or awaits_cache_write_rate(observation, provider_price):
            return False  # persist unknown pricing for post-run reconciliation
        latest, settled = await accounting_outbox.settled_amount(
            session, row, tenant_id=tenant_id, channel_id=channel_id
        )
        first_exact_settlement = latest == 0
        if latest > observation.revision:
            return await mux_state.mark_outbox_applied(session, row)
        # Searches are priced once the claim below says which were free.
        actual = provider_cost_of(
            priced, provider_price, infrastructure_usd=infrastructure_usd, paid_web_searches=0
        )
        if actual is None or (
            # The usage row holds the search tally, and is written only with its counts.
            observation.web_searches and provider_usage_tokens(observation, provider_price) is None
        ):
            return False  # durable pending, not a zero charge or released hold
        await accounting_outbox.check_provider_grain(session, row, tenant_id=tenant_id)
    if not await mux_state.mark_outbox_applied(session, row):
        return False
    if actual is not None:
        if observation.final:
            # A final settlement replaces older revisions; before it they keep the re-read alive.
            await mux_state.close_superseded_outbox(session, row)
        assert provider_price is not None
        searches = await _search_tally(session, observation, provider_price)
        # Priced whole: a reported cost already includes the searches it caps.
        billed = provider_cost_of(
            priced,
            provider_price,
            infrastructure_usd=infrastructure_usd,
            paid_web_searches=searches.paid,
        )
        assert billed is not None
        if provider_price.admitted_on is not None:
            settled_usd = billed
        with localcontext() as context:
            context.prec = 80
            exact_amount = (billed * markup).quantize(Decimal("0.000001")) - settled
    if observation.covers:
        return True
    if observation.model is None:
        raise ValueError("a billable usage observation requires a model")
    projection = (
        observation
        if accounting_mode_for(observation.session.provider).settles_natively
        else current
    )
    # A workflow step's provider session: its usage and spend belong to the run.
    work = await workflow_runs.work_of_session(
        session, tenant_id=tenant_id, session_id=observation.session.id, at=revisions.occurred_at
    )
    was_estimated = work is not None and await usage_events.is_estimated(session, observation)
    await usage_events.project_revision(
        session,
        tenant_id=tenant_id,
        platform_user_id=platform_user_id,
        observation=projection,
        initial=revisions.prior is None,
        channel_id=channel_id,
        projected_tokens=provider_usage_tokens(projection, provider_price)
        if provider_price is not None
        else None,
        agent_id=agent_id,
        searches=searches,
        workflow_run_id=work[0] if work else None,
        workflow_step_id=work[1] if work else None,
        settled_usd=settled_usd,
        occurred_at=listed_at,
    )
    amount = (
        exact_amount
        if exact_amount is not None
        else (
            _amount(revisions.current, pricing, markup) - _amount(revisions.prior, pricing, markup)
        )
    )
    key = (
        f"turn:{observation.session.id}:{observation.id}"
        if row.revision == 1
        else f"adjust:{row.binding_id}:{row.observation_id}:{row.revision}"
    )
    await accounting_outbox.check_ledger_key(
        session,
        key=key,
        tenant_id=tenant_id,
        channel_id=channel_id,
        allow_legacy=row.revision == 1,
    )
    if (
        amount != 0
        or first_exact_settlement
        or (row.revision == 1 and usage_tokens(current) is not None)
    ):
        await tenant_ledger.insert_entry(
            session,
            tenant_id=tenant_id,
            delta_usd=-amount,
            reason=reason,
            idempotency_key=key,
            channel_id=channel_id,
            occurred_at=listed_at or revisions.occurred_at,
            estimate="cache_writes_unreported"
            if exact_amount is not None
            and provider_price is not None
            and unreported_cache_writes(observation, provider_price)
            else None,
        )
    if work is not None:
        # The run's figures follow each revision, and count the requests still estimated.
        estimates = await usage_events.is_estimated(session, observation) - was_estimated
        if amount or estimates:
            await workflow_runs.add_cost(
                session,
                run_id=work[0],
                step_id=work[1],
                attempt_id=work[2],
                cost_usd=amount,
                estimates=estimates,
            )
    return True


async def record_observation_usage(
    session: AsyncSession,
    *,
    binding_id: str,
    observation: UsageObservation,
    tenant_id: uuid.UUID | None,
    platform_user_id: str | None,
    pricing: ModelRates | None,
    markup: Decimal = Decimal("1"),
    reason: TurnLedgerReason = "turn_debit",
    channel_id: str | None = None,
    billing_grain: BillingGrain = "model_request",
    provider_price: ProviderPrice | None = None,
    infrastructure_usd: Decimal | None = None,
    agent_id: str | None = None,
) -> bool:
    """Record neutral usage and apply its outbox in the same host transaction."""
    if tenant_id is None:
        return False
    if not session.in_transaction():
        raise ValueError("accounting requires a caller-owned transaction")
    if accounting_mode_for(observation.session.provider).settles_natively:
        await accounting_outbox.check_provider_ingest(
            session, binding_id, observation, tenant_id=tenant_id
        )
    row = await mux_state.record_usage(
        session, binding_id, observation, platform_user_id=platform_user_id, channel_id=channel_id
    )
    if row is None and accounting_mode_for(observation.session.provider).settles_natively:
        row = await accounting_outbox.pending_revision(
            session, binding_id, observation.id, observation.revision
        )
        refresh = {"observed_at", "occurred_at", "native_revision"}
        if row is not None and row.observation.model_dump(
            exclude=refresh
        ) != observation.model_dump(exclude=refresh):
            raise UsageRevisionConflict(observation.id, observation.revision)
    if row is None:
        return False
    return await apply_usage_outbox(
        session,
        row,
        tenant_id=tenant_id,
        platform_user_id=platform_user_id,
        pricing=pricing,
        markup=markup,
        reason=reason,
        channel_id=channel_id,
        billing_grain=billing_grain,
        provider_price=provider_price,
        infrastructure_usd=infrastructure_usd,
        agent_id=agent_id,
    )
