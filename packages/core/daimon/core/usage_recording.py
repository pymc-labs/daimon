"""Per-event usage recording helper.

Callers bind context via `functools.partial(record_turn_usage, ...)` once at
session-create time and pass the resulting callable as `Billed(record=...)`
to `turn.driver.run_turn`'s `billing` parameter, or as the `usage_record`
parameter to `headless_runner.run_turn`. The driver/runner invokes it for
each `span.model_request_end` event.

Per RESEARCH §"SDK Event Shape": the typed SDK event does NOT carry model_id.
The caller resolves it once from `session.agent.model.id`. The neutral path
takes `observation`; the temporary M0 `event` entrypoint converts the SDK
event without provider I/O. Both paths preserve existing stored identities.

Per `guideline:architecture` Error Propagation: exceptions are not
swallowed. A DB failure here IS a turn failure.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Literal

import structlog
from anthropic.types.beta.sessions.beta_managed_agents_agent_tool_result_event import (
    BetaManagedAgentsAgentToolResultEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_agent_tool_use_event import (
    BetaManagedAgentsAgentToolUseEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_span_model_request_end_event import (
    BetaManagedAgentsSpanModelRequestEndEvent,
)
from daimon.core.auxiliary_calls import AuxiliaryPurpose
from daimon.core.model_presets import OPUS, OPUS_FAST
from daimon.core.pricing import (
    AGENT_WEB_SEARCH_USD,
    MODEL_PRICING,
    ModelRates,
    ProviderPrice,
    UsageTokens,
    awaits_cache_write_rate,
    cost_of,
    side_call_rates,
    usage_tokens,
)
from daimon.core.stores import tenant_ledger, usage_events, workflow_runs
from daimon.core.tenant_balance import debit_amount
from daimon.core.usage_compat import event_observation
from mux.contracts.ids import ModelRef, Provider, ResourceRef
from mux.contracts.usage import UsageObservation
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.selfhosted_models import SelfhostedSideCalls

log = structlog.get_logger(__name__)

TurnLedgerReason = Literal["turn_debit", "checkpoint_debit"]
"""`tenant_ledger.reason` values a turn-shaped debit may carry.

The column is free text in the schema (no CHECK constraint), so this literal
is the only gate — keep it closed.
"""

SPEND_LEDGER_REASONS: tuple[str, ...] = (
    "turn_debit",
    "checkpoint_debit",
    "media_debit",
    "classifier_debit",
    "thread_naming_debit",
    "owner_notice_debit",
    "github_answer_debit",
    "github_review_debit",
    "eval_simulator_debit",
    "eval_cli_debit",
    "eval_judge_debit",
    "eval_sandbox_debit",
)
"""Every debit reason this module writes: model spend, as opposed to clawbacks
or promo expiries. Timed promo credit is drawn down by exactly these rows, so a
new debit kind added here must be added to this tuple too."""


@dataclass(frozen=True)
class _UsageEventTime:
    """Provider event time under the legacy ledger boundary's field name."""

    processed_at: datetime


@dataclass(frozen=True)
class WebSearchCall:
    """One web search a Claude agent ran: its spans carry no search count.

    `id` is the search's `agent.tool_use` event id, so each search bills once.
    """

    id: str
    processed_at: datetime


_SEARCH_USE = "web_search_use:"


def web_search_call(event: object, seen: set[str]) -> WebSearchCall | None:
    """The search `event` completes, if any; `seen` keeps the search uses met so far.

    A search counts once its result arrives without an error, as the provider
    bills no failed search. Callers dedupe the returned call themselves.
    """
    if isinstance(event, BetaManagedAgentsAgentToolUseEvent):
        if event.name == "web_search":
            seen.add(_SEARCH_USE + event.id)
        return None
    if (
        isinstance(event, BetaManagedAgentsAgentToolResultEvent)
        and not event.is_error
        and _SEARCH_USE + event.tool_use_id in seen
    ):
        return WebSearchCall(id=event.tool_use_id, processed_at=event.processed_at)
    return None


async def record_turn_usage(
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID | None,
    platform_user_id: str | None,
    managed_session_id: str | None = None,
    model_id: str | None = None,
    observation: UsageObservation | None = None,
    event: BetaManagedAgentsSpanModelRequestEndEvent | WebSearchCall | None = None,
    markup: Decimal = Decimal("1.0"),
    pricing: ModelRates | None = None,
    reason: TurnLedgerReason = "turn_debit",
    channel_id: str | None = None,
    agent_id: str | None = None,
    workflow_run_id: uuid.UUID | None = None,
) -> Decimal | None:
    """Write one usage_events row and one debit ledger row.

    Return the USD inserted by this call, or None for a DM or an existing debit.
    Recovery uses this result to report only ledger rows it actually wrote.

    `markup` and `pricing` are keyword-only params for the transactional debit
    (TOPUP-01). Writes a negative delta_usd row to tenant_ledger in the SAME
    transaction as the usage write. The debit is idempotent on
    (managed_session_id, event.id) — mirroring the usage_events dedup grain.

    `reason` names the ledger row's kind. It is a closed literal, not free
    text: a new debit kind is a deliberate, reviewable edit here rather than
    something a caller invents inline. `checkpoint_debit` is the billed
    checkpoint turn a workspace transfer spends on the OLD session
    (`daimon.core.workspace_transfer`) — real model work the tenant pays for,
    but not a turn anyone asked for in a thread, so it is separable in the
    ledger. The idempotency key keeps the `turn:` prefix for every reason:
    it is keyed on (session, event), which is already unique per debit.

    `channel_id` is the turn's parent channel, stamped on both rows so the
    channel's budget counts the debit; None leaves the spend unattributed.
    `agent_id` stamps the usage row with the agent that answered, for per-agent spend.
    `workflow_run_id` (a lane session's stamp) tags the row with the run and the step its
    session was working on, and rolls the debit up to both in the same transaction.

    A `WebSearchCall` writes a token-free row for that one search, charged at
    the list price per search.

    tenant_id=None is the DM signal — no tenant, no usage row, no ledger row.
    """
    if tenant_id is None:
        return None  # DM turn — no tenant to bill, skip write
    if isinstance(event, WebSearchCall):
        if observation is not None or managed_session_id is None or model_id is None:
            raise ValueError("a web search requires its bound session and model")
        return await _record_web_search(
            sessionmaker,
            event,
            tenant_id=tenant_id,
            platform_user_id=platform_user_id,
            managed_session_id=managed_session_id,
            model_id=model_id,
            markup=markup,
            reason=reason,
            channel_id=channel_id,
            agent_id=agent_id,
            workflow_run_id=workflow_run_id,
        )
    if observation is None:
        if event is None or managed_session_id is None or model_id is None:
            raise ValueError("usage requires an observation or a bound legacy event")
        observation = event_observation(
            event,
            session_id=managed_session_id,
            model_id=model_id,
            tenant_id=str(tenant_id),
        )
    elif event is not None:
        raise ValueError("supply either an observation or a legacy event")
    if observation.revision != 1:
        raise ValueError("usage corrections require the accounting outbox")
    if observation.grain != "model_request" or observation.basis != "increment":
        raise ValueError("turn billing requires incremental model-request usage")
    if observation.session.kind != "session":
        raise ValueError("usage observation requires a session reference")
    if observation.session.tenant_id not in (None, str(tenant_id)):
        raise ValueError("usage observation belongs to another tenant")
    if managed_session_id is not None and managed_session_id != observation.session.id:
        raise ValueError("usage observation belongs to another session")
    if observation.model is None:
        if model_id is None:
            raise ValueError("turn billing requires a model")
    elif model_id is not None:
        # The bound tariff may be a local preset; the receipt carries the native ID.
        native_id = OPUS if model_id == OPUS_FAST else model_id
        if observation.model.id not in (model_id, native_id):
            raise ValueError("usage observation belongs to another model")
    else:
        model_id = observation.model.id
    managed_session_id = observation.session.id
    assert model_id is not None
    tokens = usage_tokens(observation)
    if tokens is None:
        raise ValueError("usage rows require all four reported token stages")
    event_time = _UsageEventTime(processed_at=observation.observed_at)
    async with sessionmaker() as s, s.begin():
        work = await _workflow_work(s, workflow_run_id, managed_session_id, event_time.processed_at)
        await usage_events.record(
            s,
            tenant_id=tenant_id,
            platform_user_id=platform_user_id,
            managed_session_id=managed_session_id,
            model=model_id,
            model_usage=tokens,
            event_id=observation.id,
            channel_id=channel_id,
            agent_id=agent_id,
            workflow_run_id=workflow_run_id,
            workflow_step_id=work[0] if work else None,
        )
        cost = cost_of(observation, pricing)
        debit = debit_amount(cost, markup=markup)
        inserted = await tenant_ledger.insert_entry(
            s,
            tenant_id=tenant_id,
            delta_usd=-debit,
            reason=reason,
            idempotency_key=f"turn:{managed_session_id}:{observation.id}",
            channel_id=channel_id,
            # The model call's own time, so a debit the sweep writes late still
            # lands inside the timed promo window the call was made in.
            occurred_at=event_time.processed_at,
        )
        if inserted:
            await _roll_up(s, workflow_run_id, work, debit)
    return debit if inserted else None


async def _workflow_work(
    s: AsyncSession, run_id: uuid.UUID | None, session_id: str, at: datetime
) -> tuple[uuid.UUID, uuid.UUID] | None:
    """The workflow step and attempt a lane session was working on when it made a call."""
    if run_id is None:
        return None
    return await workflow_runs.attempt_of_session(s, run_id=run_id, session_id=session_id, at=at)


async def _roll_up(
    s: AsyncSession,
    run_id: uuid.UUID | None,
    work: tuple[uuid.UUID, uuid.UUID] | None,
    debit: Decimal,
) -> None:
    if run_id is not None:
        step_id, attempt_id = work or (None, None)
        await workflow_runs.add_cost(
            s, run_id=run_id, step_id=step_id, attempt_id=attempt_id, cost_usd=debit
        )


async def _record_web_search(
    sessionmaker: async_sessionmaker[AsyncSession],
    call: WebSearchCall,
    *,
    tenant_id: uuid.UUID,
    platform_user_id: str | None,
    managed_session_id: str,
    model_id: str,
    markup: Decimal,
    reason: TurnLedgerReason,
    channel_id: str | None,
    agent_id: str | None,
    workflow_run_id: uuid.UUID | None = None,
) -> Decimal | None:
    debit = debit_amount(float(AGENT_WEB_SEARCH_USD), markup=markup)
    async with sessionmaker() as s, s.begin():
        work = await _workflow_work(s, workflow_run_id, managed_session_id, call.processed_at)
        if not await usage_events.record(
            s,
            tenant_id=tenant_id,
            platform_user_id=platform_user_id,
            managed_session_id=managed_session_id,
            model=model_id,
            model_usage=UsageTokens(
                input_tokens=0,
                output_tokens=0,
                cache_creation_input_tokens=0,
                cache_read_input_tokens=0,
            ),
            event_id=call.id,
            channel_id=channel_id,
            agent_id=agent_id,
            paid_web_searches=1,
            workflow_run_id=workflow_run_id,
            workflow_step_id=work[0] if work else None,
        ):
            return None  # a replay of a search already billed
        inserted = await tenant_ledger.insert_entry(
            s,
            tenant_id=tenant_id,
            delta_usd=-debit,
            reason=reason,
            idempotency_key=f"turn:{managed_session_id}:{call.id}",
            channel_id=channel_id,
            occurred_at=call.processed_at,
        )
        if inserted:
            await _roll_up(s, workflow_run_id, work, debit)
    return debit if inserted else None


async def record_provider_usage(
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    binding_id: str,
    observation: UsageObservation,
    tenant_id: uuid.UUID | None,
    platform_user_id: str | None,
    provider_price: ProviderPrice | None,
    infrastructure_usd: Decimal | None = None,
    billing_grain: Literal["model_request", "turn", "session"],
    managed_session_id: str | None = None,
    model_id: str | None = None,
    markup: Decimal = Decimal("1"),
    reason: TurnLedgerReason = "turn_debit",
    channel_id: str | None = None,
    agent_id: str | None = None,
) -> bool:
    """Persist real provider usage and settle verified actual cost atomically.

    False can mean durable pending usage; it never means an unknown charge
    was settled for zero. Retry the same snapshot after fetching actual time
    cost, or supply its higher revision after post-run usage reconciliation.
    Callers retain attribution, binding and the dated price context.
    """
    from daimon.core.accounting_outbox import record_observation_usage
    from daimon.core.provider_turn_cost import LATE_TURN_COSTS
    from daimon.core.stores.mux_state import get_newest_usage_revision
    from daimon.core.turn.outcomes import current_outcome

    if tenant_id is None:
        return False
    if observation.session.kind != "session" or observation.session.tenant_id != str(tenant_id):
        raise ValueError("provider usage requires the authorized tenant session")
    if managed_session_id is not None and observation.session.id != managed_session_id:
        raise ValueError("usage observation belongs to another session")
    if provider_price is not None and observation.session.provider != provider_price.provider:
        raise ValueError("usage observation belongs to another provider")
    if observation.model is not None and model_id is not None and observation.model.id != model_id:
        raise ValueError("usage observation belongs to another model")
    if observation.model is None:
        if model_id is None and observation.thread_id is None and provider_price is not None:
            model_id = provider_price.model  # explicitly bound root/session model
        if model_id is not None:
            observation = observation.model_copy(
                update={"model": ModelRef(provider=observation.session.provider, id=model_id)}
            )
        else:
            provider_price = None  # unknown attribution is durable, not guessed from the parent
    async with sessionmaker() as session, session.begin():
        settled = await record_observation_usage(
            session,
            binding_id=binding_id,
            observation=observation,
            tenant_id=tenant_id,
            platform_user_id=platform_user_id,
            pricing=None,
            provider_price=provider_price,
            infrastructure_usd=infrastructure_usd,
            billing_grain=billing_grain,
            markup=markup,
            reason=reason,
            channel_id=channel_id,
            agent_id=agent_id,
        )
        newest = await get_newest_usage_revision(session, binding_id, observation.id)
    # Whichever reader recorded the revision first, an ended turn's footer shows its debit;
    # a stale revision, recorded after a newer one, must not overwrite the newer debit.
    if newest == observation.revision:
        LATE_TURN_COSTS.settle(
            observation, price=provider_price, infrastructure_usd=infrastructure_usd, markup=markup
        )
    if (outcome := current_outcome.get()) is not None:
        # Left pending above, these writes have no cost; pricing them would fail the turn.
        unpriced = provider_price is not None and awaits_cache_write_rate(
            observation, provider_price
        )
        outcome.note_usage(
            observation,
            metered=True,
            provider_price=None if unpriced else provider_price,
            infrastructure_usd=infrastructure_usd,
            reuse_provider_price=not unpriced,
        )
    return settled


async def _record_tool_model_usage(
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    platform_user_id: str | None,
    model_id: str,
    input_tokens: int,
    output_tokens: int,
    cache_read_input_tokens: int,
    managed_session_id: str | None,
    event_id: str | None,
    markup: Decimal,
    pricing: ModelRates | None,
    reason: str,
    session_prefix: str,
    idempotency_prefix: str,
    channel_id: str | None,
    agent_id: str | None = None,
    provider: Provider | None = None,
    cache_write_input_tokens: int = 0,
    selfhosted: SelfhostedSideCalls | None = None,
    reported_cost_usd: Decimal | None = None,
    observed_at: datetime | None = None,
) -> float | None:
    """One usage_events row plus one debit ledger row for a model call made outside a turn;
    returns its cost.

    `selfhosted` bills at its frozen price by a turn's rule (`bounded_report` included) and
    keeps that cost on the row, so caps and summaries count it; a cost that price cannot
    bound is logged, never billed.

    `observed_at` dates both rows when `pricing` is a listed tariff's, picked for that time.
    Otherwise the database does, as it stores them.

    Takes plain ints: callers resolve token counts from their own SDK response
    first. `managed_session_id`/`event_id` default to fresh synthetic ids
    (`{session_prefix}:{uuid4()}` / `uuid4()`), so each call is its own
    billing unit unless the caller threads ids for an idempotency assertion.
    `idempotency_prefix` is separate from `session_prefix` because the ledger
    key is a stored identity: media debits were keyed `media:` before this
    function existed and must keep that prefix.
    Exceptions are NOT swallowed (see module docstring).
    """
    if provider is None:
        provider = "gemini" if session_prefix == "gemini" else "anthropic"
    if managed_session_id is None:
        managed_session_id = f"{session_prefix}:{uuid.uuid4()}"
    if event_id is None:
        event_id = str(uuid.uuid4())
    observation = UsageObservation(
        id=event_id,
        revision=1,
        session=ResourceRef(
            id=managed_session_id,
            kind="session",
            provider=provider,
            account_scope_id="host-tools",
            tenant_id=str(tenant_id),
        ),
        model=ModelRef(provider=provider, id=model_id),
        grain="model_request",
        basis="increment",
        input_tokens=input_tokens + cache_read_input_tokens + cache_write_input_tokens,
        output_tokens=output_tokens,
        input_cache_write_tokens=cache_write_input_tokens,
        input_cached_tokens=cache_read_input_tokens,
        completeness="measured",
        reported_cost_usd=reported_cost_usd,
        observed_at=observed_at or datetime.now(UTC),
    )
    tokens = usage_tokens(observation)
    assert tokens is not None
    settled, bound = None, None
    if selfhosted is not None:
        from daimon.core.selfhosted_usage import bounded_report, capped_report, selfhosted_cost

        billed, bound = bounded_report(observation, selfhosted.price)
        settled = selfhosted_cost(
            billed, selfhosted.price, infrastructure_usd=selfhosted.infrastructure_usd
        )
        if settled is None:
            log.warning("selfhosted.side_call_unpriced", tenant_id=str(tenant_id), model=model_id)
            return None
        if bound is not None:
            capped_report(observation, bound, tenant_id=str(tenant_id))
    async with sessionmaker() as s, s.begin():
        await usage_events.record(
            s,
            tenant_id=tenant_id,
            platform_user_id=platform_user_id,
            managed_session_id=managed_session_id,
            model=model_id,
            model_usage=tokens,
            event_id=event_id,
            channel_id=channel_id,
            agent_id=agent_id,
            settled_usd=settled,
            capped=bound is not None,
            occurred_at=observed_at,
        )
        cost = cost_of(observation, pricing) if settled is None else float(settled)
        debit = (
            debit_amount(cost, markup=markup)
            if settled is None
            else (settled * markup).quantize(Decimal("0.000001"))
        )
        await tenant_ledger.insert_entry(
            s,
            tenant_id=tenant_id,
            delta_usd=-debit,
            reason=reason,
            idempotency_key=f"{idempotency_prefix}:{managed_session_id}:{event_id}",
            channel_id=channel_id,
            occurred_at=observed_at,
        )
    return cost


async def record_media_usage(
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    platform_user_id: str | None,
    model_id: str,
    input_tokens: int,
    output_tokens: int,
    cache_read_input_tokens: int,
    managed_session_id: str | None = None,
    event_id: str | None = None,
    markup: Decimal = Decimal("1.0"),
    pricing: ModelRates | None = None,
    channel_id: str | None = None,
    agent_id: str | None = None,
) -> None:
    """Gemini media spend from the MCP media tools. `daimon.core` never imports `google-genai`."""
    await _record_tool_model_usage(
        sessionmaker=sessionmaker,
        tenant_id=tenant_id,
        platform_user_id=platform_user_id,
        model_id=model_id,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cache_read_input_tokens=cache_read_input_tokens,
        managed_session_id=managed_session_id,
        event_id=event_id,
        markup=markup,
        pricing=pricing,
        reason="media_debit",
        session_prefix="gemini",
        idempotency_prefix="media",
        channel_id=channel_id,
        agent_id=agent_id,
    )


async def record_classifier_usage(
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    platform_user_id: str | None,
    model_id: str,
    input_tokens: int,
    output_tokens: int,
    cache_read_input_tokens: int,
    markup: Decimal = Decimal("1.0"),
    pricing: ModelRates | None = None,
    channel_id: str | None = None,
    agent_id: str | None = None,
) -> None:
    """The thread-participation classifier call, metered to the tenant like any model spend."""
    await _record_tool_model_usage(
        sessionmaker=sessionmaker,
        tenant_id=tenant_id,
        platform_user_id=platform_user_id,
        model_id=model_id,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cache_read_input_tokens=cache_read_input_tokens,
        managed_session_id=None,
        event_id=None,
        markup=markup,
        pricing=pricing,
        reason="classifier_debit",
        session_prefix="classifier",
        idempotency_prefix="classifier",
        channel_id=channel_id,
        agent_id=agent_id,
    )


async def record_thread_naming_usage(
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    platform_user_id: str | None,
    model_id: str,
    input_tokens: int,
    output_tokens: int,
    cache_read_input_tokens: int,
    managed_session_id: str | None = None,
    event_id: str | None = None,
    markup: Decimal = Decimal("1.0"),
    pricing: ModelRates | None = None,
    channel_id: str | None = None,
    agent_id: str | None = None,
) -> None:
    """The Haiku call behind an automatic thread title, billed to the message's author."""
    await _record_tool_model_usage(
        sessionmaker=sessionmaker,
        tenant_id=tenant_id,
        platform_user_id=platform_user_id,
        model_id=model_id,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cache_read_input_tokens=cache_read_input_tokens,
        managed_session_id=managed_session_id,
        event_id=event_id,
        markup=markup,
        pricing=pricing,
        reason="thread_naming_debit",
        session_prefix="thread-naming",
        idempotency_prefix="thread-naming",
        channel_id=channel_id,
        agent_id=agent_id,
    )


_AUXILIARY_PURPOSES = {
    "thread_naming": ("thread_naming_debit", "thread-naming"),
    "classifier": ("classifier_debit", "classifier"),
    "eval_simulator": ("eval_simulator_debit", "eval-simulator"),
    "eval_cli": ("eval_cli_debit", "eval-cli"),
    "owner_notice": ("owner_notice_debit", "owner-notice"),
    "github_answer": ("github_answer_debit", "github-answer"),
    "github_review": ("github_review_debit", "github-review"),
    "eval_judge": ("eval_judge_debit", "eval-judge"),
}


async def record_auxiliary_usage(
    *,
    purpose: AuxiliaryPurpose,
    provider: Provider,
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    platform_user_id: str | None,
    model_id: str,
    input_tokens: int,
    output_tokens: int,
    cache_read_input_tokens: int,
    managed_session_id: str | None = None,
    event_id: str | None = None,
    markup: Decimal = Decimal("1.0"),
    channel_id: str | None = None,
    agent_id: str | None = None,
    cache_write_input_tokens: int = 0,
    summed: bool = False,
    selfhosted: SelfhostedSideCalls | None = None,
    reported_cost_usd: Decimal | None = None,
) -> float | None:
    """A side call on any provider, billed to the message's author at a required price;
    returns its cost. KeyError when no price covers the model. `summed` usage adds up
    several calls, so it takes the base tier: no single prompt reached the long one.
    A self-hosted call is billed at `selfhosted`'s price, from `reported_cost_usd` where
    that is lower, as a turn's request is."""
    reason, prefix = _AUXILIARY_PURPOSES[purpose]
    if (provider == "selfhosted") != (selfhosted is not None):
        raise ValueError("a self-hosted side call is billed at its own frozen price")
    prompt = 0 if summed else input_tokens + cache_read_input_tokens + cache_write_input_tokens
    # Only a listed tariff has days; the call is one instant for its rates and its rows.
    listed = selfhosted is None and model_id not in MODEL_PRICING
    observed_at = datetime.now(UTC) if listed else None
    pricing = (
        None if selfhosted is not None else side_call_rates(model_id, prompt, seen=observed_at)
    )
    return await _record_tool_model_usage(
        sessionmaker=sessionmaker,
        tenant_id=tenant_id,
        platform_user_id=platform_user_id,
        model_id=model_id,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cache_read_input_tokens=cache_read_input_tokens,
        managed_session_id=managed_session_id,
        event_id=event_id,
        markup=markup,
        pricing=replace(pricing, long_context=None) if summed and pricing else pricing,
        reason=reason,
        session_prefix=prefix,
        idempotency_prefix=prefix,
        channel_id=channel_id,
        agent_id=agent_id,
        provider=provider,
        cache_write_input_tokens=cache_write_input_tokens,
        selfhosted=selfhosted,
        reported_cost_usd=reported_cost_usd,
        observed_at=observed_at,
    )
