"""Selfhosted billing with durable tariff admission and immutable receipt context."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, cast

import structlog
from daimon.core.accounting_outbox import record_observation_usage
from daimon.core.pricing import ProviderPrice, WebSearchPrice, provider_cost_of
from daimon.core.stores import agent_chat_conversations as conversations
from daimon.core.stores import long_jobs, usage_events
from daimon.core.stores import selfhosted_usage as contexts
from daimon.core.stores.agent_chat_conversations import RequestCost
from daimon.core.stores.domain import PriceSource
from mux.contracts.ids import ModelRef, ResourceRef
from mux.contracts.usage import UsageObservation
from mux.drivers.selfhosted import ModelAbilities
from mux.errors import ScopeViolation
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.selfhosted_models import OfferedModel
    from daimon.core.stores.domain import SelfHostedSetupRow
    from mux.drivers.selfhosted import wire

log = structlog.get_logger(__name__)

_CLOCK_SKEW = timedelta(seconds=5)
"""How far a harness clock may lag when usage is matched to its admission."""


def _upgraded(value: object) -> object:
    """A snapshot saved before models came from the catalog, in today's shape: its
    deployment is the model and its rates a `table` price (`tariff_context_invalid` when
    its two dates differ)."""
    if not isinstance(value, dict) or "deployment" not in value:
        return cast(object, value)
    old = cast(dict[str, object], value)
    found = old.get("tariff")
    rates = cast(dict[str, object], found) if isinstance(found, dict) else {}
    as_of = old.get("tariff_effective_from", rates.get("effective_from"))
    if as_of != rates.get("effective_from"):
        raise ValueError("admitted tariff identity differs from its rates")
    model_id = old["deployment"]
    kept = ("admission_key", "binding_id", "session", "admitted_at")
    return {
        **{key: old[key] for key in kept if key in old},
        "model_id": model_id,
        "tariff": {
            "model_id": model_id,
            "name": model_id,
            "source": "table",
            "as_of": as_of,
            **{key: rates[key] for key in ("input", "output", "cache_read") if key in rates},
        },
    }


class SelfhostedTariff(BaseModel):
    """One model's price and limits, frozen from the catalog before paid work."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    model_id: str = Field(min_length=1)
    name: str
    source: PriceSource
    as_of: date
    input: Decimal = Field(ge=0, allow_inf_nan=False)
    output: Decimal = Field(ge=0, allow_inf_nan=False)
    cache_read: Decimal = Field(ge=0, allow_inf_nan=False)
    cache_write: Decimal | None = Field(default=None, ge=0, allow_inf_nan=False)
    web_search: Decimal | None = Field(default=None, ge=0, allow_inf_nan=False)
    request: Decimal = Field(default=Decimal(0), ge=0, allow_inf_nan=False)
    long_context_above_tokens: int | None = Field(default=None, ge=0)
    long_context_input_multiplier: Decimal | None = Field(default=None, ge=1, allow_inf_nan=False)
    long_context_output_multiplier: Decimal | None = Field(default=None, ge=1, allow_inf_nan=False)
    input_kinds: tuple[str, ...] = ()
    supports: tuple[str, ...] = ()
    infrastructure_usd: Decimal | None = Field(default=None, ge=0, allow_inf_nan=False)
    """None only in a snapshot from before the upgrade: the setup's current cost applies."""
    reply_limit_cents: int | None = Field(default=None, ge=0)

    @classmethod
    def offered(cls, model: OfferedModel, setup: SelfHostedSetupRow) -> SelfhostedTariff:
        price, multipliers = model.price, model.price.long_context_multipliers
        return cls(
            model_id=model.id,
            name=model.name,
            source=model.price_source,
            as_of=price.checked_on,
            input=price.input,
            output=price.output,
            cache_read=price.cache_read,
            cache_write=price.cache_write,
            web_search=None if price.web_search is None else price.web_search.usd,
            request=model.request_usd,
            long_context_above_tokens=price.max_priced_input_tokens if multipliers else None,
            long_context_input_multiplier=multipliers[0] if multipliers else None,
            long_context_output_multiplier=multipliers[1] if multipliers else None,
            input_kinds=tuple(sorted(model.input)),
            supports=tuple(sorted(model.supports)),
            infrastructure_usd=setup.infrastructure_usd,
            reply_limit_cents=setup.reply_limit_cents,
        )

    def abilities(self) -> ModelAbilities:
        """What this admitted model can take; its search also needs a known price."""
        return ModelAbilities(
            effort="effort" in self.supports,
            web_search="web_search" in self.supports and self.web_search is not None,
            input=frozenset(self.input_kinds),
        )

    def price(self, admitted_on: date | None = None) -> ProviderPrice:
        # Validity is checked at admission. A response/correction can arrive
        # after the catalog changes, without changing its admitted cost.
        above = self.long_context_above_tokens
        first, second = self.long_context_input_multiplier, self.long_context_output_multiplier
        tier = (first, second) if above is not None and first and second else None
        return ProviderPrice(
            provider="selfhosted",
            model=self.model_id,
            checked_on=self.as_of,
            admitted_on=admitted_on,
            input=self.input,
            output=self.output,
            cache_read=self.cache_read,
            cache_write=self.cache_write,
            max_priced_input_tokens=above if tier else None,
            long_context_multipliers=tier,
            web_search=None if self.web_search is None else WebSearchPrice(usd=self.web_search),
            request=self.request,
            source=self.source,
        )


#: A reported cost past this many times the listed price is held for the operator. A
#: model's listed price is its cheapest endpoint, and the gateway may route to a dearer one
#: (seen up to 7.5 times): a multiple holds every real charge, while a broken report waits.
REPORTED_BOUND_TIMES = Decimal(10)

#: One search's cost in that bound when the model lists no search rate.
UNLISTED_SEARCH_USD = Decimal("0.05")


def billable_price(usage: UsageObservation, price: ProviderPrice) -> ProviderPrice | None:
    """The price that bills this request; None while nothing bounds its cost: a search
    the price lists no rate for, with no reported cost.

    A `free` price bills only infrastructure, and a `reported` cost bills as reported
    (`provider_cost_of`, at most `reported_bound`: `bounded_report`). A cache write the price lists
    no rate for bills as input, and one the record does not count as none: the record
    counts that input as uncached. A search the price lists no rate for counts only
    within a reported cost, or at `UNLISTED_SEARCH_USD` in an estimate."""
    if price.source == "free":
        return price
    writes, rate = usage.input_cache_write_tokens, price.cache_write
    cache_write = None if writes is None else price.input if writes and rate is None else rate
    unlisted = bool(usage.web_searches) and price.web_search is None
    reported = price.source == "reported" and usage.reported_cost_usd is not None
    if unlisted and not (reported or usage.estimated):
        return None
    if cache_write == rate and not unlisted:
        return price
    search = (
        WebSearchPrice(usd=Decimal(0) if reported else UNLISTED_SEARCH_USD)
        if unlisted
        else price.web_search
    )
    return replace(price, cache_write=cache_write, web_search=search)


def reported_bound(usage: UsageObservation, price: ProviderPrice) -> Decimal | None:
    """The most a reported cost bills (`bounded_report`); None if the
    record's counts cannot bound it. `REPORTED_BOUND_TIMES` the listed cost, each count
    the record may lack at its dearest: all uncached input written to the cache, at the
    dearer of the input and cache-write rates, and one search more than counted when the
    model lists a search rate."""
    write = max(price.input, price.cache_write or price.input)
    uncached = (usage.input_tokens or 0) - (usage.input_cached_tokens or 0)
    dearest = replace(
        price,
        source="table",
        cache_write=write,
        web_search=price.web_search or WebSearchPrice(usd=UNLISTED_SEARCH_USD),
        # Past the priced input with no long-context rate: the base rate, multiplied.
        max_priced_input_tokens=price.max_priced_input_tokens
        if price.long_context_multipliers
        else None,
    )
    counted = usage.model_copy(
        update={
            "input_cache_write_tokens": uncached,
            "web_searches": usage.web_searches + (price.web_search is not None),
            "reported_cost_usd": None,
        }
    )
    try:
        cost = provider_cost_of(counted, dearest, infrastructure_usd=Decimal(0))
    except ValueError:
        return None
    return None if cost is None else cost * REPORTED_BOUND_TIMES


def bounded_report(
    usage: UsageObservation, price: ProviderPrice
) -> tuple[UsageObservation, Decimal | None]:
    """`usage` as it bills at `price`, and the bound when it billed that: a reported cost
    past `reported_bound` bills the bound, settled and marked for the operator
    (`capped_report`), on a reply's request and a side call alike."""
    reported = usage.reported_cost_usd
    if price.source != "reported" or reported is None:
        return usage, None
    bound = reported_bound(usage, price)  # None: counts missing, billed as reported
    if bound is None or reported <= bound:
        return usage, None
    return usage.model_copy(update={"reported_cost_usd": bound}), bound


def unmeasured_estimate(usage: UsageObservation) -> UsageObservation | None:
    """A request not measured yet, as the harness closes one nobody saw end: the input its
    start recorded sending, else its closure's own count (a closure recorded without its
    start), no output, estimated; None when it recorded none."""
    sent = usage.native_meter.get("estimated_input_tokens")
    if type(sent) is not int and (closed := contexts.closed_estimate(usage)) is not None:
        sent = closed["input_tokens"]
    if usage.completeness != "unknown" or type(sent) is not int:
        return None
    return usage.model_copy(
        update={
            "completeness": "measured",
            "estimated": True,
            "input_tokens": sent,
            "input_cached_tokens": 0,
            "output_tokens": 0,
            "output_reasoning_tokens": 0,
        }
    )


def capped_report(reported: UsageObservation, bound: Decimal, **context: str) -> None:
    """The operator's one warning for a request billed at its bound."""
    log.warning(
        "selfhosted.reported_cost_above_bound",
        request_id=reported.id,
        reported_usd=str(reported.reported_cost_usd),
        bound_usd=str(bound),
        **context,
    )


def selfhosted_cost(
    usage: UsageObservation, price: ProviderPrice, *, infrastructure_usd: Decimal
) -> Decimal | None:
    """One side call's bill at a frozen price, after `bounded_report`; None while the price
    cannot bound it."""
    billable = billable_price(usage, price)
    if billable is None:
        return None
    return provider_cost_of(usage, billable, infrastructure_usd=infrastructure_usd)


def _admitted_model(identity: _SelfhostedBillingIdentity) -> ModelRef:
    return ModelRef(provider="selfhosted", id=identity.model_id)


def _is_admitted(model: ModelRef | None, identity: _SelfhostedBillingIdentity) -> bool:
    """Unknown, or the admitted model whatever its options."""
    return model is None or (model.provider, model.id) == ("selfhosted", identity.model_id)


class _SelfhostedBillingIdentity(BaseModel):
    """Accounting identity can be recovered independently of damaged rates."""

    model_config = ConfigDict(extra="ignore", frozen=True)

    binding_id: str
    session: ResourceRef
    model_id: str

    @model_validator(mode="before")
    @classmethod
    def _old_name(cls, value: object) -> object:
        if isinstance(value, dict) and "model_id" not in value:
            saved = cast(dict[str, object], value)
            return {**saved, "model_id": saved.get("deployment")}
        return cast(object, value)


def turn_admission_key(turn_id: str) -> str:
    """The admission key of a harness turn, which a request of it read later finds."""
    return "selfhosted:turn:" + turn_id


class ChargedTo(BaseModel):
    """Whom a turn's requests are billed to, saved with its admission: usage of the turn
    read later, by another person's turn or the scheduler, stays theirs."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    platform_user_id: str | None
    channel_id: str | None
    agent_id: str | None
    #: No person pays for the turn (`Admission.billing_exempt`): its usage is priced, never charged.
    exempt: bool = False
    #: The long job the turn runs, whose stored cost follows its usage (`long_jobs.settle_cost`).
    long_job_id: uuid.UUID | None = None


class SelfhostedTariffAdmission(_SelfhostedBillingIdentity):
    """Host-owned snapshot committed before paid work, separate from native meters."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    admission_key: str
    tariff: SelfhostedTariff
    admitted_at: datetime
    #: None in a snapshot saved before it was kept: the recording caller's apply.
    charged_to: ChargedTo | None = None

    @model_validator(mode="before")
    @classmethod
    def _old_snapshot(cls, value: object) -> object:
        return _upgraded(value)

    @model_validator(mode="after")
    def _same_model(self) -> SelfhostedTariffAdmission:
        if self.tariff.model_id != self.model_id:
            raise ValueError("admitted tariff identity differs from its rates")
        return self

    def price(self) -> ProviderPrice:
        return self.tariff.price(self.admitted_at.date())


async def admit_selfhosted_usage(
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    binding_id: str,
    session_ref: ResourceRef,
    admission_key: str,
    tariff: SelfhostedTariff,
    charged_to: ChargedTo | None = None,
) -> SelfhostedTariffAdmission:
    """Commit one turn's tariff, and whom it bills, before any model I/O; retries return
    its snapshot.

    admission_key is the durable input/send idempotency key. All requests in
    that admitted turn retain this context. Never generate a fresh key during
    reconcile. A later catalog change cannot replace a saved admission.
    """
    if not admission_key:
        raise ValueError("billing admission requires a durable key")
    key = contexts.context_key("admission", binding_id, admission_key)
    async with sessionmaker() as db, db.begin():
        await contexts.check_session(
            db, tenant_id=tenant_id, binding_id=binding_id, native=session_ref
        )
        prior = await contexts.read_context(db, tenant_id=tenant_id, binding_id=binding_id, key=key)
        if prior is None:
            admitted = SelfhostedTariffAdmission(
                admission_key=admission_key,
                binding_id=binding_id,
                session=session_ref,
                model_id=tariff.model_id,
                tariff=tariff,
                admitted_at=datetime.now(UTC),
                charged_to=charged_to,
            )
            prior = await contexts.create_context(
                db,
                tenant_id=tenant_id,
                binding_id=binding_id,
                key=key,
                value=admitted.model_dump(mode="json"),
            )
        result = SelfhostedTariffAdmission.model_validate(prior)
        if (result.binding_id, result.session, result.model_id, result.admission_key) != (
            binding_id,
            session_ref,
            tariff.model_id,
            admission_key,
        ):
            raise ValueError("billing admission key belongs to another request")
        return result


async def record_selfhosted_usage(
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    binding_id: str,
    observation: UsageObservation,
    tenant_id: uuid.UUID,
    platform_user_id: str | None,
    infrastructure_usd: Decimal | None,
    admission_key: str | None = None,
    markup: Decimal = Decimal("1"),
    channel_id: str | None = None,
    agent_id: str | None = None,
) -> bool:
    """Record receipts using only durable admission, never current configuration.

    The first valid receipt association freezes the tariff for all corrections;
    an unassociated receipt may adopt an existing valid admission during replay.
    Absent/corrupt pricing context leaves a durable pending reason. Accounting
    uses the admitted model and native meters stay untouched. The admitted person,
    channel and agent win over the caller's, as does the admitted
    infrastructure cost, and an admitted exemption records no usage, only a mark while
    unmeasured (`note_unmeasured_exempt`). Either way an agent chat conversation's cost
    follows (`note_request_cost`), an unmeasured request at its estimate, as a long job's
    stored cost does (`long_jobs.settle_cost`);
    `infrastructure_usd` prices a snapshot from before the upgrade, or usage
    without one. None is unknown; an explicit zero means
    the operator funds compute separately.
    """
    from daimon.core.provider_turn_cost import LATE_TURN_COSTS
    from daimon.core.stores.mux_state import get_newest_usage_revision
    from daimon.core.turn.outcomes import current_outcome

    if (
        observation.session.provider != "selfhosted"
        or observation.grain != "model_request"
        or observation.basis != "increment"
        or observation.covers
    ):
        raise ValueError("selfhosted billing requires incremental model-request usage")
    receipt_key = contexts.context_key("receipt", binding_id, observation.id)
    billing_observation = observation
    price: ProviderPrice | None = None
    reason: str | None = None
    bound: Decimal | None = None
    exempt, long_job, counted = False, None, False
    async with sessionmaker() as db, db.begin():
        await contexts.check_session(
            db, tenant_id=tenant_id, binding_id=binding_id, native=observation.session
        )
        if observation.completeness == "unknown" or observation.estimated:
            # A request's start and its cut are one unknown revision, often read apart
            # (a stop lands after the read that saw the start): the later adds nothing but
            # the mark of a cut the harness reports later. Nor does a second estimate, the
            # harness's after the scheduler's (`bill_estimate`).
            await db.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                {"key": f"mux.usage\x1f{binding_id}\x1f{observation.id}"},
            )
            if (closed := contexts.closed_estimate(observation)) is not None:
                await contexts.note_closed(
                    db, tenant_id=tenant_id, binding_id=binding_id, key=receipt_key, estimate=closed
                )
            newest = await get_newest_usage_revision(db, binding_id, observation.id)
            if newest is not None and (
                observation.completeness == "unknown" or newest >= observation.revision
            ):
                return False
        stored_model = await contexts.recorded_model(
            db, tenant_id=tenant_id, binding_id=binding_id, observation_id=observation.id
        )
        if stored_model is not None:
            # A damaged tariff must not change the model an accounting stream already uses.
            billing_observation = observation.model_copy(update={"model": stored_model})
        try:
            original = await contexts.read_context(
                db, tenant_id=tenant_id, binding_id=binding_id, key=receipt_key, lock=True
            )
            if original is None:
                original = await contexts.create_context(
                    db,
                    tenant_id=tenant_id,
                    binding_id=binding_id,
                    key=receipt_key,
                    value={"admission": None},
                )
            if (
                original.get("admission") is None
                and original.get("invalid_context") is None
                and admission_key is not None
            ):
                candidate = await contexts.read_context(
                    db,
                    tenant_id=tenant_id,
                    binding_id=binding_id,
                    key=contexts.context_key("admission", binding_id, admission_key),
                )
                if candidate is not None:
                    admitted = SelfhostedTariffAdmission.model_validate(candidate)
                    if admitted.binding_id != binding_id or admitted.session != observation.session:
                        reason = "tariff_context_invalid"
                    elif admitted.admitted_at > observation.observed_at + _CLOCK_SKEW:
                        reason = "admission_after_request"
                    elif not _is_admitted(observation.model, admitted):
                        reason = "model_mismatch"
                    else:
                        original = await contexts.adopt_admission(
                            db,
                            tenant_id=tenant_id,
                            binding_id=binding_id,
                            key=receipt_key,
                            observation_id=observation.id,
                            admission=candidate,
                            deployment=admitted.model_id,
                            model=_admitted_model(admitted),
                            earliest_observed_at=admitted.admitted_at - _CLOCK_SKEW,
                        )
                        stored_model = _admitted_model(admitted)
            counted = original.get(contexts.COUNTED) is True
            if original.get("invalid_context") is not None:
                raise ValueError("receipt pricing context is corrupt")
            snapshot = original.get("admission")
            if snapshot is None:
                reason = reason or "admission_missing"
            else:
                identity = _SelfhostedBillingIdentity.model_validate(snapshot)
                if (
                    stored_model is None
                    and identity.binding_id == binding_id
                    and identity.session == observation.session
                    and _is_admitted(observation.model, identity)
                ):
                    billing_observation = observation.model_copy(
                        update={"model": _admitted_model(identity)}
                    )
                frozen = SelfhostedTariffAdmission.model_validate(snapshot)
                same_session = (frozen.binding_id, frozen.session) == (
                    binding_id,
                    observation.session,
                )
                if same_session and (charged := frozen.charged_to) is not None:
                    # Usage of an earlier turn, read now, bills whom that turn billed.
                    platform_user_id, channel_id = charged.platform_user_id, charged.channel_id
                    agent_id, exempt = charged.agent_id, charged.exempt
                    long_job = charged.long_job_id
                if not same_session or not _is_admitted(stored_model, frozen):
                    reason = "tariff_context_invalid"
                elif frozen.admitted_at > observation.observed_at + _CLOCK_SKEW:
                    reason = "admission_after_request"
                elif _is_admitted(observation.model, frozen):
                    # The admitted model is the accounting identity; never alter native meters.
                    billing_observation = observation.model_copy(
                        update={"model": _admitted_model(frozen)}
                    )
                    if observation.model is None:
                        reason = "model_unknown"
                    else:
                        price = frozen.price()
                        if frozen.tariff.infrastructure_usd is not None:
                            infrastructure_usd = frozen.tariff.infrastructure_usd
                else:
                    reason = "model_mismatch"
        except (ValueError, ArithmeticError):
            reason = "tariff_context_invalid"
        admitted, billed = price, None
        if observation.completeness != "measured":
            reason = f"usage_{observation.completeness}"
        elif reason is None and infrastructure_usd is None:
            reason = "infrastructure_unknown"
        elif reason is None and price is not None:
            billing_observation, bound = bounded_report(billing_observation, price)
            price = billable_price(billing_observation, price)
            reason = "web_search_unpriced" if price is None else None
        if reason is None and price is not None and infrastructure_usd is not None:
            try:
                billed = provider_cost_of(
                    billing_observation, price, infrastructure_usd=infrastructure_usd
                )
            except (ValueError, ArithmeticError):
                billed, reason = None, "pricing_invalid"
            if billed is None:
                reason = reason or "usage_counts_missing"
        if reason is not None:
            price, bound, billed = None, None, None
        # Shown until measured: the estimate of what it sent (`unmeasured_estimate`).
        shown, shown_price = billing_observation, price
        estimate = unmeasured_estimate(billing_observation)
        if estimate is not None and admitted is not None and infrastructure_usd is not None:
            shown, shown_price = estimate, billable_price(estimate, admitted)
            try:
                billed = (
                    None
                    if shown_price is None
                    else provider_cost_of(
                        estimate, shown_price, infrastructure_usd=infrastructure_usd
                    )
                )
            except (ValueError, ArithmeticError):
                billed = None
        # An exempt turn's usage is neither recorded nor charged, as a Claude one's is not.
        settled = not exempt and await record_observation_usage(
            db,
            binding_id=binding_id,
            observation=billing_observation,
            tenant_id=tenant_id,
            platform_user_id=platform_user_id,
            pricing=None,
            provider_price=price,
            infrastructure_usd=infrastructure_usd,
            billing_grain="model_request",
            markup=markup,
            channel_id=channel_id,
            agent_id=agent_id,
        )
        if settled:
            await usage_events.mark_capped(
                db, tenant_id=tenant_id, event_id=observation.id, capped=bound is not None
            )
            if long_job is not None:
                # A long job's stored cost follows its worker's usage, read late or not.
                await long_jobs.settle_cost(db, tenant_id=tenant_id, job_id=long_job)
            if bound is not None:
                capped_report(observation, bound, tenant_id=str(tenant_id))
        if exempt and (
            observation.completeness == "unknown" or contexts.awaits_record(observation)
        ):
            await contexts.note_unmeasured_exempt(
                db, tenant_id=tenant_id, binding_id=binding_id, request=observation
            )
        elif exempt:
            await contexts.clear_unmeasured_exempt(
                db, tenant_id=tenant_id, request_id=observation.id
            )
        if observation.turn_id is not None and not counted:
            counted = await conversations.note_request_cost(
                db,
                tenant_id=tenant_id,
                session_id=observation.session.id,
                turn_id=observation.turn_id,
                request_id=observation.id,
                cost=RequestCost(
                    usd=None if billed is None else billed.quantize(Decimal("0.000001")),
                    estimated=shown.estimated,
                    revision=observation.revision,
                ),
                measured=observation.completeness == "measured" and not shown.estimated,
                running=current_outcome.get() is not None,
            )
        # Even an invalid snapshot must not prevent the native receipt write.
        # Database failures still propagate and roll back the entire transaction.
        await contexts.note_pending_reason(
            db,
            tenant_id=tenant_id,
            binding_id=binding_id,
            key=receipt_key,
            revision=observation.revision,
            reason=reason,
            native_model=observation.model,
            counted=counted,
        )
        newest = await get_newest_usage_revision(db, binding_id, observation.id)
    if exempt or newest == observation.revision:  # a stale revision never replaces a newer debit
        LATE_TURN_COSTS.settle(
            shown, price=shown_price, infrastructure_usd=infrastructure_usd, markup=markup
        )
    if (outcome := current_outcome.get()) is not None:
        outcome.note_usage(
            billing_observation,
            metered=not exempt,
            provider_price=price,
            infrastructure_usd=infrastructure_usd,
        )
    return settled


async def replay_usage(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    binding_id: str,
    native: ResourceRef,
    events: Sequence[wire.Event],
    after: int,
    record: Callable[[UsageObservation], Awaitable[object]],
    turn_id: str | None = None,
) -> int:
    """Record the newest usage of each request in `events` past `after`, then advance the
    binding's replay cursor to the last event; the cursor reached.

    Earlier turns' usage is included: a reader can stop before the harness reports it.
    Only `turn_id`'s usage counts in the running reply's cost; another turn's is billed
    as its own turn admitted. Two readers of one session record each revision once, and
    the cursor never moves back.
    """
    from daimon.core.turn.outcomes import current_outcome
    from mux.drivers.selfhosted.normalize import usage

    receipts: dict[str, UsageObservation] = {}
    for event in events:
        if event.session_id != native.id:
            raise ScopeViolation(native.id, "foreign usage replay")
        if event.seq <= after:
            continue
        if event.type in ("usage", "model_request_started") or (
            event.type == "error"
            and event.data.get("kind") in ("usage_missing", "usage_unavailable")
        ):
            value = usage(event, native)
            prior = receipts.get(value.id)
            if prior is None or prior.revision < value.revision:
                receipts[value.id] = value
            elif prior.completeness == "unknown" and contexts.closed_estimate(value):
                # A start and its cut, one unknown revision: the cut's mark is kept.
                meter = {**prior.native_meter, **value.native_meter}
                receipts[value.id] = prior.model_copy(update={"native_meter": meter})
    for value in receipts.values():
        if turn_id is not None and value.turn_id == turn_id:
            await record(value)
            continue
        token = current_outcome.set(None)
        try:
            await record(value)
        finally:
            current_outcome.reset(token)
    cursor = max((event.seq for event in events), default=after)
    if cursor > after:
        async with sessionmaker() as db, db.begin():
            await contexts.advance_replay_cursor(
                db, tenant_id=tenant_id, binding_id=binding_id, seq=cursor
            )
    return cursor
