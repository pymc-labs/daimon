"""Each OpenAI model has a daily spend cap per tenant: the guard where no native cap exists."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast

import pytest
import pytest_asyncio
from daimon.core import _models
from daimon.core.accounting_outbox import record_observation_usage
from daimon.core.features.resolver import ResolvedFeature
from daimon.core.pricing import ProviderPrice, minimum_cost_of
from daimon.core.stores import mux_state
from daimon.core.stores.model_spend import model_spend_today, utc_midnight
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.notices import RefusalNouns, admission_refusal_text
from daimon.core.turn.openai_host import _check_daily_model_cap
from daimon.testing.factories import make_tenant
from mux.contracts.ids import ChannelRef, ModelRef, ResourceRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.contracts.usage import UsageObservation
from sqlalchemy import update
from sqlalchemy.ext.asyncio import async_sessionmaker

TENANT, OTHER = (
    uuid.UUID("4401aaaa-0000-4000-8000-000000004401"),
    uuid.UUID("4402bbbb-0000-4000-8000-000000004402"),
)
NOW = datetime(2026, 10, 23, 13, tzinfo=UTC)
ASTRA = ProviderPrice(
    "openai", "gpt-6-astra", NOW.date(), Decimal(10), Decimal(50), Decimal(1), Decimal(10)
)
LUNA = ProviderPrice(
    "openai",
    "gpt-6-luna",
    NOW.date(),
    Decimal("0.1"),
    Decimal("0.5"),
    Decimal("0.01"),
    Decimal("0.1"),
)
PRICES = {"gpt-6-astra": ASTRA, "gpt-6-luna": LUNA}


def binding(tenant: uuid.UUID, name: str) -> tuple[ProviderBinding, ResourceRef]:
    native = ResourceRef(
        provider="openai",
        kind="session",
        id=f"{name}-session",
        account_scope_id="daimon-deployment",
        tenant_id=str(tenant),
        account_id="account",
    )
    return (
        ProviderBinding(
            id=f"{name}-binding",
            provider="openai",
            profile="openai.persistent_workspace",
            thread=ThreadRef(
                channel=ChannelRef(tenant_id=str(tenant), platform="discord", channel_id="c"),
                thread_id=name,
            ),
            native_refs={"session": native.id},
            generation=1,
            config_revision=0,
        ),
        native,
    )


BINDINGS = {
    "astra": binding(TENANT, "astra"),
    "luna": binding(TENANT, "luna"),
    "other": binding(OTHER, "other"),
}


def usage(
    session: ResourceRef, model: str, *, at: datetime = NOW, id_: str = "obs"
) -> UsageObservation:
    return UsageObservation(
        id=id_,
        revision=1,
        session=session,
        model=ModelRef(provider="openai", id=model),
        turn_id="turn",
        grain="turn",
        basis="cumulative",
        input_tokens=200_000,
        output_tokens=100_000,
        observed_at=at,
        completeness="measured",
    )


@pytest_asyncio.fixture
async def sessions(db_preflight, db_engine, db_clean):
    sm = async_sessionmaker(db_engine, expire_on_commit=False)
    async with sm() as db, db.begin():
        await make_tenant(db, id=TENANT)
        await make_tenant(db, id=OTHER)
        for bound, _ in BINDINGS.values():
            await mux_state.put_binding(db, bound, expected_generation=0)
    return sm


async def record(sm, name: str, value: UsageObservation) -> None:
    bound, _ = BINDINGS[name]
    async with sm() as db, db.begin():
        await record_observation_usage(
            db,
            binding_id=bound.id,
            observation=value,
            tenant_id=uuid.UUID(bound.thread.channel.tenant_id),
            platform_user_id="person",
            pricing=None,
            provider_price=PRICES[value.model.id],
            # Infrastructure unknown: the usage stays pending, with no ledger debit.
            infrastructure_usd=None,
            channel_id="c",
            billing_grain="turn",
        )


async def spent(sm, model: str, *, tenant: uuid.UUID = TENANT, now: datetime = NOW) -> Decimal:
    async with sm() as db:
        return await model_spend_today(
            db,
            tenant_id=tenant,
            provider="openai",
            model=model,
            now=now,
            rates=PRICES[model],
        )


async def test_today_counts_only_this_tenants_model_since_midnight_utc(sessions):
    astra_session = BINDINGS["astra"][1]
    await record(sessions, "astra", usage(astra_session, "gpt-6-astra"))
    await record(
        sessions,
        "astra",
        usage(astra_session, "gpt-6-astra", at=utc_midnight(NOW) - timedelta(minutes=1), id_="y"),
    )
    await record(sessions, "luna", usage(BINDINGS["luna"][1], "gpt-6-luna"))
    await record(sessions, "other", usage(BINDINGS["other"][1], "gpt-6-astra"))

    expected = minimum_cost_of(usage(astra_session, "gpt-6-astra"), ASTRA)
    assert expected is not None and expected > 0
    assert await spent(sessions, "gpt-6-astra") == expected, "yesterday and others excluded"
    assert await spent(sessions, "gpt-6-astra", tenant=OTHER) == expected
    assert await spent(sessions, "gpt-6-astra", now=NOW + timedelta(days=1)) == 0, "it resets"


def _request(
    sm, *, cap: Decimal | None, worker: bool = False, chosen: ResolvedFeature | None = None
) -> Any:
    return SimpleNamespace(
        admission=SimpleNamespace(resolved=lambda key: chosen),
        tenant_id=TENANT,
        worker=SimpleNamespace() if worker else None,
        now=lambda: NOW,
        deps=SimpleNamespace(
            openai_daily_model_cap_usd=cap,
            sessionmaker=sm,
            markup=Decimal(1),
            provider_ceiling=None,
        ),
    )


def _revision(model: str) -> Any:
    return SimpleNamespace(backend="openai", model=model)


def runtime(model: str) -> Any:
    return cast(Any, SimpleNamespace(price=PRICES[model]))


@pytest.mark.parametrize("model", ["gpt-6-astra", "gpt-6-luna"])
async def test_the_cap_refuses_a_model_at_its_limit_and_leaves_others_alone(sessions, model):
    name = "astra" if model == "gpt-6-astra" else "luna"
    await record(sessions, name, usage(BINDINGS[name][1], model))
    used = await spent(sessions, model)

    with pytest.raises(AdmissionDenied) as refused:
        await _check_daily_model_cap(_request(sessions, cap=used), runtime(model), _revision(model))
    assert (refused.value.reason, refused.value.provider) == ("provider_daily_cap_reached", model)

    await _check_daily_model_cap(_request(sessions, cap=used + 1), runtime(model), _revision(model))
    other = "gpt-6-luna" if model == "gpt-6-astra" else "gpt-6-astra"
    await _check_daily_model_cap(_request(sessions, cap=used), runtime(other), _revision(other))


async def test_a_workspace_choice_lowers_the_operators_cap_and_never_raises_it(sessions):
    model = "gpt-6-astra"
    await record(sessions, "astra", usage(BINDINGS["astra"][1], model))
    used = await spent(sessions, model)
    lower = ResolvedFeature("daily_model_cap", str(used), "workspace")
    with pytest.raises(AdmissionDenied):
        await _check_daily_model_cap(
            _request(sessions, cap=used + 100, chosen=lower), runtime(model), _revision(model)
        )
    higher = ResolvedFeature("daily_model_cap", str(used + 100), "workspace")
    with pytest.raises(AdmissionDenied):
        await _check_daily_model_cap(
            _request(sessions, cap=used, chosen=higher), runtime(model), _revision(model)
        )
    # The built-in step is not a choice: the operator's cap alone decides.
    unset = ResolvedFeature("daily_model_cap", "1", "default")
    await _check_daily_model_cap(
        _request(sessions, cap=used + 1, chosen=unset), runtime(model), _revision(model)
    )
    # With no provider cap, a choice is the cap.
    with pytest.raises(AdmissionDenied):
        await _check_daily_model_cap(
            _request(sessions, cap=None, chosen=lower), runtime(model), _revision(model)
        )


async def test_no_cap_configured_checks_nothing(sessions):
    await _check_daily_model_cap(
        _request(sessions, cap=None), runtime("gpt-6-astra"), _revision("gpt-6-astra")
    )


def test_the_refusal_names_the_model_and_when_it_resets():
    text = admission_refusal_text(
        "provider_daily_cap_reached", RefusalNouns.for_platform("discord"), provider="gpt-6-astra"
    )
    assert "Today's GPT-6 Astra budget for this server is used up." in text
    assert "midnight UTC" in text and "DAIMON_" not in text


async def test_the_provider_ceiling_sums_every_tenant_and_refuses_at_its_limit(sessions):
    """The deployment's ceiling counts today's usage of every tenant on one provider."""
    from daimon.core.pricing import provider_price_on
    from daimon.core.stores.model_spend import provider_spend_today
    from daimon.core.turn.daily_model_cap import ProviderCeiling

    await record(sessions, "astra", usage(BINDINGS["astra"][1], "gpt-6-astra"))
    await record(sessions, "other", usage(BINDINGS["other"][1], "gpt-6-astra"))
    tariff = provider_price_on("gpt-6-astra", NOW.date())
    assert tariff is not None, "Astra has a current tariff"
    one = minimum_cost_of(usage(BINDINGS["astra"][1], "gpt-6-astra"), tariff)
    assert one is not None and one > 0
    async with sessions() as db:
        total = await provider_spend_today(db, provider="openai", now=NOW)
    assert total == 2 * one, "both tenants count"
    stored = _models.UsageObservation
    async with sessions() as db, db.begin():
        cleared = await db.execute(
            update(stored)
            .where(stored.provider == "openai", stored.observed_at.is_not(None))
            .values(provider=None, observed_at=None)
        )
    assert cleared.rowcount == 2, "the writer fills the indexed columns"
    async with sessions() as db:
        assert await provider_spend_today(db, provider="openai", now=NOW) == total, (
            "a row older code wrote without the indexed columns counts by its JSON"
        )

    await ProviderCeiling({"openai": total + 1}).check(sessions, provider="openai", now=NOW)
    with pytest.raises(AdmissionDenied) as refused:
        await ProviderCeiling({"openai": total}).check(sessions, provider="openai", now=NOW)
    assert (refused.value.reason, refused.value.provider) == (
        "provider_daily_ceiling_reached",
        "openai",
    ), refused.value
    text = admission_refusal_text(
        "provider_daily_ceiling_reached", RefusalNouns.for_platform("discord"), provider="openai"
    )
    assert "Today's OpenAI budget for this Daimon install is used up." in text, text


@pytest.mark.parametrize("limit", ["cap", "ceiling"])
async def test_a_selfhosted_turn_meets_the_daily_model_cap_and_the_ceiling(
    sessions, monkeypatch, limit
):
    """A self-hosted turn is refused before any harness call once its model's spend today
    reaches the cap, or every team's settled self-hosted spend today reaches the ceiling."""
    from daimon.core import selfhosted_models
    from daimon.core.selfhosted_models import OfferedModel
    from daimon.core.stores.model_spend import provider_spend_today
    from daimon.core.turn.daily_model_cap import ProviderCeiling
    from daimon.core.turn.selfhosted_deployment import PROFILE, prepare_selfhosted_turn

    async with sessions() as db, db.begin():
        for tenant, at, settled in (
            (TENANT, NOW, Decimal("0.25")),
            (OTHER, NOW, Decimal("0.5")),
            (TENANT, utc_midnight(NOW) - timedelta(minutes=1), Decimal(4)),
            (TENANT, NOW, None),  # priced from the tables: another provider's
        ):
            db.add(
                _models.UsageEvent(
                    tenant_id=tenant,
                    occurred_at=at,
                    managed_session_id="s",
                    event_id=str(uuid.uuid4()),
                    model="m",
                    settled_usd=settled,
                )
            )
    async with sessions() as db:
        assert await provider_spend_today(db, provider="selfhosted", now=NOW) == Decimal("0.75")
    price = ProviderPrice("selfhosted", "m", NOW.date(), Decimal(1), Decimal(2), Decimal(0))
    offered = OfferedModel(
        id="m",
        name="M",
        provider="lab",
        context_window=None,
        max_output_tokens=None,
        input=frozenset({"text"}),
        supports=frozenset(),
        price=price,
        request_usd=Decimal(0),
        price_source="table",
        fetched_at=NOW,
    )

    async def load_turn_setup(*_, **__):
        setup = SimpleNamespace(infrastructure_usd=Decimal(0), reply_limit_cents=None)
        return SimpleNamespace(model=offered, setup=setup)

    monkeypatch.setattr(selfhosted_models, "load_turn_setup", load_turn_setup)
    request = SimpleNamespace(
        admission=SimpleNamespace(
            agent=SimpleNamespace(id="agent_1"),
            backend_revision=SimpleNamespace(profile=PROFILE, model="m"),
            resolved=lambda key: None,
        ),
        selfhosted=None,
        tenant_id=TENANT,
        now=lambda: NOW,
        deps=SimpleNamespace(
            sessionmaker=sessions,
            settings=None,
            selfhosted_daily_model_cap_usd=Decimal(0) if limit == "cap" else Decimal(20),
            provider_ceiling=ProviderCeiling(
                {"selfhosted": Decimal(100) if limit == "cap" else Decimal("0.75")}
            ),
        ),
    )
    with pytest.raises(AdmissionDenied) as refused:
        await prepare_selfhosted_turn(cast(Any, request))
    reason = "provider_daily_cap_reached" if limit == "cap" else "provider_daily_ceiling_reached"
    assert refused.value.reason == reason


async def test_the_provider_ceiling_does_not_carry_a_read_across_midnight(sessions):
    """Yesterday's full ceiling must not refuse the first turns of the next UTC day."""
    from daimon.core.stores.model_spend import provider_spend_today
    from daimon.core.turn.daily_model_cap import ProviderCeiling

    await record(sessions, "astra", usage(BINDINGS["astra"][1], "gpt-6-astra"))
    async with sessions() as db:
        total = await provider_spend_today(db, provider="openai", now=NOW)
    ceiling = ProviderCeiling({"openai": total})
    with pytest.raises(AdmissionDenied):
        await ceiling.check(sessions, provider="openai", now=NOW)
    await ceiling.check(sessions, provider="openai", now=NOW + timedelta(days=1))


async def test_an_expired_or_missing_tariff_refuses_instead_of_counting_nothing(sessions):
    expired = ProviderPrice(
        "openai",
        "gpt-6-astra",
        NOW.date() - timedelta(days=30),
        Decimal(10),
        Decimal(50),
        Decimal(1),
        Decimal(10),
        valid_before=NOW.date() - timedelta(days=1),
    )
    for price in (expired, None):
        with pytest.raises(AdmissionDenied) as refused:
            await _check_daily_model_cap(
                _request(sessions, cap=Decimal(100)),
                cast(Any, SimpleNamespace(price=price)),
                _revision("gpt-6-astra"),
            )
        assert refused.value.reason == "provider_price_unavailable"


@pytest.mark.parametrize("model", ["gemini-4-argon", "gemini-4-carbon"])
@pytest.mark.parametrize(
    "day", [datetime(2026, 11, 30, 23, tzinfo=UTC), datetime(2026, 12, 1, tzinfo=UTC)]
)
async def test_a_model_is_admitted_on_each_side_of_its_price_change(sessions, model, day):
    """The intro rate ends and the standard rate starts with no unpriced day between."""
    from daimon.core.pricing import provider_prices
    from daimon.core.turn.daily_model_cap import check_daily_model_cap
    from daimon.core.turn.gemini import PROFILE

    request = _request(sessions, cap=None)
    request.now = lambda: day
    await check_daily_model_cap(
        request,
        provider="gemini",
        model=model,
        price=provider_prices(PROFILE, on=day.date()).get(("gemini", model)),
        cap=Decimal(100),
    )


async def test_a_malformed_usage_row_is_skipped_not_fatal(sessions, monkeypatch):
    from daimon.core.stores import model_spend

    await record(sessions, "astra", usage(BINDINGS["astra"][1], "gpt-6-astra"))

    def broken(*_args, **_kwargs):
        raise ValueError("cached tokens exceed input")

    monkeypatch.setattr(model_spend, "provider_cost_of", broken)
    assert await spent(sessions, "gpt-6-astra") == 0


def test_a_gemini_refusal_names_the_gemini_model():
    text = admission_refusal_text(
        "provider_daily_cap_reached",
        RefusalNouns.for_platform("discord"),
        provider="gemini-4-argon",
    )
    assert "Today's Gemini 4 Argon budget for this server is used up." in text


@pytest.mark.parametrize("count", [0, 2])
def test_a_gemini_grounding_call_other_than_search_is_logged_as_a_leak(count):
    """The real usage shape: a list of `{type, count}` per grounding tool; search is metered."""
    import structlog.testing
    from daimon.core.turn.gemini_prepare import _warn_on_grounding

    session = ResourceRef(
        provider="gemini",
        kind="session",
        id="g-session",
        account_scope_id="daimon-deployment",
        tenant_id=str(TENANT),
        account_id="account",
    )
    observation = UsageObservation(
        id="gemini:one:usage",
        revision=1,
        session=session,
        model=ModelRef(provider="gemini", id="gemini-3.8-flash"),
        grain="turn",
        basis="cumulative",
        input_tokens=10,
        output_tokens=5,
        native_meter={
            "total_input_tokens": 10,
            "grounding_tool_count": [
                {"type": "google_search", "count": 3},
                {"type": "url_context", "count": count},
            ],
        },
        completeness="measured",
        observed_at=NOW,
    )
    with structlog.testing.capture_logs() as logs:
        _warn_on_grounding(observation, tenant_id=TENANT, binding_id="b")
    leaks = [entry for entry in logs if entry["event"] == "turn.gemini_grounding_unexpected"]
    assert len(leaks) == (1 if count else 0)
    if count:
        assert leaks[0]["grounding_tool_count"] == count and leaks[0]["observation_id"]
        assert leaks[0]["grounding_types"] == ["url_context"]


class _Inner:
    def __init__(self) -> None:
        self.attempts: list[str] = []

    async def before_attempt(self, *, model, attempt) -> None:
        self.attempts.append(model.id)

    async def after_attempt(self, *, receipt) -> None:
        return None


class _Source:
    """The primary answers 503; any other create is recorded."""

    def __init__(self) -> None:
        self.created: list[str] = []

    async def create(self, request):
        from mux.errors import ProviderError

        model = request["agent_config"]["model"]
        self.created.append(model)
        if model == "gemini-3.8-flash":
            raise ProviderError("overloaded", retryable=True, native_code="503")
        return {"id": "interaction", "status": "in_progress"}


def _flash_request() -> dict[str, Any]:
    return {
        "agent": "antigravity",
        "agent_config": {"type": "antigravity", "model": "gemini-3.8-flash"},
    }


FLASH = ProviderPrice("gemini", "gemini-3.8-flash", NOW.date(), Decimal(1), Decimal(1), Decimal(1))
# A request whose clock reads NOW; the cap check itself is stubbed where it would run.
STUB_REQUEST = cast(Any, SimpleNamespace(now=lambda: NOW))


async def test_a_flash_fallback_past_its_cap_is_refused_before_it_is_created(monkeypatch):
    """A 503 on the primary moves down the chain; each fallback model is capped too."""
    from daimon.core.turn import daily_model_cap
    from daimon.core.turn.daily_model_cap import CappedFlashAccounting
    from mux.drivers.gemini.flash import FlashTransport

    checked: list[str] = []

    async def cap(_request, *, provider, model, price, cap):
        checked.append(model)
        if model != "gemini-3.8-flash":
            raise AdmissionDenied(reason="provider_daily_cap_reached", provider=model)

    monkeypatch.setattr(daily_model_cap, "check_daily_model_cap", cap)
    inner, source = _Inner(), _Source()
    prices = {"gemini-3.8-flash": FLASH, "gemini-flash-latest": FLASH}
    accounting = CappedFlashAccounting(inner, STUB_REQUEST, prices, Decimal(20))
    with pytest.raises(AdmissionDenied) as refused:
        await FlashTransport(cast(Any, source), accounting).create(_flash_request())

    assert refused.value.provider == "gemini-flash-latest"
    assert source.created == ["gemini-3.8-flash"], "the fallback was never created"
    assert checked == ["gemini-3.8-flash", "gemini-flash-latest"]
    assert inner.attempts == ["gemini-3.8-flash"], "no hold for the refused fallback"


async def test_a_model_without_a_tariff_never_runs_on_any_request():
    """gemini-flash-latest has no dated tariff: never run uncounted, first request or later."""
    from daimon.core.turn.daily_model_cap import CappedFlashAccounting
    from mux.drivers.gemini.flash import FlashAttempt
    from mux.errors import ProviderError

    inner = _Inner()
    accounting = CappedFlashAccounting(inner, STUB_REQUEST, {}, None)
    alias = ModelRef(provider="gemini", id="gemini-flash-latest")
    with pytest.raises(AdmissionDenied) as refused:
        await accounting.before_attempt(model=alias, attempt=1)
    assert (refused.value.reason, refused.value.provider) == (
        "provider_price_unavailable",
        "gemini-flash-latest",
    ), "the turn's own model without a tariff is refused plainly, even uncapped"
    with pytest.raises(ProviderError) as busy:
        await accounting.before_attempt(model=alias, attempt=2)
    assert (busy.value.category, busy.value.native_code) == ("overloaded", "503"), busy.value
    await accounting.after_attempt(
        receipt=FlashAttempt(model=alias, attempt=1, outcome="accepted", interaction_id="i1")
    )
    for attempt in (1, 2):  # a tool-result continuation, and its fallback
        with pytest.raises(ProviderError):
            await accounting.before_attempt(model=alias, attempt=attempt)
    assert inner.attempts == [], "no hold for a model that never runs"


async def test_a_continuation_is_never_refused_halfway(monkeypatch):
    """Once the turn's first request is accepted, later creates skip the cap check."""
    from daimon.core.turn import daily_model_cap
    from daimon.core.turn.daily_model_cap import CappedFlashAccounting
    from mux.drivers.gemini.flash import FlashAttempt

    checked: list[int] = []

    async def cap(_request, *, provider, model, price, cap):
        checked.append(1)

    monkeypatch.setattr(daily_model_cap, "check_daily_model_cap", cap)
    inner = _Inner()
    accounting = CappedFlashAccounting(
        inner, STUB_REQUEST, {"gemini-3.8-flash": FLASH}, Decimal(20)
    )
    flash = ModelRef(provider="gemini", id="gemini-3.8-flash")
    await accounting.before_attempt(model=flash, attempt=1)
    await accounting.after_attempt(
        receipt=FlashAttempt(model=flash, attempt=1, outcome="accepted", interaction_id="i1")
    )
    await accounting.before_attempt(model=flash, attempt=1)  # a tool-result continuation
    assert checked == [1], "the cap is checked once, as the turn starts"
    assert inner.attempts == ["gemini-3.8-flash", "gemini-3.8-flash"]


async def test_holds_settle_through_the_capped_accounting(monkeypatch):
    """`HoldSettlement` is a runtime Protocol: the wrapper must satisfy it itself."""
    from daimon.core.pricing import provider_prices
    from daimon.core.turn import gemini_prepare
    from daimon.core.turn.daily_model_cap import CappedFlashAccounting
    from daimon.core.turn.gemini_prepare import _settle_hold  # pyright: ignore[reportPrivateUsage]
    from daimon.core.turn.gemini_state import HoldSettlement

    class _Settling(_Inner):
        def __init__(self) -> None:
            super().__init__()
            self.settled: list[tuple[str, str]] = []

        async def settle(self, *, interaction_id, model, actual_usd) -> bool:
            self.settled.append((interaction_id, model))
            return True

    inner = _Settling()
    accounting = CappedFlashAccounting(inner, cast(Any, None), {}, Decimal(20))
    assert isinstance(accounting, HoldSettlement)
    price = {model: p for (_, model), p in provider_prices("gemini.inline_reuse").items()}[
        "gemini-3.8-flash"
    ]
    session = ResourceRef(
        provider="gemini",
        kind="session",
        id="g-session",
        account_scope_id="daimon-deployment",
        tenant_id=str(TENANT),
        account_id="account",
    )
    observation = UsageObservation(
        id="gemini:one:usage",
        revision=1,
        session=session,
        model=ModelRef(provider="gemini", id="gemini-3.8-flash"),
        grain="turn",
        basis="cumulative",
        input_tokens=10,
        output_tokens=5,
        completeness="measured",
        observed_at=NOW,
        final=True,
    )
    monkeypatch.setattr(gemini_prepare, "provider_cost_of", lambda *_a, **_k: Decimal("0.01"))
    await _settle_hold(accounting, observation, price)
    assert inner.settled == [("one", "gemini-3.8-flash")]
