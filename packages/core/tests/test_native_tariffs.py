"""Published Standard tariffs preserve exact-versus-floor semantics offline."""

import os
import socket
from dataclasses import FrozenInstanceError, replace
from datetime import UTC, date, datetime, timedelta, tzinfo
from decimal import Decimal, localcontext
from pathlib import Path

import httpx
import pytest
from daimon.core import pricing
from mux.contracts.ids import ModelRef, ResourceRef
from mux.contracts.usage import UsageObservation
from mux.profiles.gemini import OPT_IN_MODELS


@pytest.fixture(autouse=True)
def fixed_source_date(monkeypatch):
    class CheckedClock(datetime):
        @classmethod
        def now(cls, tz=None):
            assert tz is UTC
            return datetime(2026, 10, 14, tzinfo=UTC)

    monkeypatch.setattr(pricing, "datetime", CheckedClock)


def usage(price, **changes):
    return UsageObservation(
        **dict(
            id="usage",
            revision=1,
            session=ResourceRef(
                provider=price.provider,
                kind="session",
                id="session",
                tenant_id="tenant",
                account_scope_id="account",
            ),
            model=ModelRef(provider=price.provider, id=price.model),
            grain="session",
            basis="cumulative",
            observed_at=datetime(2026, 10, 14, tzinfo=UTC),
            completeness="measured",
            native_meter={},
            input_tokens=100,
            input_cached_tokens=10,
            input_cache_write_tokens=0,
            output_tokens=20,
        )
        | changes
    )


@pytest.mark.parametrize(
    "profile,model,expected",
    [
        ("openai.persistent_workspace", "gpt-6-luna", (".10", ".50", ".01", ".125")),
        ("gemini.inline_reuse", "gemini-3.5-flash-lite", (".30", "2.50", ".03", None)),
        ("gemini.inline_reuse", "gemini-3.8-flash", (".75", "3.75", ".075", None)),
    ],
)
def test_official_rows_are_shared_immutable_and_dated(profile, model, expected):
    rows = pricing.provider_prices(profile)
    price = next(value for value in rows.values() if value.model == model)
    assert (price.input, price.output, price.cache_read, price.cache_write) == tuple(
        None if value is None else Decimal(value) for value in expected
    )
    assert price.checked_on == date(2026, 10, 14)
    assert pricing.provider_prices(profile)[(price.provider, model)] is price
    with pytest.raises(TypeError):
        rows[(price.provider, "unknown")] = price
    with pytest.raises(FrozenInstanceError):
        price.input = Decimal(0)


def test_unsupported_models_and_profiles_are_absent():
    assert not pricing.provider_prices("anthropic.managed_agents")
    assert not pricing.provider_prices("unknown.profile")
    assert ("gemini", "gemini-pro") not in pricing.provider_prices("gemini.inline_reuse")


def test_luna_long_context_rates_and_unknown_write_keep_exact_actual_pending():
    price = pricing.provider_prices("openai.persistent_workspace")[("openai", "gpt-6-luna")]
    assert pricing.provider_cost_of(usage(price), price, infrastructure_usd=Decimal(0)) == Decimal(
        ".0000191"
    )
    assert (
        pricing.provider_cost_of(
            usage(price, input_tokens=272_000), price, infrastructure_usd=Decimal(0)
        )
        is not None
    )
    # Past 272k input one request takes the official rule: 2x input and cache, 1.5x output.
    aggregate = usage(price, input_tokens=272_001)
    request = usage(price, input_tokens=272_001, grain="model_request")
    assert pricing.provider_cost_of(request, price, infrastructure_usd=Decimal(0)) == Decimal(
        ".0544134"
    ), "a long request settles at the long-context rates"
    assert pricing.provider_cost_of(aggregate, price, infrastructure_usd=Decimal(0)) == Decimal(
        ".0272092"
    ), "a total of many requests keeps the base rates"
    # OpenAI's turn meter never counts cache writes (ROOT D2=B): an unknown write is
    # priced as no write, an estimate marked on its debit, never above the counts.
    unreported = usage(price, input_cache_write_tokens=None)
    assert pricing.unreported_cache_writes(unreported, price)
    assert pricing.provider_cost_of(
        unreported, price, infrastructure_usd=Decimal(0)
    ) == pricing.provider_cost_of(
        usage(price, input_cache_write_tokens=0), price, infrastructure_usd=Decimal(0)
    )
    assert pricing.provider_cost_of(usage(price), price, infrastructure_usd=None) is None


def test_gemini_exact_rates_do_not_double_count_reasoning_or_erase_unknown_runtime():
    price = pricing.provider_prices("gemini.inline_reuse")[("gemini", "gemini-3.5-flash-lite")]
    value = usage(price, output_reasoning_tokens=15)
    with localcontext() as arithmetic:
        arithmetic.prec = 6
        assert pricing.provider_cost_of(
            value, price, infrastructure_usd=Decimal(".000123456789")
        ) == Decimal(".000200756789")
    assert pricing.provider_cost_of(value, price, infrastructure_usd=None) is None
    assert (
        pricing.provider_cost_of(
            usage(price, input_cached_tokens=None), price, infrastructure_usd=Decimal(0)
        )
        is None
    )


def test_published_expiry_and_future_source_refuse_floor_and_exact_cost(monkeypatch):
    price = pricing.provider_prices("gemini.inline_reuse")[("gemini", "gemini-3.8-flash")]
    for observed in (datetime(2026, 10, 13, tzinfo=UTC), datetime(2027, 1, 1, tzinfo=UTC)):
        value = usage(price, observed_at=observed)
        assert pricing.minimum_cost_of(value, price) is None
        assert pricing.provider_cost_of(value, price, infrastructure_usd=Decimal(0)) is None
    _clock(monkeypatch, date(2027, 1, 1))
    rows = pricing.provider_prices("gemini.inline_reuse")
    assert rows[("gemini", "gemini-3.8-flash")].input == Decimal("1.50"), "its successor row"
    assert ("gemini", "gemini-3.5-flash-lite") in rows


@pytest.mark.parametrize(
    "changes",
    [
        {"max_priced_input_tokens": -1},
        {"max_priced_input_tokens": True},
        {"valid_before": date(2026, 10, 14)},
    ],
)
def test_invalid_applicability_refuses(changes):
    price = pricing.provider_prices("openai.persistent_workspace")[("openai", "gpt-6-luna")]
    with pytest.raises(ValueError):
        replace(price, **changes)


def test_owner_supplier_is_cold_without_environment_file_or_transport_reads(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("tariff supplier attempted environment or transport I/O")

    with monkeypatch.context() as cold:
        cold.setattr(os, "getenv", forbidden)
        cold.setattr(Path, "read_text", forbidden)
        cold.setattr(Path, "read_bytes", forbidden)
        cold.setattr(socket, "socket", forbidden)
        cold.setattr(httpx, "Client", forbidden)
        cold.setattr(httpx, "AsyncClient", forbidden)
        assert len(pricing.provider_prices("openai.persistent_workspace")) == 1
        assert len(pricing.provider_prices("gemini.inline_reuse")) == 2
        assert not pricing.provider_prices("unknown.profile")


def test_supplier_identity_comes_from_profiles_and_uses_utc_not_host_date(monkeypatch):
    from mux.profiles import INLINE_REUSE, PERSISTENT_WORKSPACE

    class HostDate(date):
        @classmethod
        def today(cls):
            raise AssertionError("supplier consulted host-local date")

    monkeypatch.setattr(pricing, "date", HostDate)
    for profile in (INLINE_REUSE, PERSISTENT_WORKSPACE):
        rows = pricing.provider_prices(profile.profile_id)
        assert rows
        assert all(
            key == (profile.provider, price.model) and price.provider == profile.provider
            for key, price in rows.items()
        )


def _clock(monkeypatch: pytest.MonkeyPatch, day: date) -> None:
    class Clock(datetime):
        @classmethod
        def now(cls, tz: tzinfo | None = None) -> datetime:  # pyright: ignore[reportIncompatibleMethodOverride]
            assert tz is UTC
            return datetime(day.year, day.month, day.day, tzinfo=UTC)

    monkeypatch.setattr(pricing, "datetime", Clock)


@pytest.mark.parametrize("model", ["gemini-4-argon", "gemini-4-carbon"])
def test_intro_tariff_prices_cached_input_at_five_percent_of_input(
    monkeypatch: pytest.MonkeyPatch, model: str
) -> None:
    _clock(monkeypatch, date(2026, 11, 30))
    price = pricing.provider_prices("gemini.inline_reuse")[("gemini", model)]
    assert (price.input, price.output, price.cache_read, price.cache_write) == (
        Decimal("2.00"),
        Decimal("10.00"),
        Decimal("0.10"),
        None,
    )
    assert price.cache_read == price.input * Decimal("0.05")
    assert price.valid_before == date(2026, 12, 1)
    # 100 inclusive input with 10 cached: 90 x $2 + 10 x $0.10 + 20 output x $10, per 1M.
    value = usage(price, observed_at=datetime(2026, 11, 30, tzinfo=UTC))
    assert pricing.provider_cost_of(value, price, infrastructure_usd=Decimal(0)) == Decimal(
        ".000381"
    )
    all_cached = usage(
        price, input_cached_tokens=100, observed_at=datetime(2026, 11, 30, tzinfo=UTC)
    )
    assert pricing.provider_cost_of(all_cached, price, infrastructure_usd=Decimal(0)) == Decimal(
        ".00021"
    )


@pytest.mark.parametrize(
    ("model", "start"),
    [("gemini-4-hydrogen", date(2026, 11, 15)), ("gemini-helium", date(2026, 12, 18))],
)
def test_hydrogen_and_helium_have_one_flat_tariff(
    monkeypatch: pytest.MonkeyPatch, model: str, start: date
) -> None:
    for day in (start, date(2026, 12, 31), date(2030, 1, 1)):
        _clock(monkeypatch, day)
        price = pricing.provider_prices("gemini.inline_reuse")[("gemini", model)]
        assert (price.input, price.output, price.cache_read, price.valid_before) == (
            Decimal("1.50"),
            Decimal("7.50"),
            Decimal("0.075"),
            None,
        ), f"flat rates on {day}"
    _clock(monkeypatch, start - timedelta(days=1))
    assert ("gemini", model) not in pricing.provider_prices("gemini.inline_reuse"), (
        "no price before its start date"
    )


def test_neon_has_one_flat_tariff(monkeypatch: pytest.MonkeyPatch) -> None:
    for day in (date(2026, 11, 24), date(2026, 12, 1), date(2030, 1, 1)):
        _clock(monkeypatch, day)
        price = pricing.provider_prices("gemini.inline_reuse")[("gemini", "gemini-4-neon")]
        assert (price.input, price.output, price.cache_read, price.valid_before) == (
            Decimal("3.00"),
            Decimal("15.00"),
            Decimal("0.15"),
            None,
        ), f"flat rates on {day}"
        assert price.cache_read == price.input * Decimal("0.05")
        # 90 x $3 + 10 cached x $0.15 + 20 output x $15, per 1M.
        value = usage(price, observed_at=datetime(day.year, day.month, day.day, tzinfo=UTC))
        assert pricing.provider_cost_of(value, price, infrastructure_usd=Decimal(0)) == Decimal(
            ".0005715"
        )
        assert pricing.provider_price_on("gemini-4-neon", day) is price, "settlement picks it too"
    _clock(monkeypatch, date(2026, 11, 23))
    assert ("gemini", "gemini-4-neon") not in pricing.provider_prices("gemini.inline_reuse"), (
        "no price before its checked date"
    )
    assert pricing.provider_price_on("gemini-4-neon", date(2026, 11, 23)) is None


@pytest.mark.parametrize(
    ("model", "before", "after"),
    [
        ("gemini-4-argon", ("2.00", "10.00", "0.10"), ("4.00", "20.00", "0.20")),
        ("gemini-4-carbon", ("2.00", "10.00", "0.10"), ("4.00", "20.00", "0.20")),
        ("gemini-3.8-flash", ("0.75", "3.75", "0.075"), ("1.50", "7.50", "0.15")),
    ],
)
def test_a_successor_row_takes_over_on_its_start_date(
    monkeypatch: pytest.MonkeyPatch,
    model: str,
    before: tuple[str, str, str],
    after: tuple[str, str, str],
) -> None:
    """A successor's `checked_on` is its start date: the day before it the old row prices."""
    start = date(2027, 1, 1) if model == "gemini-3.8-flash" else date(2026, 12, 1)
    for day, rates in ((start - timedelta(days=1), before), (start, after)):
        _clock(monkeypatch, day)
        price = pricing.provider_prices("gemini.inline_reuse")[("gemini", model)]
        assert (price.input, price.output, price.cache_read) == tuple(map(Decimal, rates)), (
            f"{model} on {day}"
        )
        assert pricing.provider_price_on(model, day) is price, "settlement picks the same row"


@pytest.mark.parametrize("model", OPT_IN_MODELS)
def test_gemini_4_cache_writes_are_billed_from_their_start_date(
    monkeypatch: pytest.MonkeyPatch, model: str
) -> None:
    """From 2027-01-12 a write costs 1.25x input. Google reports no count, so it is an estimate."""

    def cost(row: pricing.ProviderPrice, day: int, written: int | None) -> Decimal | None:
        turn = usage(
            row,
            input_cache_write_tokens=written,
            observed_at=datetime(2027, 1, day, tzinfo=UTC),
        )
        assert pricing.unreported_cache_writes(turn, row) is (day == 12 and written is None)
        return pricing.provider_cost_of(turn, row, infrastructure_usd=Decimal(0))

    _clock(monkeypatch, date(2027, 1, 11))
    before = pricing.provider_prices("gemini.inline_reuse")[("gemini", model)]
    assert before.cache_write is None
    _clock(monkeypatch, date(2027, 1, 12))
    price = pricing.provider_prices("gemini.inline_reuse")[("gemini", model)]
    assert price == replace(
        before, checked_on=date(2027, 1, 12), cache_write=before.input * Decimal("1.25")
    ), "no other rate changes"
    assert pricing.provider_price_on(model, date(2027, 1, 12)) is price, "settlement picks it too"

    unreported = cost(price, 12, None)
    assert unreported is not None, "the turn settles"
    assert unreported == cost(before, 11, None), "priced as if nothing was written"
    counted = cost(price, 12, 40)
    assert counted is not None
    assert counted - unreported == 40 * before.input * Decimal("0.25") / 1_000_000, (
        "a count is billed if Google ever reports one"
    )


def test_gemini_3_cache_writes_stay_free(monkeypatch: pytest.MonkeyPatch) -> None:
    _clock(monkeypatch, date(2027, 1, 12))
    prices = pricing.provider_prices("gemini.inline_reuse")
    assert prices[("gemini", "gemini-3.8-flash")].cache_write is None


@pytest.mark.parametrize("model", OPT_IN_MODELS)
def test_an_opt_in_model_never_lapses(monkeypatch: pytest.MonkeyPatch, model: str) -> None:
    released = {"gemini-helium": date(2026, 12, 18)}
    for day in (date(2026, 12, 1), date(2026, 12, 18), date(2027, 1, 1), date(2035, 1, 1)):
        if day < released.get(model, day):
            continue
        _clock(monkeypatch, day)
        assert ("gemini", model) in pricing.provider_prices("gemini.inline_reuse")
        assert pricing.provider_price_expired_on("gemini.inline_reuse", "gemini", model) is None
    assert not [each for each in pricing.price_expiries() if each[1] == model]


def test_expiry_is_reported_only_after_a_lapsing_models_last_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A synthetic dated row with no successor, so expiry stays covered."""
    row = pricing.ProviderPrice(
        "gemini",
        "gemini-synthetic",
        date(2026, 10, 22),
        Decimal("2.00"),
        Decimal("10.00"),
        Decimal("0.10"),
        valid_before=date(2026, 12, 1),
    )
    monkeypatch.setattr(pricing, "_PROVIDER_PRICING", {"gemini.inline_reuse": (row,)})

    def expired():
        return pricing.provider_price_expired_on(
            "gemini.inline_reuse", "gemini", "gemini-synthetic"
        )

    _clock(monkeypatch, date(2026, 11, 30))
    assert expired() is None
    assert ("gemini", "gemini-synthetic") in pricing.provider_prices("gemini.inline_reuse")
    _clock(monkeypatch, date(2026, 12, 1))
    assert expired() == date(2026, 11, 30)
    assert ("gemini", "gemini-synthetic") not in pricing.provider_prices("gemini.inline_reuse")
    assert pricing.price_expiries() == (
        ("gemini.inline_reuse", "gemini-synthetic", date(2026, 12, 1)),
    )
    assert pricing.provider_price_expired_on("gemini.inline_reuse", "gemini", "unknown") is None


def test_a_model_with_a_row_in_force_does_not_report_expiry() -> None:
    assert (
        pricing.provider_price_expired_on("gemini.inline_reuse", "gemini", "gemini-3.5-flash-lite")
        is None
    )
