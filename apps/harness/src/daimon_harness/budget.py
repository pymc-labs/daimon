"""A turn's spend, read against `limits.max_cost_usd`."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from decimal import Decimal, InvalidOperation

from mux.drivers.selfhosted.wire import ModelPrice
from pydantic import JsonValue

ZERO = Decimal(0)
PER_TOKENS = Decimal(1_000_000)


def count(usage: Mapping[str, JsonValue], name: str) -> int:
    value = usage.get(name)
    return value if isinstance(value, int) else 0


def rate(value: str | None, default: Decimal = ZERO) -> Decimal:
    return default if value is None else Decimal(value)


def usage_cost(usage: Mapping[str, JsonValue], price: ModelPrice | None) -> Decimal:
    """What one request cost: the provider's reported cost, else the model's listed price,
    else 0 (a request nothing prices; its usage is already flagged missing)."""
    reported = usage.get("cost_usd")
    if isinstance(reported, str):
        try:
            return Decimal(reported)
        except InvalidOperation:
            pass
    if price is None or price.source == "free":
        return ZERO
    total, cached, written = (
        count(usage, "input_tokens"),
        count(usage, "cached_input_tokens"),
        count(usage, "cache_write_tokens"),
    )
    # An unlisted cache rate is the input rate; a listed "0" is free, as Daimon bills it.
    plain = rate(price.input)
    cache_read, cache_write = rate(price.cache_read, plain), rate(price.cache_write, plain)
    out = rate(price.output)
    if (tier := price.long_context) is not None and total > tier.above_input_tokens:
        # The request crossed the size tier: the whole request is billed at its rates.
        plain, cache_read, cache_write = (
            rate_ * Decimal(tier.input_multiplier) for rate_ in (plain, cache_read, cache_write)
        )
        out *= Decimal(tier.output_multiplier)
    uncached = max(total - cached - written, 0)
    tokens = uncached * plain + cached * cache_read + written * cache_write
    tokens += count(usage, "output_tokens") * out
    return (
        tokens / PER_TOKENS
        + count(usage, "web_searches") * rate(price.web_search)
        + rate(price.request)
    )


def spent(
    usages: Iterable[Mapping[str, JsonValue]], price: ModelPrice | None, unmeasured: int = 0
) -> Decimal:
    """What the measured requests cost, with each `unmeasured` one (started, or waiting for a
    late report) held at the dearest measured, as the host's own guard holds it."""
    costs = [usage_cost(usage, price) for usage in usages]
    return sum(costs, ZERO) + unmeasured * max(costs, default=ZERO)
