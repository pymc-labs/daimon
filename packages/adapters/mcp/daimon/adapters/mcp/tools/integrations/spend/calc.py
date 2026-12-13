"""The arithmetic of the two spend reports, with no I/O: billed cost joined with usage, and
the estimate per key at the list prices Daimon meters with (`daimon.core.pricing`).

There is one price table: `pricing.MODEL_PRICING`, by exact model name (a dated snapshot
reads as its alias). A model it doesn't list has no price here: it is named in the result
and left out of the total, never counted as free.
"""

from __future__ import annotations

import datetime as dt
from typing import Final, NamedTuple

from daimon.adapters.mcp.tools.integrations.spend.api import Cost, Usage
from daimon.core.pricing import MODEL_PRICING, ModelRates

NO_MODEL: Final = "Not tied to a model"
"""A billed cost with no model: not a token cost."""
WRITE_1H: Final = 2.0
"""A one-hour cache write, as a multiple of the input price (`pricing.AGENT_PRICING_SOURCE`;
the table's `cache_write` is the five-minute rate)."""


class Row(NamedTuple):
    day: dt.date
    model: str
    group: str
    """The workspace's id in the billed report ("" for the default one), the key's in the
    estimate."""
    usd: float | None
    """None: the model has no list price."""


def rates(model: str) -> ModelRates | None:
    return MODEL_PRICING.get(model)


def estimate(model: str, u: Usage) -> float | None:
    """One usage row at list price, rounded to six places, at the rate for prompts within a
    long-prompt limit (`long_prompt`). None for a model with no list price."""
    if (r := rates(model)) is None:
        return None
    cc = u.cache_creation
    per_million = (
        u.uncached_input_tokens * r.input
        + (cc.ephemeral_5m_input_tokens if cc else 0) * r.cache_write
        + (cc.ephemeral_1h_input_tokens if cc else 0) * r.input * WRITE_1H
        + u.cache_read_input_tokens * r.cache_read
        + u.output_tokens * r.output
    )
    return round(per_million / 1_000_000, 6)


def join(costs: list[tuple[dt.date, Cost]], usage: list[tuple[dt.date, Usage]]) -> list[Row]:
    """Billed cost per day, workspace and model: cents to dollars, duplicates added up, and
    a zero row for use with no cost as for cost with no use. `ValueError` on an amount that
    isn't a number."""
    usd: dict[tuple[dt.date, str, str], float] = {}
    for day, c in costs:
        k = (day, c.workspace_id or "", c.model or NO_MODEL)
        usd[k] = usd.get(k, 0.0) + float(c.amount) / 100.0
    used = {(day, u.workspace_id or "", u.model or NO_MODEL) for day, u in usage}
    return [
        Row(day, model, ws, round(usd.get((day, ws, model), 0.0), 6))
        for day, ws, model in sorted(usd.keys() | used)
    ]


def by_key(usage: list[tuple[dt.date, Usage]]) -> list[Row]:
    """One estimate per usage row that names a key."""
    return [
        Row(day, u.model or "", u.api_key_id, estimate(u.model or "", u))
        for day, u in usage
        if u.api_key_id is not None
    ]


def unpriced(rows: list[Row]) -> list[str]:
    """The models with no list price, so left out of the total."""
    return sorted({r.model or "an unnamed model" for r in rows if r.usd is None})


def long_prompt(rows: list[Row]) -> list[str]:
    """The priced models whose longer prompts cost more: the daily report can't tell a long
    prompt from a short one, so their estimate may be low."""
    return sorted(
        {r.model for r in rows if r.usd is not None and (p := rates(r.model)) and p.long_context}
    )


__all__ = ["NO_MODEL", "Row", "by_key", "estimate", "join", "long_prompt", "rates", "unpriced"]
