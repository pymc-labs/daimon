"""Model discovery: what each provider offers and at what price, served as `/v0/models`."""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import ROUND_CEILING, Decimal, InvalidOperation
from pathlib import Path

import httpx
from mux.drivers.selfhosted.wire import LongContextPrice, ModelEntry, ModelPrice, ModelsResponse
from pydantic import AwareDatetime, BaseModel, JsonValue, ValidationError

from .providers import (
    ApiStyle,
    Provider,
    ProviderRegistry,
    auth_headers,
    carried_input,
    make_price,
    provider_search_price,
)

logger = logging.getLogger("daimon_harness.catalog")

# A model whose provider says nothing about its context window gets this, so a
# plain OpenAI-compatible list stays usable.
DEFAULT_CONTEXT_WINDOW = 32768
# A failed refresh is tried again this soon, however long a good one stays fresh.
FAILURE_RETRY_S = 30.0
CHAT_ROUTE: Mapping[ApiStyle, str] = {
    "chat_completions": "/chat/completions",
    "responses": "/responses",
    "messages": "/messages",
}
# Audio parts are not probed on a chat provider, so they stay out of `input`; video follows
# `carried_input`, as on every entry.
UNPROBED_INPUT: Mapping[ApiStyle, frozenset[str]] = {
    "chat_completions": frozenset({"audio"}),
    "responses": frozenset(),
    "messages": frozenset(),
}
# A provider's `supported_parameters` that mean a capability of ours.
SUPPORT_PARAMETERS: Mapping[str, frozenset[str]] = {
    "tools": frozenset({"tools"}),
    "effort": frozenset({"reasoning", "reasoning_effort"}),
}
TOKEN_RATES = (
    "prompt",
    "completion",
    "internal_reasoning",
    "input_cache_read",
    "input_cache_write",
    "input_cache_write_1h",
)
EFFORTS = ("minimal", "low", "medium", "high", "xhigh", "max")  # lowest first
MILLION = Decimal(1_000_000)
MULTIPLIER_STEP = Decimal("0.0001")

type Item = dict[str, JsonValue]


class ModelsUnavailableError(Exception):
    """No provider has ever been read, so there is nothing to serve."""


def as_item(value: JsonValue) -> Item:
    return value if isinstance(value, dict) else {}


def rate(value: JsonValue) -> Decimal | None:
    """A USD amount from a provider's string; None when missing, `-1` (dynamic) or invalid."""
    if not isinstance(value, (str, int, float)) or isinstance(value, bool):
        return None
    try:
        amount = Decimal(str(value))
    except InvalidOperation:
        return None
    return amount if amount.is_finite() and amount >= 0 else None


def plain(amount: Decimal) -> str:
    return format(amount.normalize(), "f")


def ceiling(*amounts: Decimal | None) -> Decimal | None:
    present = [amount for amount in amounts if amount is not None]
    return max(present) if present else None


def tier_multiplier(tiers: list[Item], base: Mapping[str, Decimal | None], keys: list[str]) -> str:
    """The largest tier-to-base ratio over the given rates, rounded up, at least one."""
    ratios = [
        tier_rate / base_rate
        for tier in tiers
        for key in keys
        if (tier_rate := rate(tier.get(key))) is not None and (base_rate := base[key])
    ]
    largest = max([Decimal(1), *ratios])
    return plain(largest.quantize(MULTIPLIER_STEP, rounding=ROUND_CEILING))


def long_context(tiers: list[Item], base: Mapping[str, Decimal | None]) -> LongContextPrice | None:
    """The size tier: the lowest threshold, the largest ratio per side (input, output)."""
    thresholds = [
        int(limit)
        for tier in tiers
        if (limit := rate(tier.get("min_prompt_tokens"))) is not None and limit > 0
    ]
    if not thresholds:
        return None
    input_side = tier_multiplier(tiers, base, ["prompt", "input_cache_read", "input_cache_write"])
    output_side = tier_multiplier(tiers, base, ["completion"])
    if input_side == output_side == "1":
        return None
    return LongContextPrice(
        above_input_tokens=min(thresholds),
        input_multiplier=input_side,
        output_multiplier=output_side,
    )


def gateway_price(provider: Provider, pricing: Item, now: datetime) -> ModelPrice | None:
    """A price from a gateway's per-token list, as a ceiling.

    Time-of-day windows can sit above the base rate, so each rate is the highest
    across the base and every window. A size tier becomes `long_context`. A model
    with no per-token rate (an auto-router) has no price. Output is the dearer of the
    answer and thinking rates, a cache write the dearer of its two lifetimes.
    """
    base = {key: rate(pricing.get(key)) for key in TOKEN_RATES}
    if base["prompt"] is None and base["completion"] is None:
        return None
    raw = pricing.get("overrides")
    overrides = [as_item(o) for o in raw] if isinstance(raw, list) else []
    tiers = [o for o in overrides if "min_prompt_tokens" in o]
    windows = [o for o in overrides if "min_prompt_tokens" not in o]
    top = {key: ceiling(base[key], *(rate(w.get(key)) for w in windows)) for key in TOKEN_RATES}

    def per_million(*keys: str) -> str | None:
        amount = ceiling(*(top[key] for key in keys))
        return plain(amount * MILLION) if amount is not None else None

    search = rate(pricing.get("web_search"))
    request = rate(pricing.get("request"))
    return ModelPrice(
        input=per_million("prompt"),
        output=per_million("completion", "internal_reasoning"),  # thinking is output
        cache_read=per_million("input_cache_read"),
        cache_write=per_million("input_cache_write", "input_cache_write_1h"),
        web_search=plain(search) if search is not None else provider_search_price(provider),
        request=plain(request) if request else None,
        long_context=long_context(tiers, base),
        source=provider.price,
        as_of=now,
    )


def is_listable(provider: Provider, item: Item, today: date) -> bool:
    """Chat route, text output, not expired. Absent fields mean a plain list: keep it."""
    endpoints = item.get("endpoints")
    if isinstance(endpoints, list) and not any(
        isinstance(e, str) and e.endswith(CHAT_ROUTE[provider.api]) for e in endpoints
    ):
        return False
    outputs = as_item(item.get("architecture")).get("output_modalities")
    if isinstance(outputs, list) and "text" not in outputs:
        return False
    expires = item.get("expiration_date")
    if isinstance(expires, str):
        try:
            return date.fromisoformat(expires[:10]) >= today
        except ValueError:
            return True
    return True


def positive_int(value: JsonValue) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) and value > 0 else None


def string_list(value: JsonValue) -> list[str] | None:
    return [v for v in value if isinstance(v, str)] if isinstance(value, list) else None


def discovered_entry(provider: Provider, item: Item, now: datetime) -> ModelEntry | None:
    upstream = item.get("id")
    if not isinstance(upstream, str) or not upstream or not is_listable(provider, item, now.date()):
        return None
    defaults = provider.defaults
    top = as_item(item.get("top_provider"))
    modalities = string_list(as_item(item.get("architecture")).get("input_modalities"))
    params = string_list(item.get("supported_parameters"))
    name = item.get("name")
    supports = (
        [
            label
            for label, wanted in (
                ("tools", {"tools"}),
                ("effort", {"reasoning", "reasoning_effort"}),
            )
            if wanted & set(params)
        ]
        if params is not None
        else list(defaults.supports or [])
    )
    if provider.web_search_tool is not None and "web_search" not in supports:
        supports.append("web_search")
    unprobed = UNPROBED_INPUT[provider.api]
    inputs = carried_input(
        provider,
        [m for m in modalities or () if m not in unprobed]
        or [m for m in defaults.input or () if m not in unprobed],
    )
    pricing = as_item(item.get("pricing"))
    price = (
        make_price("free", None, now, None)
        if provider.price == "free"
        else gateway_price(provider, pricing, now)
        if pricing
        else None
    ) or make_price(provider.price, defaults.price, now, provider_search_price(provider))
    return ModelEntry(
        id=f"{provider.id}/{upstream}",
        provider=provider.id,
        name=name if isinstance(name, str) and name else upstream,
        context_window=positive_int(item.get("context_length"))
        or positive_int(top.get("context_length"))
        or defaults.context_window
        or DEFAULT_CONTEXT_WINDOW,
        max_output_tokens=positive_int(top.get("max_completion_tokens"))
        or defaults.max_output_tokens,
        input=inputs or ["text"],
        supports=supports,
        price=price,
    )


def parse_models(provider: Provider, payload: JsonValue, now: datetime) -> list[ModelEntry]:
    """Read a provider's `/models` body: a gateway's rich list or a plain OpenAI-style one.

    Entries that are not usable are skipped; an unreadable body yields none.
    """
    rows = payload if isinstance(payload, list) else as_item(payload).get("data")
    entries: dict[str, ModelEntry] = {}
    for row in rows if isinstance(rows, list) else []:
        try:
            entry = discovered_entry(provider, as_item(row), now)
        except ValidationError:
            continue
        if entry is not None:
            entries.setdefault(entry.id, entry)
    return list(entries.values())


def quiet_effort(item: Item) -> str | None:
    """The effort a call that asks for none sends, by the list's `reasoning`: "none" where
    thinking can be turned off, the lowest effort where it cannot."""
    reasoning = as_item(item.get("reasoning"))
    if reasoning.get("mandatory") is not True:
        return "none" if reasoning else None
    supported = string_list(reasoning.get("supported_efforts")) or []
    return next((effort for effort in EFFORTS if effort in supported), None)


def quiet_efforts(provider: Provider, payload: JsonValue) -> dict[str, str]:
    rows = payload if isinstance(payload, list) else as_item(payload).get("data")
    found: dict[str, str] = {}
    for row in rows if isinstance(rows, list) else []:
        item = as_item(row)
        upstream, effort = item.get("id"), quiet_effort(item)
        if isinstance(upstream, str) and effort is not None:
            found[f"{provider.id}/{upstream}"] = effort
    return found


class CachedProvider(BaseModel):
    base_url: str
    fetched_at: AwareDatetime
    models: list[ModelEntry]
    quiet: dict[str, str] = {}  # model id -> what `quiet_effort` found


class CacheFile(BaseModel):
    providers: dict[str, CachedProvider]


@dataclass
class Catalog:
    """Serves the registry's models; discovery is cached on disk and refreshed in the background."""

    registry: ProviderRegistry
    cache_path: Path
    client: httpx.AsyncClient
    ttl_s: float = 3600.0
    environ: Mapping[str, str] = field(default_factory=lambda: dict(os.environ))
    clock: Callable[[], datetime] = lambda: datetime.now(UTC)
    snapshots: dict[str, CachedProvider] = field(default_factory=dict[str, CachedProvider])
    attempts: dict[str, tuple[datetime, bool]] = field(
        default_factory=dict[str, tuple[datetime, bool]]
    )  # provider id -> (last try, succeeded)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    background: asyncio.Task[None] | None = None

    def __post_init__(self) -> None:
        try:
            cached = CacheFile.model_validate_json(self.cache_path.read_text("utf-8"))
        except (OSError, ValidationError):
            return
        for provider in self.discovering():
            snapshot = cached.providers.get(provider.id)
            if snapshot is not None and snapshot.base_url == provider.base_url:
                self.snapshots[provider.id] = snapshot
                self.attempts[provider.id] = (snapshot.fetched_at, True)

    def discovering(self) -> list[Provider]:
        return [p for p in self.registry.providers.values() if p.models == "discover"]

    def due(self) -> list[Provider]:
        now = self.clock()

        def is_due(provider: Provider) -> bool:
            tried, succeeded = self.attempts.get(provider.id, (None, False))
            wait = self.ttl_s if succeeded else min(self.ttl_s, FAILURE_RETRY_S)
            return tried is None or (now - tried).total_seconds() >= wait

        return [p for p in self.discovering() if is_due(p)]

    async def fetch(self, provider: Provider) -> CachedProvider:
        response = await self.client.get(
            provider.base_url.rstrip("/") + "/models",
            headers=auth_headers(provider, self.environ),
        )
        response.raise_for_status()
        now, payload = self.clock(), response.json()
        return CachedProvider(
            base_url=provider.base_url,
            fetched_at=now,
            models=parse_models(provider, payload, now),
            quiet=quiet_efforts(provider, payload),
        )

    async def refresh(self, providers: list[Provider]) -> None:
        """Read each provider; one that fails keeps its previous list and is retried soon."""
        results = await asyncio.gather(*(self.fetch(p) for p in providers), return_exceptions=True)
        now = self.clock()
        for provider, result in zip(providers, results, strict=True):
            if isinstance(result, BaseException):
                # Only the error type: an upstream body can carry the operator's account id.
                logger.warning(
                    "models.refresh_failed provider=%s error=%s", provider.id, type(result).__name__
                )
                self.attempts[provider.id] = (now, False)
                continue
            self.snapshots[provider.id] = result
            self.attempts[provider.id] = (now, True)
        await asyncio.to_thread(self.save)

    def quiet_effort(self, model: str) -> str | None:
        """See `quiet_effort`; None for a model nothing is known about."""
        provider_id, _, upstream = model.partition("/")
        provider = self.registry.providers.get(provider_id)
        if provider is not None and upstream in provider.quiet_efforts:
            return provider.quiet_efforts[upstream]
        snapshot = self.snapshots.get(provider_id)
        return snapshot.quiet.get(model) if snapshot is not None else None

    def save(self) -> None:
        data = CacheFile(providers=self.snapshots).model_dump_json()
        temporary = self.cache_path.with_suffix(".tmp")
        temporary.write_text(data, "utf-8")
        temporary.replace(self.cache_path)

    async def get(self) -> ModelsResponse:
        """The models now. A stale answer beats none; none ever read is `ModelsUnavailableError`."""
        discovering = self.discovering()
        if discovering and not any(p.id in self.snapshots for p in discovering):
            async with self.lock:
                if due := self.due():
                    await self.refresh(due)
            if not any(p.id in self.snapshots for p in discovering):
                raise ModelsUnavailableError
        elif (due := self.due()) and (self.background is None or self.background.done()):
            self.background = asyncio.create_task(self.refresh(due))
        listed = [
            entry
            for provider in self.registry.providers.values()
            if isinstance(provider.models, tuple)
            for entry in provider.models
        ]
        found = [self.snapshots[p.id] for p in discovering if p.id in self.snapshots]
        models = sorted(
            [*listed, *(m for snapshot in found for m in snapshot.models)], key=lambda m: m.id
        )
        return ModelsResponse(
            models=models,
            fetched_at=min((s.fetched_at for s in found), default=self.clock()),
            stale=any(not self.attempts.get(p.id, (None, False))[1] for p in discovering),
        )

    async def close(self) -> None:
        if self.background is not None and not self.background.done():
            self.background.cancel()
            await asyncio.gather(self.background, return_exceptions=True)
        await self.client.aclose()
