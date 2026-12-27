"""Model discovery: a gateway's rich list, a plain OpenAI-style list, tiers, filters, cache and staleness."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
from daimon_harness.catalog import (
    Catalog,
    ModelsUnavailableError,
    gateway_price,
    parse_models,
    quiet_efforts,
)
from daimon_harness.providers import (
    ListedModel,
    ModelFields,
    Provider,
    ProviderRegistry,
    listed_entry,
    load_registry,
)
from mux.drivers.selfhosted.wire import ModelEntry
from pydantic import JsonValue

NOW = datetime(2026, 12, 17, 12, tzinfo=UTC)
GATEWAY: dict[str, list[dict[str, JsonValue]]] = json.loads(
    (Path(__file__).parent / "fixtures" / "gateway_models.json").read_text()
)
PLAIN: dict[str, JsonValue] = {
    "object": "list",
    "data": [{"id": "llama-3-8b", "object": "model"}, {"id": "qwen-7b", "object": "model"}],
}


def gateway_entries() -> dict[str, ModelEntry]:
    provider = load_registry({"OPENROUTER_API_KEY": "k"}, NOW).providers["openrouter"]
    return {e.id.removeprefix("openrouter/"): e for e in parse_models(provider, GATEWAY, NOW)}


def test_gateway_list_keeps_chat_text_models_only() -> None:
    entries = gateway_entries()

    assert "openai/gpt-6.3-astra:batch" not in entries, "a batch-only model has no chat route"
    assert set(entries) == {
        "mistralai/mistral-5-flash",
        "openai/gpt-6.3-astra",
        "qwen/qwen3.7-flash",
        "minimax/minimax-m3.1-flash",
        "openrouter/auto",
        "~google/gemini-hydrogen-latest",
    }


def test_thinking_and_hour_long_cache_writes_raise_their_ceilings() -> None:
    provider = load_registry({"OPENROUTER_API_KEY": "k"}, NOW).providers["openrouter"]
    pricing: dict[str, JsonValue] = {"prompt": "0.000001", "completion": "0.000002"}
    pricing |= {"internal_reasoning": "0.000003", "input_cache_write": "0.0000012"}
    price = gateway_price(provider, pricing | {"input_cache_write_1h": "0.000002"}, NOW)
    assert price is not None and (price.output, price.cache_write) == ("3", "2")


def test_the_list_says_what_a_call_asking_for_no_thinking_sends() -> None:
    provider = load_registry({"OPENROUTER_API_KEY": "k"}, NOW).providers["openrouter"]
    mandatory = {"mandatory": True, "supported_efforts": ["max", "high", "low"]}
    rows: list[JsonValue] = [
        {"id": "a/optional", "reasoning": {"mandatory": False, "default_enabled": True}},
        {"id": "a/mandatory", "reasoning": mandatory},
        {"id": "a/off", "reasoning": {"mandatory": False, "default_enabled": False}},
        {"id": "a/silent"},
    ]
    assert quiet_efforts(provider, {"data": rows}) == {
        "openrouter/a/optional": "none",
        "openrouter/a/off": "none",
        "openrouter/a/mandatory": "low",
    }


def test_gateway_entry_carries_prices_per_million_and_a_search_ceiling() -> None:
    mistral = gateway_entries()["mistralai/mistral-5-flash"]

    assert mistral.id == "openrouter/mistralai/mistral-5-flash"
    assert (mistral.context_window, mistral.max_output_tokens) == (1048576, 262144)
    assert mistral.input == ["text", "image"]
    assert mistral.supports == ["tools", "effort", "web_search"]
    assert mistral.price is not None
    # Worked by hand: $0.000000105 per token x 1e6 = $0.105 per 1M tokens.
    assert (mistral.price.input, mistral.price.output, mistral.price.cache_read) == (
        "0.105",
        "0.3",
        "0.0125",
    )
    assert (mistral.price.source, mistral.price.as_of) == ("reported", NOW)
    assert mistral.price.web_search == "0.015", "no listed search price: the provider's ceiling"
    assert mistral.price.long_context is None


def test_a_listed_search_price_beats_the_provider_default() -> None:
    astra = gateway_entries()["openai/gpt-6.3-astra"]
    gemini = gateway_entries()["~google/gemini-hydrogen-latest"]

    assert astra.price is not None and astra.price.web_search == "0.01"
    assert gemini.price is not None and gemini.price.web_search == "0.014"
    assert gemini.input == ["file", "image", "text", "video"], "audio is not probed on chat"


@pytest.mark.parametrize(
    ("api", "listed"),
    [
        ("chat_completions", ["text", "video"]),
        ("responses", ["text", "audio"]),
        ("messages", ["text", "audio"]),
    ],
)
def test_only_a_chat_provider_lists_video_which_the_relay_carries(
    api: str, listed: list[str]
) -> None:
    chat = load_registry({"OPENROUTER_API_KEY": "k"}, NOW).providers["openrouter"]
    defaults = ModelFields(input=["text", "audio", "video"])
    provider = replace(chat, api=api, defaults=defaults)
    rows: list[JsonValue] = [
        {"id": "a/listed", "architecture": {"input_modalities": ["text", "audio", "video"]}},
        {"id": "a/unlisted"},
    ]
    entries = parse_models(provider, {"data": rows}, NOW)
    assert [entry.input for entry in entries] == [listed, listed], "from the list, else defaults"
    named = listed_entry(provider, ListedModel(id="named", input=["text", "video"]), NOW)
    assert ("video" in named.input) == (api == "chat_completions"), "a named model alike"


def test_size_tier_becomes_long_context_with_the_largest_ratio_per_side() -> None:
    astra = gateway_entries()["openai/gpt-6.3-astra"].price
    qwen = gateway_entries()["qwen/qwen3.7-flash"].price

    assert astra is not None and astra.long_context is not None
    assert astra.input == "8" and astra.output == "40" and astra.cache_write == "10"
    # 16/8 = 2 on every input rate; 60/40 = 1.5 on output.
    assert (astra.long_context.above_input_tokens, astra.long_context.input_multiplier) == (
        272000,
        "2",
    )
    assert astra.long_context.output_multiplier == "1.5"
    assert qwen is not None and qwen.long_context is not None
    # Two tiers: the lowest threshold, the largest ratio. Input: 0.2/0.03 = 6.666.. rounds up.
    # Output: 0.8/0.13 = 6.1538.. rounds up.
    assert qwen.long_context.above_input_tokens == 32000
    assert qwen.long_context.input_multiplier == "6.6667"
    assert qwen.long_context.output_multiplier == "6.1539"


def test_time_windows_raise_the_base_rate_to_the_highest() -> None:
    price = gateway_entries()["minimax/minimax-m3.1-flash"].price

    assert price is not None
    # Base 0.075/0.3 per 1M; the daytime window doubles it.
    assert (price.input, price.output, price.cache_read) == ("0.15", "0.6", "0.015")


def test_a_dynamic_price_is_left_unpriced() -> None:
    assert gateway_entries()["openrouter/auto"].price is None


def test_expired_and_text_less_models_are_dropped() -> None:
    items = [
        {**GATEWAY["data"][0], "id": "old", "expiration_date": "2026-12-16"},
        {**GATEWAY["data"][0], "id": "today", "expiration_date": "2026-12-17"},
        {
            **GATEWAY["data"][0],
            "id": "pictures",
            "architecture": {"input_modalities": ["text"], "output_modalities": ["image"]},
        },
    ]
    provider = load_registry({"OPENROUTER_API_KEY": "k"}, NOW).providers["openrouter"]

    assert [e.id for e in parse_models(provider, {"data": items}, NOW)] == ["openrouter/today"]


def test_plain_openai_list_yields_ids_and_the_providers_defaults() -> None:
    local = Provider(
        id="local",
        api="chat_completions",
        base_url="http://vllm/v1",
        price="free",
        defaults=ModelFields(context_window=8192, supports=["tools"]),
    )
    bare = Provider(id="bare", api="responses", base_url="http://bare/v1")

    entries = parse_models(local, PLAIN, NOW)
    assert [e.id for e in entries] == ["local/llama-3-8b", "local/qwen-7b"]
    assert (entries[0].context_window, entries[0].supports, entries[0].input) == (
        8192,
        ["tools"],
        ["text"],
    )
    assert entries[0].price is not None
    assert (entries[0].price.source, entries[0].price.input) == ("free", None)
    unknown = parse_models(bare, PLAIN["data"], NOW)[0]
    assert (unknown.context_window, unknown.price) == (32768, None), (
        "nothing known: 32768, unpriced"
    )


def test_junk_rows_are_skipped_not_fatal() -> None:
    provider = Provider(id="p", api="chat_completions", base_url="http://p/v1")
    payload: dict[str, JsonValue] = {"data": [1, "x", {"id": 5}, {"id": "ok"}, {"id": "ok"}]}

    assert [e.id for e in parse_models(provider, payload, NOW)] == ["p/ok"]
    assert parse_models(provider, "nonsense", NOW) == []


class Upstream:
    """A fake `/models` endpoint that can be switched to failing."""

    def __init__(self) -> None:
        self.body: JsonValue = PLAIN
        self.failing = False
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.failing:
            return httpx.Response(500, json={"error": {"message": "boom"}, "user_id": "acct-123"})
        return httpx.Response(200, json=self.body)


class Clock:
    def __init__(self) -> None:
        self.now = NOW

    def __call__(self) -> datetime:
        return self.now


def make_catalog(
    tmp_path: Path,
    upstream: Callable[[httpx.Request], httpx.Response]
    | Callable[[httpx.Request], Awaitable[httpx.Response]],
    clock: Callable[[], datetime],
) -> Catalog:
    registry = load_registry({"OPENROUTER_API_KEY": "sk-live-key"}, NOW)
    return Catalog(
        registry,
        tmp_path / "models-cache.json",
        httpx.AsyncClient(transport=httpx.MockTransport(upstream)),
        ttl_s=3600,
        environ={"OPENROUTER_API_KEY": "sk-live-key"},
        clock=clock,
    )


async def test_first_read_fetches_with_the_key_and_the_cache_never_holds_it(
    tmp_path: Path,
) -> None:
    upstream, clock = Upstream(), Clock()
    catalog = make_catalog(tmp_path, upstream, clock)

    response = await catalog.get()
    again = await catalog.get()

    assert [m.id for m in response.models] == ["openrouter/llama-3-8b", "openrouter/qwen-7b"]
    assert (response.stale, response.fetched_at) == (False, NOW)
    assert len(upstream.requests) == 1, "a fresh cache is served without another fetch"
    assert upstream.requests[0].headers["authorization"] == "Bearer sk-live-key"
    assert again == response
    assert "sk-live-key" not in (tmp_path / "models-cache.json").read_text()
    await catalog.close()


async def test_never_fetched_and_failing_is_unavailable_and_retried_soon(tmp_path: Path) -> None:
    upstream, clock = Upstream(), Clock()
    upstream.failing = True
    catalog = make_catalog(tmp_path, upstream, clock)

    with pytest.raises(ModelsUnavailableError):
        await catalog.get()
    clock.now += timedelta(seconds=60)
    upstream.failing = False
    assert (await catalog.get()).stale is False, "a failure is retried after seconds, not an hour"
    await catalog.close()


async def test_expired_cache_is_served_while_a_background_refresh_fails_then_marked_stale(
    tmp_path: Path,
) -> None:
    upstream, clock = Upstream(), Clock()
    catalog = make_catalog(tmp_path, upstream, clock)
    await catalog.get()
    upstream.failing = True
    clock.now += timedelta(hours=2)

    served = await catalog.get()
    assert served.stale is False, "the failure is not known yet when the old list is served"
    assert [m.id for m in served.models] == ["openrouter/llama-3-8b", "openrouter/qwen-7b"]
    assert catalog.background is not None
    await catalog.background
    after = await catalog.get()

    assert after.stale is True and after.fetched_at == NOW
    assert [m.id for m in after.models] == [m.id for m in served.models], "the cache is kept"
    clock.now += timedelta(minutes=5)
    upstream.failing = False
    upstream.body = {"data": [{"id": "fresh"}]}
    await catalog.get()
    assert catalog.background is not None
    await catalog.background
    recovered = await catalog.get()
    assert (recovered.stale, [m.id for m in recovered.models]) == (False, ["openrouter/fresh"])
    await catalog.close()


async def test_cache_file_survives_a_restart_and_follows_the_provider_config(
    tmp_path: Path,
) -> None:
    upstream, clock = Upstream(), Clock()
    first = make_catalog(tmp_path, upstream, clock)
    await first.get()
    await first.close()
    upstream.failing = True

    restarted = make_catalog(tmp_path, upstream, clock)
    served = await restarted.get()
    assert [m.id for m in served.models] == ["openrouter/llama-3-8b", "openrouter/qwen-7b"]
    assert len(upstream.requests) == 1, "a fresh cache file is read, not refetched"
    await restarted.close()

    moved = Provider(id="openrouter", api="chat_completions", base_url="http://elsewhere/v1")
    other = Catalog(
        ProviderRegistry({"openrouter": moved}, "openrouter"),
        tmp_path / "models-cache.json",
        httpx.AsyncClient(transport=httpx.MockTransport(upstream)),
        clock=clock,
    )
    assert other.snapshots == {}, "a cache for another base URL is not trusted"
    await other.client.aclose()


HOSTED: dict[str, JsonValue] = {
    "id": "acme/big",
    "supported_parameters": ["tools"],
    "context_length": 100_000,
    "pricing": {"prompt": "0.000001", "completion": "0.000002"},
}


def endpoint(tag: str, **changes: JsonValue) -> dict[str, JsonValue]:
    return {
        "tag": tag,
        "provider_name": tag.partition("/")[0].title(),
        "service_tier": None,
        "context_length": 100_000,
        "max_completion_tokens": None,
        "supported_parameters": ["tools"],
        "pricing": {"prompt": "0.000001", "completion": "0.000002"},
        **changes,
    }


async def test_a_gateways_hosts_are_listed_with_their_limits_and_refreshed(tmp_path: Path) -> None:
    dear: JsonValue = {"prompt": "0.000015", "completion": "0.000003"}
    endpoints = [
        endpoint("plain"),
        endpoint("clean/fp8", context_length=64_000, max_completion_tokens=8000),
        endpoint("clean/fast", service_tier="priority", pricing=dear),
        endpoint("clean/int4", pricing=dear),
        endpoint("safety/zdr"),
        endpoint("toolless", supported_parameters=[]),
        endpoint("mixed/fp8"),
        endpoint("mixed/unpriced", pricing={}),
    ]
    private: list[JsonValue] = [
        {"model_id": "acme/big", "tag": "clean/fp8", "safety_retention": False},
        {"model_id": "acme/big", "tag": "safety/zdr", "safety_retention": True},
        {"model_id": "acme/other", "tag": "plain", "safety_retention": False},
    ]
    down = False

    def upstream(request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/api/v1")
        if path == "/models":
            return httpx.Response(200, json={"data": [HOSTED, {**HOSTED, "id": "acme/alias"}]})
        assert "authorization" not in request.headers, "a public list is asked without the key"
        if down:
            return httpx.Response(500)
        if path == "/endpoints/zdr":
            return httpx.Response(200, json={"data": private})
        if path == "/models/acme/big/endpoints":
            return httpx.Response(200, json={"data": {"endpoints": endpoints}})
        return httpx.Response(404, json={"error": {"code": 404}})

    clock = Clock()
    catalog = make_catalog(tmp_path, upstream, clock)
    first = await catalog.get()
    assert first.hosts_pending and [m.hosts for m in first.models] == [None, None], "listed at once"
    assert catalog.hosting is not None
    await catalog.hosting
    listed = await catalog.get()
    assert not listed.hosts_pending, "every model's hosts are read, or known to have none"
    alias, big = listed.models
    assert alias.hosts is None, "a model with no hosts of its own takes no choice"
    clean, plain, safety = big.hosts or []
    assert [h.slug for h in (clean, plain, safety)] == ["clean", "plain", "safety"], (
        "a host with an endpoint nobody can price is not offered"
    )
    assert (clean.input_multiplier, clean.output_multiplier) == ("15", "1.5"), "its dearest rate"
    assert (clean.context_window, clean.max_output_tokens) == (64_000, 8000)
    assert [h.no_retention for h in (clean, plain, safety)] == [True, False, False]

    down = True
    for hours, kept in ((2, True), (5, False)):
        clock.now += timedelta(hours=hours)
        await catalog.get()
        assert catalog.background is not None
        await catalog.background
        assert catalog.hosting is not None
        await catalog.hosting
        found = {m.id: m for m in (await catalog.get()).models}["openrouter/acme/big"].hosts
        assert (found is not None) is kept, "an unread host list is trusted for six hours"
    await catalog.close()


async def test_a_list_that_lands_while_hosts_are_read_gets_its_hosts_too(tmp_path: Path) -> None:
    listed, answer = [HOSTED], asyncio.Event()

    async def upstream(request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/api/v1")
        if path == "/models":
            return httpx.Response(200, json={"data": listed})
        await answer.wait()
        if path == "/endpoints/zdr":
            return httpx.Response(200, json={"data": []})
        return httpx.Response(200, json={"data": {"endpoints": [endpoint("plain")]}})

    clock = Clock()
    catalog = make_catalog(tmp_path, upstream, clock)
    await catalog.get()
    listed.append({**HOSTED, "id": "acme/new"})
    clock.now += timedelta(hours=2)
    await catalog.get()
    assert catalog.background is not None and catalog.hosting is not None
    await catalog.background
    assert (await catalog.get()).hosts_pending
    answer.set()
    await catalog.hosting
    models = (await catalog.get()).models
    assert [[h.slug for h in m.hosts or []] for m in models] == [["plain"], ["plain"]]
    await catalog.close()


async def test_a_host_read_that_breaks_never_stops_the_next_one(tmp_path: Path) -> None:
    broken = True

    def upstream(request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/api/v1")
        if path == "/models":
            return httpx.Response(200, json={"data": [HOSTED]})
        if broken:
            raise RuntimeError("synthetic: anything a host read may raise")
        if path == "/endpoints/zdr":
            return httpx.Response(200, json={"data": []})
        return httpx.Response(200, json={"data": {"endpoints": [endpoint("plain")]}})

    clock = Clock()
    catalog = make_catalog(tmp_path, upstream, clock)
    for expected in (None, ["plain"]):
        await catalog.get()
        if catalog.background is not None:
            await catalog.background
        assert catalog.hosting is not None
        await catalog.hosting
        (model,) = (await catalog.get()).models
        assert (model.hosts and [h.slug for h in model.hosts]) == expected
        broken, clock.now = False, clock.now + timedelta(hours=2)
    await catalog.close()


async def test_listed_models_need_no_network(tmp_path: Path) -> None:
    file = tmp_path / "p.toml"
    file.write_text(
        '[[provider]]\nid = "acme"\napi = "responses"\nbase_url = "http://acme/v1"\n'
        '[[provider.model]]\nid = "big"\nprice = { input = "1", output = "2" }\n'
    )
    upstream = Upstream()
    registry = load_registry({"HARNESS_PROVIDERS_FILE": str(file)}, NOW)
    catalog = Catalog(
        registry,
        tmp_path / "c.json",
        httpx.AsyncClient(transport=httpx.MockTransport(upstream)),
        clock=Clock(),
    )

    response = await catalog.get()

    assert [m.id for m in response.models] == ["acme/big"]
    assert (response.stale, upstream.requests) == (False, [])
    await catalog.close()
