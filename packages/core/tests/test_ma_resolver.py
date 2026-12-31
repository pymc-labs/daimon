"""Unit tests for daimon.core.ma_resolver.

Covers the five-step resolve chain (cached liveness -> TTL cache hit ->
daimon-tag lookup -> apply_callable + retry -> raise) for both agents
and environments. Tests construct a real AsyncAnthropic backed by an
httpx.MockTransport so the SDK's parameter validation and response
parsing run end-to-end on every call.
"""

from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from functools import partial

import httpx
import pytest
from anthropic import APIStatusError, AsyncAnthropic
from anthropic.types.beta import BetaEnvironment, BetaManagedAgentsAgent
from cachetools import TTLCache
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import (
    MAResolverMissError,
    ResolverCache,
    find_agent_by_derived_uuid_cached,
    list_skills_lenient_cached,
    new_resolver_cache,
    resolve_agent,
    resolve_environment,
    retrieve_agent_cached,
    retrieve_environment_cached,
)
from daimon.testing.ma_models import ma_agent, ma_environment
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    build_fake_anthropic,
    list_response,
    not_found_response,
    skill_response,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

# ---------------------------------------------------------------------------
# Local helpers (inline construction per guideline:testing)
# ---------------------------------------------------------------------------


def _agent_payload(agent: BetaManagedAgentsAgent) -> dict[str, object]:
    return agent.model_dump(mode="json")


def _env_payload(env: BetaEnvironment) -> dict[str, object]:
    return env.model_dump(mode="json")


async def _noop_apply() -> object:
    """No-op apply_callable for tests that don't exercise the miss path."""
    return object()


_resolve_environment = partial(resolve_environment, apply_callable=_noop_apply, daimon_tag="daimon")


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def tenant_id() -> uuid.UUID:
    return uuid.uuid4()


@pytest.fixture
def resolver_cache() -> ResolverCache:
    """Fresh per-test resolver cache (replaces module-global clear)."""
    return new_resolver_cache()


# ---------------------------------------------------------------------------
# Agent — cached_id path
# ---------------------------------------------------------------------------


async def test_resource_retrieves_share_inflight_and_expire(
    tenant_id: uuid.UUID,
) -> None:
    clock = [0.0]
    resolver_cache = ResolverCache(timer=lambda: clock[0])
    agent = ma_agent(id="ag_live", name="daimon", tenant_id=tenant_id)
    environment = ma_environment(id="env_live", name="default", tenant_id=tenant_id)
    router = MARouter()
    router.add_agent(agent)
    router.add_environment(environment)
    calls: dict[str, int] = {}

    async def dispatch(request: httpx.Request) -> httpx.Response:
        calls[request.url.path] = calls.get(request.url.path, 0) + 1
        await asyncio.sleep(0.01)
        return router.dispatch(request)

    client = AsyncAnthropic(
        api_key="test", http_client=httpx.AsyncClient(transport=httpx.MockTransport(dispatch))
    )
    try:
        await asyncio.gather(
            *(
                retrieve_agent_cached(client, resolver_cache, tenant_id, agent.id)
                for _ in range(20)
            ),
            *(
                retrieve_environment_cached(client, resolver_cache, tenant_id, environment.id)
                for _ in range(20)
            ),
        )
        assert calls == {"/v1/agents/ag_live": 1, "/v1/environments/env_live": 1}
        await retrieve_agent_cached(client, resolver_cache, tenant_id, agent.id)
        await retrieve_environment_cached(client, resolver_cache, tenant_id, environment.id)
        assert calls == {"/v1/agents/ag_live": 1, "/v1/environments/env_live": 1}
        clock[0] = 31.0
        await retrieve_agent_cached(client, resolver_cache, tenant_id, agent.id)
        await retrieve_environment_cached(client, resolver_cache, tenant_id, environment.id)
        assert calls == {"/v1/agents/ag_live": 2, "/v1/environments/env_live": 2}
    finally:
        await client.close()


async def test_archived_retrieve_is_not_cached(
    tenant_id: uuid.UUID, resolver_cache: ResolverCache
) -> None:
    archived = ma_agent(
        id="ag_old", name="daimon", tenant_id=tenant_id, archived_at=datetime.now(UTC)
    )
    router = MARouter()
    router.add_agent(archived)
    calls = 0

    def dispatch(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return router.dispatch(request)

    client = build_fake_anthropic(dispatch)
    try:
        assert (
            await retrieve_agent_cached(client, resolver_cache, tenant_id, archived.id)
        ).archived_at
        assert (
            await retrieve_agent_cached(client, resolver_cache, tenant_id, archived.id)
        ).archived_at
        assert calls == 2
    finally:
        await client.close()


async def test_resolve_agent_cached_id_live_returns_cached_id(
    tenant_id: uuid.UUID,
    resolver_cache: ResolverCache,
) -> None:
    live = ma_agent(id="ag_live", name="daimon", tenant_id=tenant_id)
    calls: list[str] = []

    def retrieve_live(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        calls.append("retrieve")
        return httpx.Response(200, json=_agent_payload(live))

    def list_should_not_be_hit(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        raise AssertionError("tag lookup must not run when cached id is live")

    router = MARouter()
    router.add("GET", r"/v1/agents/ag_live", retrieve_live)
    router.add("GET", r"/v1/agents", list_should_not_be_hit)
    client = build_fake_anthropic(router.dispatch)

    out = await resolve_agent(
        client,
        tenant_id=tenant_id,
        daimon_tag="daimon",
        cached_id="ag_live",
        apply_callable=_noop_apply,
        cache=resolver_cache,
    )

    assert out == "ag_live", "live cached id should be returned as-is"
    assert calls == ["retrieve"], "only one retrieve should fire on the live path"


@pytest.mark.parametrize("saved_first", [True, False])
async def test_a_saved_id_does_not_change_what_its_shared_name_means(
    tenant_id: uuid.UUID, resolver_cache: ResolverCache, saved_first: bool
) -> None:
    older = ma_agent(
        id="ag_older",
        name="daimon",
        tenant_id=tenant_id,
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
    )
    newer = ma_agent(
        id="ag_newer",
        name="daimon",
        tenant_id=tenant_id,
        created_at=datetime(2026, 2, 1, tzinfo=UTC),
    )
    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents/ag_older",
        lambda _r, _m: httpx.Response(200, json=_agent_payload(older)),
    )
    router.add(
        "GET",
        r"/v1/agents",
        lambda _r, _m: list_response([_agent_payload(older), _agent_payload(newer)]),
    )
    client = build_fake_anthropic(router.dispatch)

    async def found(cached_id: str | None) -> str:
        return await resolve_agent(
            client,
            tenant_id=tenant_id,
            daimon_tag="daimon",
            cached_id=cached_id,
            apply_callable=_noop_apply,
            cache=resolver_cache,
        )

    order = ("ag_older", None) if saved_first else (None, "ag_older")
    assert {cached_id: await found(cached_id) for cached_id in order} == {
        "ag_older": "ag_older",
        None: "ag_newer",
    }
    assert resolver_cache[(tenant_id, "agent", "daimon")] == "ag_newer"


async def test_a_dead_saved_id_reads_the_name_afresh(
    tenant_id: uuid.UUID, resolver_cache: ResolverCache
) -> None:
    key = (tenant_id, "agent", "daimon")
    resolver_cache[key] = "ag_replaced"  # remembered for the name, and since replaced
    current = ma_agent(id="ag_current", name="daimon", tenant_id=tenant_id)
    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents/ag_gone",
        lambda _r, _m: httpx.Response(
            404, json={"type": "error", "error": {"type": "not_found_error", "message": "gone"}}
        ),
    )
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response([_agent_payload(current)]))
    out = await resolve_agent(
        build_fake_anthropic(router.dispatch),
        tenant_id=tenant_id,
        daimon_tag="daimon",
        cached_id="ag_gone",
        apply_callable=_noop_apply,
        cache=resolver_cache,
    )
    assert out == resolver_cache[key] == "ag_current"


async def test_a_dead_saved_id_and_a_name_the_listing_lacks_leave_nothing_remembered(
    tenant_id: uuid.UUID, resolver_cache: ResolverCache
) -> None:
    key = (tenant_id, "agent", "daimon")
    resolver_cache[key] = "ag_replaced"
    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents/ag_gone",
        lambda _r, _m: httpx.Response(
            404, json={"type": "error", "error": {"type": "not_found_error", "message": "gone"}}
        ),
    )
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response([]))
    with pytest.raises(MAResolverMissError):
        await resolve_agent(
            build_fake_anthropic(router.dispatch),
            tenant_id=tenant_id,
            daimon_tag="daimon",
            cached_id="ag_gone",
            apply_callable=_noop_apply,
            cache=resolver_cache,
        )
    assert key not in resolver_cache


async def test_resolve_agent_cached_id_archived_falls_through_to_tag_lookup(
    tenant_id: uuid.UUID,
    resolver_cache: ResolverCache,
) -> None:
    archived = ma_agent(
        id="ag_old",
        name="daimon",
        tenant_id=tenant_id,
        archived_at=datetime.now(UTC),
    )
    fresh = ma_agent(id="ag_fresh", name="daimon", tenant_id=tenant_id)

    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents/ag_old",
        lambda req, _m: httpx.Response(200, json=_agent_payload(archived)),
    )
    router.add(
        "GET",
        r"/v1/agents",
        lambda req, _m: list_response([_agent_payload(fresh)]),
    )
    client = build_fake_anthropic(router.dispatch)

    out = await resolve_agent(
        client,
        tenant_id=tenant_id,
        daimon_tag="daimon",
        cached_id="ag_old",
        apply_callable=_noop_apply,
        cache=resolver_cache,
    )

    assert out == "ag_fresh", "archived_at populated should fall through to tag lookup"


async def test_resolve_agent_cached_id_wrong_tenant_falls_through_to_tag_lookup(
    tenant_id: uuid.UUID,
    resolver_cache: ResolverCache,
) -> None:
    other_tenant = ma_agent(id="ag_other", name="daimon", tenant_id=uuid.uuid4())
    fresh = ma_agent(id="ag_fresh", name="daimon", tenant_id=tenant_id)

    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents/ag_other",
        lambda req, _m: httpx.Response(200, json=_agent_payload(other_tenant)),
    )
    router.add(
        "GET",
        r"/v1/agents",
        lambda req, _m: list_response([_agent_payload(fresh)]),
    )
    client = build_fake_anthropic(router.dispatch)

    out = await resolve_agent(
        client,
        tenant_id=tenant_id,
        daimon_tag="daimon",
        cached_id="ag_other",
        apply_callable=_noop_apply,
        cache=resolver_cache,
    )

    assert out == "ag_fresh", (
        "a live cached id tagged with another tenant's daimon_tenant must not "
        "be adopted — fall through to the tenant-filtered tag lookup"
    )


async def test_resolve_agent_cached_id_404_falls_through_to_tag_lookup(
    tenant_id: uuid.UUID,
    resolver_cache: ResolverCache,
) -> None:
    fresh = ma_agent(id="ag_fresh", name="daimon", tenant_id=tenant_id)

    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents/ag_gone",
        lambda req, _m: httpx.Response(
            404,
            json={
                "type": "error",
                "error": {"type": "not_found_error", "message": "missing"},
            },
        ),
    )
    router.add(
        "GET",
        r"/v1/agents",
        lambda req, _m: list_response([_agent_payload(fresh)]),
    )
    client = build_fake_anthropic(router.dispatch)

    out = await resolve_agent(
        client,
        tenant_id=tenant_id,
        daimon_tag="daimon",
        cached_id="ag_gone",
        apply_callable=_noop_apply,
        cache=resolver_cache,
    )

    assert out == "ag_fresh", "404 on cached id should fall through to tag lookup"


async def test_resolve_agent_cached_id_400_invalid_falls_through_to_tag_lookup(
    tenant_id: uuid.UUID,
    resolver_cache: ResolverCache,
) -> None:
    """MA returns 400 invalid_request_error for malformed/unknown agent ids
    (probe archived_retrieve_shape.py §13). A corrupt cached_id like
    "agent_pending" must fall through to tag lookup, not re-raise.
    """
    fresh = ma_agent(id="ag_fresh", name="daimon", tenant_id=tenant_id)

    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents/agent_pending",
        lambda req, _m: httpx.Response(
            400,
            json={
                "type": "error",
                "error": {"type": "invalid_request_error", "message": "Invalid agent ID."},
            },
        ),
    )
    router.add(
        "GET",
        r"/v1/agents",
        lambda req, _m: list_response([_agent_payload(fresh)]),
    )
    client = build_fake_anthropic(router.dispatch)

    out = await resolve_agent(
        client,
        tenant_id=tenant_id,
        daimon_tag="daimon",
        cached_id="agent_pending",
        apply_callable=_noop_apply,
        cache=resolver_cache,
    )

    assert out == "ag_fresh", (
        "400 invalid_request_error on cached id should fall through to tag lookup, "
        "not re-raise (otherwise a corrupt agent_id in the routines table is unrecoverable)"
    )


async def test_resolve_agent_no_cached_id_uses_tag_lookup(
    tenant_id: uuid.UUID,
    resolver_cache: ResolverCache,
) -> None:
    fresh = ma_agent(id="ag_fresh", name="daimon", tenant_id=tenant_id)

    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda req, _m: list_response([_agent_payload(fresh)]),
    )
    client = build_fake_anthropic(router.dispatch)

    out = await resolve_agent(
        client,
        tenant_id=tenant_id,
        daimon_tag="daimon",
        apply_callable=_noop_apply,
        cache=resolver_cache,
    )

    assert out == "ag_fresh", "no cached id should resolve via tag lookup"


_MANAGED = {"daimon_managed": "true"}


@pytest.mark.parametrize(
    ("listed", "expected"),
    [
        ([("ag_renamed", "default", _MANAGED)], "ag_renamed"),
        ([("ag_renamed", "default", _MANAGED), ("ag_seeded", "daimon", _MANAGED)], "ag_seeded"),
    ],
    ids=["renamed-only", "seeded-daimon-wins"],
)
async def test_resolve_agent_daimon_answers_with_seeded_agent_renamed_to_default(
    tenant_id: uuid.UUID,
    resolver_cache: ResolverCache,
    listed: list[tuple[str, str, dict[str, str]]],
    expected: str,
) -> None:
    """A later release renames the seeded `daimon` to `default` in place; a
    lookup of `daimon` must reach it without applying defaults, which would
    recreate `daimon`. A live `daimon` still wins."""
    agents = [ma_agent(id=i, name=n, tenant_id=tenant_id, metadata=m) for i, n, m in listed]
    router = MARouter()
    router.add(
        "GET", r"/v1/agents", lambda req, _m: list_response([_agent_payload(a) for a in agents])
    )
    client = build_fake_anthropic(router.dispatch)

    async def refuse_apply() -> object:
        raise AssertionError("a renamed seeded agent must not trigger a defaults apply")

    out = await resolve_agent(
        client,
        tenant_id=tenant_id,
        daimon_tag="daimon",
        apply_callable=refuse_apply,
        cache=resolver_cache,
    )

    assert out == expected, "daimon resolves to the seeded agent, renamed or not"


@pytest.mark.parametrize("other_tenant", [False, True], ids=["unmanaged", "other-tenant"])
async def test_resolve_agent_daimon_never_falls_back_to_a_default_that_is_not_seeded(
    tenant_id: uuid.UUID, resolver_cache: ResolverCache, other_tenant: bool
) -> None:
    """A workspace's own `default`, or another tenant's managed one, never answers for `daimon`."""
    owner = uuid.uuid4() if other_tenant else tenant_id
    meta = _MANAGED if other_tenant else {}
    agent = ma_agent(id="ag_default", name="default", tenant_id=owner, metadata=meta)
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, _m: list_response([_agent_payload(agent)]))
    client = build_fake_anthropic(router.dispatch)

    with pytest.raises(MAResolverMissError):
        await resolve_agent(
            client,
            tenant_id=tenant_id,
            daimon_tag="daimon",
            apply_callable=_noop_apply,
            cache=resolver_cache,
        )


# ---------------------------------------------------------------------------
# Agent — TTL cache behavior
# ---------------------------------------------------------------------------


async def test_resolve_agent_cache_hit_skips_retrieve_and_tag_lookup(
    tenant_id: uuid.UUID,
    resolver_cache: ResolverCache,
) -> None:
    fresh = ma_agent(id="ag_fresh", name="daimon", tenant_id=tenant_id)
    list_calls = 0

    def list_handler(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        nonlocal list_calls
        list_calls += 1
        return list_response([_agent_payload(fresh)])

    router = MARouter()
    router.add("GET", r"/v1/agents", list_handler)
    client = build_fake_anthropic(router.dispatch)

    first = await resolve_agent(
        client,
        tenant_id=tenant_id,
        daimon_tag="daimon",
        apply_callable=_noop_apply,
        cache=resolver_cache,
    )
    second = await resolve_agent(
        client,
        tenant_id=tenant_id,
        daimon_tag="daimon",
        apply_callable=_noop_apply,
        cache=resolver_cache,
    )

    assert first == "ag_fresh", "first call resolves via tag lookup"
    assert second == "ag_fresh", "second call must return cached id"
    assert list_calls == 1, "TTL cache should suppress the second tag lookup"


async def test_resolve_agent_ttl_expiry_revalidates(tenant_id: uuid.UUID) -> None:
    """TTL expiry forces a fresh tag lookup on the next call.

    Uses TTLCache timer= injection so the test advances time without sleeping.
    """
    fresh = ma_agent(id="ag_fresh", name="daimon", tenant_id=tenant_id)
    list_calls = 0

    def list_handler(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        nonlocal list_calls
        list_calls += 1
        return list_response([_agent_payload(fresh)])

    router = MARouter()
    router.add("GET", r"/v1/agents", list_handler)
    client = build_fake_anthropic(router.dispatch)

    # Inject a controllable timer into the TTLCache.
    fake_time: list[float] = [0.0]

    def timer() -> float:
        return fake_time[0]

    cache = ResolverCache(maxsize=500, ttl=1800, timer=timer)

    await resolve_agent(
        client,
        tenant_id=tenant_id,
        daimon_tag="daimon",
        apply_callable=_noop_apply,
        cache=cache,
    )
    # Still cached after the former five-minute TTL.
    fake_time[0] = 301.0
    await resolve_agent(
        client,
        tenant_id=tenant_id,
        daimon_tag="daimon",
        apply_callable=_noop_apply,
        cache=cache,
    )
    assert list_calls == 1
    fake_time[0] = 1801.0
    await resolve_agent(
        client,
        tenant_id=tenant_id,
        daimon_tag="daimon",
        apply_callable=_noop_apply,
        cache=cache,
    )

    assert list_calls == 2, "TTL expiry must force a fresh tag lookup"


async def test_concurrent_tag_misses_share_listing_and_cache_every_name(
    tenant_id: uuid.UUID,
) -> None:
    agents = [ma_agent(id=f"ag_{n}", name=f"agent-{n}", tenant_id=tenant_id) for n in range(65)]
    other = ma_agent(id="ag_other", name="agent-0", tenant_id=uuid.uuid4())
    list_calls = 0
    router = MARouter()
    router.add_agent_list(*agents, other)

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal list_calls
        if request.url.path == "/v1/agents":
            list_calls += 1
            await asyncio.sleep(0.02)
        return router.dispatch(request)

    client = AsyncAnthropic(
        api_key="test", http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler))
    )
    cache = new_resolver_cache()
    try:
        found = await asyncio.gather(
            *(
                resolve_agent(
                    client,
                    tenant_id=tenant_id,
                    daimon_tag=f"agent-{n % 65}",
                    apply_callable=_noop_apply,
                    cache=cache,
                )
                for n in range(100)
            )
        )
        assert found == [f"ag_{n % 65}" for n in range(100)]
        assert list_calls == 1
        assert len(cache) == 65
        assert cache[(tenant_id, "agent", "agent-0")] == "ag_0"
    finally:
        await client.close()


async def test_environment_listing_populates_all_tenant_tags(
    tenant_id: uuid.UUID, resolver_cache: ResolverCache
) -> None:
    environments = [
        ma_environment(id=f"env_{n}", name=f"env-{n}", tenant_id=tenant_id) for n in range(3)
    ]
    other = ma_environment(id="env_other", name="env-0", tenant_id=uuid.uuid4())
    calls = 0

    def list_handler(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        nonlocal calls
        calls += 1
        return list_response([_env_payload(env) for env in [*environments, other]])

    router = MARouter()
    router.add("GET", r"/v1/environments", list_handler)
    client = build_fake_anthropic(router.dispatch)
    for n in range(3):
        assert (
            await _resolve_environment(
                client, tenant_id=tenant_id, daimon_tag=f"env-{n}", cache=resolver_cache
            )
            == f"env_{n}"
        )
    assert calls == 1
    assert (tenant_id, "environment", "env-0") in resolver_cache


async def test_failed_shared_listing_allows_retry(tenant_id: uuid.UUID) -> None:
    agent = ma_agent(id="ag_fresh", name="daimon", tenant_id=tenant_id)
    calls = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.01)
        if calls == 1:
            return httpx.Response(
                400,
                json={
                    "type": "error",
                    "error": {"type": "invalid_request_error", "message": "bad"},
                },
            )
        return list_response([_agent_payload(agent)])

    client = AsyncAnthropic(
        api_key="test", http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler))
    )
    cache = new_resolver_cache()
    try:
        failures = await asyncio.gather(
            *(
                resolve_agent(
                    client,
                    tenant_id=tenant_id,
                    daimon_tag="daimon",
                    apply_callable=_noop_apply,
                    cache=cache,
                )
                for _ in range(2)
            ),
            return_exceptions=True,
        )
        assert all(isinstance(error, APIStatusError) for error in failures)
        assert calls == 1
        assert (
            await resolve_agent(
                client,
                tenant_id=tenant_id,
                daimon_tag="daimon",
                apply_callable=_noop_apply,
                cache=cache,
            )
            == agent.id
        )
        assert calls == 2
    finally:
        await client.close()


async def test_resolve_agent_invalidates_cache_on_archived_retrieve(
    tenant_id: uuid.UUID,
) -> None:
    """If a cached id retrieves as archived, the cache key must be cleared
    before tag lookup; otherwise an immediate same-key call would silently
    return the stale id."""
    archived = ma_agent(
        id="ag_stale",
        name="daimon",
        tenant_id=tenant_id,
        archived_at=datetime.now(UTC),
    )
    fresh = ma_agent(id="ag_fresh", name="daimon", tenant_id=tenant_id)

    # Pre-populate cache with the stale id at the same key (direct assignment).
    cache: ResolverCache = new_resolver_cache()
    cache[(tenant_id, "agent", "daimon")] = "ag_stale"

    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents/ag_stale",
        lambda req, _m: httpx.Response(200, json=_agent_payload(archived)),
    )
    router.add(
        "GET",
        r"/v1/agents",
        lambda req, _m: list_response([_agent_payload(fresh)]),
    )
    client = build_fake_anthropic(router.dispatch)

    out = await resolve_agent(
        client,
        tenant_id=tenant_id,
        daimon_tag="daimon",
        cached_id="ag_stale",
        apply_callable=_noop_apply,
        cache=cache,
    )

    assert out == "ag_fresh", "archived retrieve must invalidate cache before tag lookup"


# ---------------------------------------------------------------------------
# Cache unit tests: size-eviction, TTL-via-timer, key round-trip
# ---------------------------------------------------------------------------


def test_cache_key_round_trip(tenant_id: uuid.UUID) -> None:
    """Cache key is (tenant_id, kind, daimon_tag) — no lossy encoding."""
    cache: ResolverCache = new_resolver_cache()
    key = (tenant_id, "agent", "my-tag")
    cache[key] = "ag_abc"
    assert cache.get(key) == "ag_abc", "cache key round-trip must return stored value"


def test_new_resolver_cache_size_eviction() -> None:
    """Cache evicts oldest entries when maxsize is exceeded."""
    small = TTLCache[tuple[int, str, str], str](maxsize=3, ttl=300)
    for i in range(5):
        small[(i, "agent", "tag")] = f"ag_{i}"
    assert len(small) <= 3, "size-eviction must cap the cache at maxsize"


def test_new_resolver_cache_ttl_expiry_via_timer() -> None:
    """TTLCache timer= injection: advancing the timer past ttl evicts the key."""
    fake_time: list[float] = [0.0]

    def timer() -> float:
        return fake_time[0]

    cache = TTLCache[str, str](maxsize=10, ttl=300, timer=timer)
    cache["k"] = "v"
    assert "k" in cache, "key should be present before TTL expires"

    fake_time[0] = 301.0
    assert "k" not in cache, "key must be evicted after TTL expires (timer injection)"


# ---------------------------------------------------------------------------
# Agent — total miss / apply_callable
# ---------------------------------------------------------------------------


async def test_resolve_agent_total_miss_invokes_apply_callable_then_retries(
    tenant_id: uuid.UUID,
    resolver_cache: ResolverCache,
) -> None:
    fresh = ma_agent(id="ag_fresh", name="daimon", tenant_id=tenant_id)
    applied = False

    # First LIST returns empty; after apply_callable runs we swap the route to
    # return the seeded agent. Use a mutable slot so both handlers share state.
    router = MARouter()

    def list_handler(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        if applied:
            return list_response([_agent_payload(fresh)])
        return list_response([])

    router.add("GET", r"/v1/agents", list_handler)
    client = build_fake_anthropic(router.dispatch)

    async def fake_apply() -> object:
        nonlocal applied
        applied = True
        return object()

    out = await resolve_agent(
        client,
        tenant_id=tenant_id,
        daimon_tag="daimon",
        apply_callable=fake_apply,
        cache=resolver_cache,
    )

    assert applied, "resolver must invoke apply_callable on total miss"
    assert out == "ag_fresh", "retry tag lookup after apply must return seeded agent"


async def test_resolve_agent_miss_apply_callable_awaited_exactly_once(
    tenant_id: uuid.UUID,
    resolver_cache: ResolverCache,
) -> None:
    """apply_callable must be awaited exactly once per miss, no more."""
    router = MARouter()
    # Always return the fresh agent so the retry succeeds immediately.
    fresh = ma_agent(id="ag_fresh", name="daimon", tenant_id=tenant_id)

    apply_calls = 0
    applied = False

    def list_handler(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        if applied:
            return list_response([_agent_payload(fresh)])
        return list_response([])

    router.add("GET", r"/v1/agents", list_handler)
    client = build_fake_anthropic(router.dispatch)

    async def counting_apply() -> object:
        nonlocal apply_calls, applied
        apply_calls += 1
        applied = True
        return object()

    await resolve_agent(
        client,
        tenant_id=tenant_id,
        daimon_tag="daimon",
        apply_callable=counting_apply,
        cache=resolver_cache,
    )

    assert apply_calls == 1, "apply_callable must be awaited exactly once per miss"


async def test_resolve_agent_closure_targets_resolving_tenant_id(
    tenant_id: uuid.UUID,
    resolver_cache: ResolverCache,
) -> None:
    """The injected apply_callable closure must capture and target the
    resolving tenant_id, not any other tenant."""
    other_tenant_id = uuid.uuid4()
    assert other_tenant_id != tenant_id

    router = MARouter()
    fresh = ma_agent(id="ag_fresh", name="daimon", tenant_id=tenant_id)
    applied_for: list[uuid.UUID] = []
    applied = False

    def list_handler(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        if applied:
            return list_response([_agent_payload(fresh)])
        return list_response([])

    router.add("GET", r"/v1/agents", list_handler)
    client = build_fake_anthropic(router.dispatch)

    # Closure captures the resolving tenant_id (simulates caller pattern).
    async def apply_for_tenant() -> object:
        nonlocal applied
        applied_for.append(tenant_id)  # closure-captured tenant_id
        applied = True
        return object()

    out = await resolve_agent(
        client,
        tenant_id=tenant_id,
        daimon_tag="daimon",
        apply_callable=apply_for_tenant,
        cache=resolver_cache,
    )

    assert out == "ag_fresh", "resolver must return the seeded agent after apply"
    assert applied_for == [tenant_id], (
        f"apply_callable must target the resolving tenant {tenant_id}; got {applied_for}"
    )
    assert other_tenant_id not in applied_for, "apply_callable must NOT target other tenants"


async def test_resolve_agent_total_miss_after_apply_raises(
    tenant_id: uuid.UUID,
    resolver_cache: ResolverCache,
) -> None:
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, _m: list_response([]))
    client = build_fake_anthropic(router.dispatch)

    applied = False

    async def fake_apply() -> object:
        nonlocal applied
        applied = True
        return object()

    with pytest.raises(MAResolverMissError) as exc_info:
        await resolve_agent(
            client,
            tenant_id=tenant_id,
            daimon_tag="daimon",
            apply_callable=fake_apply,
            cache=resolver_cache,
        )

    err = exc_info.value
    assert applied, "apply_callable must run before raising"
    assert err.kind == "agent", "miss error kind must be 'agent'"
    assert err.daimon_tag == "daimon", "miss error must carry daimon_tag"
    assert err.tenant_id == tenant_id, "miss error must carry tenant_id"
    msg = str(err)
    assert "daimon" in msg and str(tenant_id) in msg, (
        "miss error message must include daimon_tag and tenant_id for ops"
    )


# ---------------------------------------------------------------------------
# apply_callable receives the resolving tenant_id via closure (MT-1a)
# ---------------------------------------------------------------------------


async def test_resolve_total_miss_apply_callable_receives_resolving_tenant_id(
    tenant_id: uuid.UUID,
    resolver_cache: ResolverCache,
) -> None:
    """MT-1a: when the miss path fires apply_callable, the closure must target
    the tenant_id being resolved — not any other tenant.

    This is the closure-correctness gate: callers must capture `tenant_id`
    in the lambda, not a singleton or the oldest-row tenant.
    """
    other_tenant_id = uuid.uuid4()
    assert other_tenant_id != tenant_id

    fresh = ma_agent(id="ag_fresh", name="daimon", tenant_id=tenant_id)
    reconciled_tenant_ids: list[uuid.UUID] = []

    router = MARouter()
    tag_lookup_called: list[int] = [0]

    def list_handler(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        tag_lookup_called[0] += 1
        if tag_lookup_called[0] > 1:
            return list_response([_agent_payload(fresh)])
        return list_response([])

    router.add("GET", r"/v1/agents", list_handler)
    client = build_fake_anthropic(router.dispatch)

    # Simulate the closure callers construct — captures the resolving tenant_id.
    async def closure_apply() -> object:
        reconciled_tenant_ids.append(tenant_id)  # closure-captured
        return object()

    out = await resolve_agent(
        client,
        tenant_id=tenant_id,
        daimon_tag="daimon",
        apply_callable=closure_apply,
        cache=resolver_cache,
    )

    assert out == "ag_fresh", "retry after apply must return the seeded agent"
    assert reconciled_tenant_ids == [tenant_id], (
        f"apply_callable must target the resolving tenant ({tenant_id}), "
        f"not another tenant; got {reconciled_tenant_ids}"
    )
    assert other_tenant_id not in reconciled_tenant_ids, (
        "apply_callable must NOT target the oldest/other tenant (MT-1a correctness)"
    )


# ---------------------------------------------------------------------------
# Agent — error propagation
# ---------------------------------------------------------------------------


async def test_resolve_agent_5xx_propagates(
    tenant_id: uuid.UUID,
    resolver_cache: ResolverCache,
) -> None:
    """Non-404 status errors must not be swallowed (guideline:architecture)."""
    list_calls = 0

    def list_handler(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        nonlocal list_calls
        list_calls += 1
        return list_response([])

    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents/ag_any",
        lambda req, _m: httpx.Response(
            503,
            json={
                "type": "error",
                "error": {"type": "service_unavailable", "message": "down"},
            },
        ),
    )
    router.add("GET", r"/v1/agents", list_handler)
    client = build_fake_anthropic(router.dispatch)

    with pytest.raises(APIStatusError) as exc_info:
        await resolve_agent(
            client,
            tenant_id=tenant_id,
            daimon_tag="daimon",
            cached_id="ag_any",
            apply_callable=_noop_apply,
            cache=resolver_cache,
        )

    assert exc_info.value.status_code == 503, "503 must surface to caller"
    assert list_calls == 0, "tag lookup must not run when retrieve raises non-404"


# ---------------------------------------------------------------------------
# Environment — parity tests (probe P2: both 404 and archived branches exist)
# ---------------------------------------------------------------------------


async def test_resolve_environment_404_falls_through_to_tag_lookup(
    tenant_id: uuid.UUID,
    resolver_cache: ResolverCache,
) -> None:
    fresh = ma_environment(id="env_fresh", name="daimon", tenant_id=tenant_id)

    router = MARouter()
    router.add(
        "GET",
        r"/v1/environments/env_gone",
        lambda req, _m: httpx.Response(
            404,
            json={
                "type": "error",
                "error": {"type": "not_found_error", "message": "missing"},
            },
        ),
    )
    router.add(
        "GET",
        r"/v1/environments",
        lambda req, _m: list_response([_env_payload(fresh)]),
    )
    client = build_fake_anthropic(router.dispatch)

    out = await _resolve_environment(
        client, tenant_id=tenant_id, cached_id="env_gone", cache=resolver_cache
    )

    assert out == "env_fresh", "404 on cached env id should re-resolve via tag"


async def test_resolve_environment_400_invalid_falls_through_to_tag_lookup(
    tenant_id: uuid.UUID,
    resolver_cache: ResolverCache,
) -> None:
    """Parity with the agent 400 path — malformed env ids must fall through too."""
    fresh = ma_environment(id="env_fresh", name="daimon", tenant_id=tenant_id)

    router = MARouter()
    router.add(
        "GET",
        r"/v1/environments/env_pending",
        lambda req, _m: httpx.Response(
            400,
            json={
                "type": "error",
                "error": {"type": "invalid_request_error", "message": "Invalid environment ID."},
            },
        ),
    )
    router.add(
        "GET",
        r"/v1/environments",
        lambda req, _m: list_response([_env_payload(fresh)]),
    )
    client = build_fake_anthropic(router.dispatch)

    out = await _resolve_environment(
        client, tenant_id=tenant_id, cached_id="env_pending", cache=resolver_cache
    )

    assert out == "env_fresh", "400 on cached env id should re-resolve via tag"


async def test_resolve_environment_finds_the_record_selfhosted_init_made_on_a_keyed_install(
    db_session, db_session_factory, resolver_cache: ResolverCache
) -> None:
    from daimon.core.stores.selfhosted_resources import SelfHostedEnvironments
    from daimon.testing.factories import make_account, make_tenant

    from .stores.test_selfhosted_resources import environment_spec, scope

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    made = await SelfHostedEnvironments(db_session_factory).create(
        scope(str(tenant.id), str(account.id)), environment_spec("daimon"), key="init"
    )
    router = MARouter()
    router.add("GET", r"/v1/environments$", lambda _r, _m: list_response([]))

    out = await _resolve_environment(
        build_fake_anthropic(router.dispatch),
        tenant_id=tenant.id,
        cache=resolver_cache,
        records=db_session_factory,
    )

    assert out == made.ref.id


@pytest.mark.parametrize(
    ("agent_id", "takes_record"),
    [("ag_1", False), ("sh_agent_1", True), ("dm_agent_1", True), (None, False)],
    ids=["claude-agent", "selfhosted-agent", "daimon-agent", "no-agent"],
)
async def test_every_environment_lookup_takes_the_environment_its_agent_runs_in(
    db_session,
    db_session_factory,
    resolver_cache: ResolverCache,
    agent_id: str | None,
    takes_record: bool,
) -> None:
    """After `daimon selfhosted init` a record shares the Anthropic environment's name and is
    newer: an agent kept at Anthropic (or a person naming it) gets the Anthropic one, the only
    kind Anthropic takes, and one of Daimon's own agents the record, by either lookup."""
    from daimon.core.defaults.ma_index import find_environment_by_daimon_tag
    from daimon.core.stores.selfhosted_resources import SelfHostedEnvironments
    from daimon.testing.factories import make_account, make_tenant

    from .stores.test_selfhosted_resources import environment_spec, scope

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    made = await SelfHostedEnvironments(db_session_factory).create(
        scope(str(tenant.id), str(account.id)), environment_spec("daimon"), key="init"
    )
    anthropic_env = ma_environment(id="env_1", name="daimon", tenant_id=tenant.id)
    router = MARouter()
    router.add(
        "GET", r"/v1/environments$", lambda _r, _m: list_response([_env_payload(anthropic_env)])
    )
    client = build_fake_anthropic(router.dispatch)
    expected = made.ref.id if takes_record else "env_1"

    found = await find_environment_by_daimon_tag(
        client, tenant_id=tenant.id, name="daimon", agent_id=agent_id, records=db_session_factory
    )

    assert found is not None and found.id == expected
    if agent_id is not None:
        resolved = await _resolve_environment(
            client,
            tenant_id=tenant.id,
            cache=resolver_cache,
            records=db_session_factory,
            agent_id=agent_id,
        )
        assert resolved == expected, "both lookups follow one rule"


async def test_resolve_environment_keeps_a_claude_agents_live_cached_environment(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    resolver_cache: ResolverCache,
) -> None:
    from daimon.core.stores.selfhosted_resources import SelfHostedEnvironments
    from daimon.testing.factories import make_account, make_tenant

    from .stores.test_selfhosted_resources import environment_spec, scope

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    await SelfHostedEnvironments(db_session_factory).create(
        scope(str(tenant.id), str(account.id)), environment_spec("daimon"), key="init"
    )
    claude_env = ma_environment(id="env_claude", name="daimon", tenant_id=tenant.id)
    router = MARouter()
    router.add_environment(claude_env)

    resolved = await _resolve_environment(
        build_fake_anthropic(router.dispatch),
        tenant_id=tenant.id,
        cached_id=claude_env.id,
        cache=resolver_cache,
        records=db_session_factory,
        agent_id="ag_claude",
    )

    assert resolved == claude_env.id


async def test_a_keyless_team_seeds_its_defaults_once_before_names_it_lacks_miss(
    db_session, db_session_factory, resolver_cache: ResolverCache
) -> None:
    from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
    from daimon.testing.factories import make_tenant

    tenant = await make_tenant(db_session)
    await db_session.commit()
    client = build_fake_anthropic(MARouter().dispatch)
    client.api_key = ANTHROPIC_UNCONFIGURED_PLACEHOLDER
    applied: list[None] = []

    async def apply() -> None:
        applied.append(None)

    for _ in range(2):
        with pytest.raises(MAResolverMissError):
            await resolve_agent(
                client,
                tenant_id=tenant.id,
                daimon_tag="missing",
                apply_callable=apply,
                cache=resolver_cache,
                records=db_session_factory,
            )

    assert len(applied) == 1, "a name still missing after a seed misses without seeding again"


async def test_resolve_agent_takes_the_record_a_name_holds_over_a_live_managed_agent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    resolver_cache: ResolverCache,
) -> None:
    from daimon.core.stores.selfhosted_resources import SelfHostedAgents
    from daimon.testing.factories import make_account, make_tenant

    from .stores.test_selfhosted_resources import agent_spec, scope

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    made = await SelfHostedAgents(db_session_factory).create(
        scope(str(tenant.id), str(account.id)), agent_spec("aria"), key="convert"
    )

    def managed_agents(_r: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        raise AssertionError("a name a record holds never goes to Anthropic")

    router = MARouter()
    router.add("GET", r"/v1/agents", managed_agents)

    out = await resolve_agent(
        build_fake_anthropic(router.dispatch),
        tenant_id=tenant.id,
        daimon_tag="aria",
        cached_id="ag_copy",  # a routine saved the Managed Agents copy's id before a convert
        apply_callable=_noop_apply,
        cache=resolver_cache,
        records=db_session_factory,
    )

    assert out == made.ref.id, "the record, not the cached Managed Agents id"


async def test_resolve_environment_archived_falls_through_to_tag_lookup(
    tenant_id: uuid.UUID,
    resolver_cache: ResolverCache,
) -> None:
    archived = ma_environment(
        id="env_old",
        name="daimon",
        tenant_id=tenant_id,
        archived_at=datetime.now(UTC).isoformat(),
    )
    fresh = ma_environment(id="env_fresh", name="daimon", tenant_id=tenant_id)

    router = MARouter()
    router.add(
        "GET",
        r"/v1/environments/env_old",
        lambda req, _m: httpx.Response(200, json=_env_payload(archived)),
    )
    router.add(
        "GET",
        r"/v1/environments",
        lambda req, _m: list_response([_env_payload(fresh)]),
    )
    client = build_fake_anthropic(router.dispatch)

    out = await _resolve_environment(
        client, tenant_id=tenant_id, cached_id="env_old", cache=resolver_cache
    )

    assert out == "env_fresh", (
        "archived_at populated on env should fall through to tag lookup "
        "(probe P2: envs can return 200 with archived_at set)"
    )


async def test_resolve_environment_cached_id_wrong_tenant_falls_through_to_tag_lookup(
    tenant_id: uuid.UUID,
    resolver_cache: ResolverCache,
) -> None:
    other_tenant = ma_environment(id="env_other", name="daimon", tenant_id=uuid.uuid4())
    fresh = ma_environment(id="env_fresh", name="daimon", tenant_id=tenant_id)

    router = MARouter()
    router.add(
        "GET",
        r"/v1/environments/env_other",
        lambda req, _m: httpx.Response(200, json=_env_payload(other_tenant)),
    )
    router.add(
        "GET",
        r"/v1/environments",
        lambda req, _m: list_response([_env_payload(fresh)]),
    )
    client = build_fake_anthropic(router.dispatch)

    out = await _resolve_environment(
        client, tenant_id=tenant_id, cached_id="env_other", cache=resolver_cache
    )

    assert out == "env_fresh", (
        "a live cached env id tagged with another tenant's daimon_tenant must "
        "not be adopted — fall through to the tenant-filtered tag lookup"
    )


async def test_resolve_environment_total_miss_invokes_apply_defaults(
    tenant_id: uuid.UUID,
    resolver_cache: ResolverCache,
) -> None:
    fresh = ma_environment(id="env_fresh", name="daimon", tenant_id=tenant_id)
    applied = False

    def list_handler(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        if applied:
            return list_response([_env_payload(fresh)])
        return list_response([])

    router = MARouter()
    router.add("GET", r"/v1/environments", list_handler)
    client = build_fake_anthropic(router.dispatch)

    async def fake_apply() -> object:
        nonlocal applied
        applied = True
        return object()

    out = await _resolve_environment(
        client, tenant_id=tenant_id, apply_callable=fake_apply, cache=resolver_cache
    )

    assert applied, "env resolver must invoke apply_callable on total miss"
    assert out == "env_fresh", "env retry tag lookup must succeed after apply"


# ---------------------------------------------------------------------------
# Module-API smoke
# ---------------------------------------------------------------------------


def test_module_exports_public_api() -> None:
    from daimon.core import ma_resolver

    assert callable(ma_resolver.resolve_agent), "resolve_agent must be exported"
    assert callable(ma_resolver.resolve_environment), "resolve_environment must be exported"
    assert issubclass(ma_resolver.MAResolverMissError, Exception), (
        "MAResolverMissError must be a public Exception subclass"
    )
    assert callable(ma_resolver.new_resolver_cache), "new_resolver_cache must be exported"
    assert ma_resolver.ResolverCache is not None, "ResolverCache alias must be exported"

    # Static-analysis assertion: signatures match for both resolvers (no
    # accidental signature drift between agent and environment resolvers).
    import inspect

    agent_sig = inspect.signature(ma_resolver.resolve_agent)
    env_sig = inspect.signature(ma_resolver.resolve_environment)
    # The environment resolver adds only the agent it serves.
    assert [*agent_sig.parameters.keys(), "agent_id"] == list(env_sig.parameters.keys()), (
        "resolve_agent and resolve_environment must share the same parameter shape"
    )


# Anchor `Awaitable` / `Callable` imports to a typed alias so pyright keeps
# them as live references. Tests construct `async def` stubs directly, but
# this alias documents the public contract that resolve_* accepts.
_ApplyCallable = Callable[[], Awaitable[object]]


async def test_skills_listing_is_single_flight_and_expires_after_its_ttl() -> None:
    """Concurrent channel-skill turns share one listing; a failure is not
    cached, and the listing is fetched again once its 30 s window passes."""
    clock = [0.0]
    cache = ResolverCache(timer=lambda: clock[0])
    calls: list[int] = []
    fail = [False]

    async def dispatch(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/skills", f"unexpected call {request.url.path}"
        calls.append(1)
        await asyncio.sleep(0.01)
        if fail[0]:
            return httpx.Response(500, json={"type": "error", "error": {"type": "api_error"}})
        return list_response([skill_response("skill_1")])

    client = AsyncAnthropic(
        api_key="test",
        max_retries=0,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(dispatch)),
    )
    listings = await asyncio.gather(*(list_skills_lenient_cached(client, cache) for _ in range(3)))
    assert len(calls) == 1, f"concurrent callers must share one listing, got {len(calls)}"
    assert all(rows[0].id == "skill_1" and not truncated for rows, truncated in listings), (
        "every caller sees the shared listing"
    )

    clock[0] = 29.0
    await list_skills_lenient_cached(client, cache)
    assert len(calls) == 1, "a listing inside its window is reused"

    clock[0] = 31.0
    fail[0] = True
    with pytest.raises(APIStatusError):
        await list_skills_lenient_cached(client, cache)
    fail[0] = False
    await list_skills_lenient_cached(client, cache)
    assert len(calls) == 3, "an expired listing is refetched and a failed one is not cached"


# ---------------------------------------------------------------------------
# Derived-uuid lookup
# ---------------------------------------------------------------------------


class _AgentsState:
    """Org agents served by list and retrieve; counts calls per path."""

    def __init__(self, *agents: BetaManagedAgentsAgent) -> None:
        self.agents = {agent.id: agent for agent in agents}
        self.calls: dict[str, int] = {}

    async def dispatch(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        self.calls[path] = self.calls.get(path, 0) + 1
        if path == "/v1/agents":
            await asyncio.sleep(0.01)
            live = [a for a in self.agents.values() if a.archived_at is None]
            return list_response([_agent_payload(a) for a in live])
        agent = self.agents.get(path.removeprefix("/v1/agents/"))
        if agent is None:
            return not_found_response("missing")
        return httpx.Response(200, json=_agent_payload(agent))


def _state_client(state: _AgentsState) -> AsyncAnthropic:
    return AsyncAnthropic(
        api_key="test",
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(state.dispatch)),
    )


async def test_derived_lookup_lists_once_then_retrieves_when_uuid_known(
    tenant_id: uuid.UUID,
) -> None:
    """Concurrent misses share one org listing; later calls retrieve by MA id."""
    clock = [0.0]
    cache = ResolverCache(timer=lambda: clock[0])
    agents = [ma_agent(id=f"ag_{n}", name=f"agent-{n}", tenant_id=tenant_id) for n in range(3)]
    state = _AgentsState(*agents, ma_agent(id="ag_other", tenant_id=uuid.uuid4()))
    derived = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="ag_1")
    client = _state_client(state)
    try:
        found = await asyncio.gather(
            *(
                find_agent_by_derived_uuid_cached(
                    client, cache, tenant_id=tenant_id, agent_id=derived
                )
                for _ in range(10)
            )
        )
        assert {a.id for a in found if a is not None} == {"ag_1"}, "every caller finds ag_1"
        assert state.calls == {"/v1/agents": 1}, "concurrent misses share one listing"
        clock[0] = 31.0
        other = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="ag_2")
        hit = await find_agent_by_derived_uuid_cached(
            client, cache, tenant_id=tenant_id, agent_id=other
        )
        assert hit is not None and hit.id == "ag_2", "the listing maps every tenant agent"
        assert state.calls == {"/v1/agents": 1, "/v1/agents/ag_2": 1}, (
            "a known uuid is retrieved, not listed"
        )
    finally:
        await client.close()


async def test_derived_lookup_returns_none_when_known_agent_archived_or_moved(
    tenant_id: uuid.UUID,
) -> None:
    """A mapped agent archived or re-tagged a moment ago is not found: a known
    uuid is retrieved fresh, never from the 30 s agent cache."""
    cache = ResolverCache()
    state = _AgentsState(ma_agent(id="ag_a", tenant_id=tenant_id))
    derived = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="ag_a")
    client = _state_client(state)
    try:
        assert await find_agent_by_derived_uuid_cached(
            client, cache, tenant_id=tenant_id, agent_id=derived
        ), "the listing finds the live agent"
        state.agents["ag_a"] = ma_agent(
            id="ag_a", tenant_id=tenant_id, archived_at=datetime.now(UTC)
        )
        assert (
            await find_agent_by_derived_uuid_cached(
                client, cache, tenant_id=tenant_id, agent_id=derived
            )
            is None
        ), "an archived agent is not found"
        state.agents["ag_a"] = ma_agent(id="ag_a", tenant_id=uuid.uuid4())
        assert (
            await find_agent_by_derived_uuid_cached(
                client, cache, tenant_id=tenant_id, agent_id=derived
            )
            is None
        ), "an agent tagged with another tenant is not found"
        assert state.calls["/v1/agents"] == 1, "neither miss re-lists the org"
    finally:
        await client.close()


async def test_derived_lookup_evicts_mapping_when_agent_deleted(
    tenant_id: uuid.UUID,
) -> None:
    """A 404 on the mapped id is not found and the next call lists again."""
    clock = [0.0]
    cache = ResolverCache(timer=lambda: clock[0])
    state = _AgentsState(ma_agent(id="ag_a", tenant_id=tenant_id))
    derived = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="ag_a")
    client = _state_client(state)
    try:
        await find_agent_by_derived_uuid_cached(
            client, cache, tenant_id=tenant_id, agent_id=derived
        )
        del state.agents["ag_a"]
        clock[0] = 31.0
        for _ in range(2):
            assert (
                await find_agent_by_derived_uuid_cached(
                    client, cache, tenant_id=tenant_id, agent_id=derived
                )
                is None
            ), "a deleted agent is not found"
        assert state.calls == {"/v1/agents": 2, "/v1/agents/ag_a": 1}, (
            "the 404 drops the mapping, so the next call lists instead of retrieving"
        )
    finally:
        await client.close()
