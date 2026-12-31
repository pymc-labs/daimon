"""MA resolver: live-id lookup with TTL cache and self-heal via injected apply_callable.

Per fire/turn, the scheduler/Discord/CLI ask `resolve_agent` /
`resolve_environment` for a live MA id by daimon-tag. Internal chain:
the Daimon record the name holds (given `records`; an environment only for an
agent that is a record) -> cached_id retrieve
(archived_at liveness + daimon_tenant ownership check) -> TTL cache hit ->
daimon-tag lookup -> apply_callable + retry -> MAResolverMissError.

`archived_at is None` is the load-bearing liveness invariant. MA returns
200 with `archived_at` populated for archived agents (probe P1) and for
archived environments (probe P2). Treating only 404 as "missing" lets a
stale cached id flow downstream and corrupt downstream sessions.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from time import monotonic
from typing import Literal, overload

import structlog
from anthropic import APIStatusError, AsyncAnthropic
from anthropic.types.beta import BetaEnvironment, BetaManagedAgentsAgent
from anthropic.types.beta.skill_list_response import SkillListResponse
from cachetools import TTLCache
from daimon.core.anthropic_guard import anthropic_configured
from daimon.core.defaults.builtin_agent import route_builtin_agent
from daimon.core.defaults.ma_index import (
    environment_records,
    list_agents_by_tenant,
    list_environments_by_tenant,
    list_skills_lenient,
    pick_renamed_seeded_agent,
)
from daimon.core.defaults.metadata import (
    BUILTIN_AGENT_NAME,
    LEGACY_BUILTIN_AGENT_NAME,
    MA_METADATA_KEY_ACCOUNT,
    MA_METADATA_KEY_NAME,
    MA_METADATA_KEY_TENANT,
    is_renamed_seeded_agent,
)
from daimon.core.defaults.owned import resolve_owned_agent
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent, retrieve_environment
from daimon.core.stores.selfhosted_resources import SelfHostedEnvironments
from mux.contracts.ids import Scope
from mux.contracts.resources import Agent, Environment
from mux.errors import ProviderError, ScopeViolation
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_log = structlog.get_logger(__name__)

Kind = Literal["agent", "environment"]
_CacheKey = tuple[uuid.UUID, Kind, str]
_ResourceKey = tuple[uuid.UUID, str]
_SkillsListing = tuple[list[SkillListResponse], bool]
_DerivedAgents = dict[uuid.UUID, BetaManagedAgentsAgent]
# The skills list is org-wide, so one entry covers every tenant.
_SKILLS_KEY = "skills"


class ResolverCache(TTLCache[_CacheKey, str]):
    """Resolver ids and one shared listing per tenant and resource kind."""

    def __init__(
        self, maxsize: int = 500, ttl: float = 1800, timer: Callable[[], float] = monotonic
    ) -> None:
        super().__init__(maxsize=maxsize, ttl=ttl, timer=timer)
        self.inflight: dict[tuple[uuid.UUID, Kind], asyncio.Task[dict[str, str]]] = {}
        # Full resources are short lived because admission uses their metadata
        # for authorization and their archive state for liveness.
        self.agents: TTLCache[_ResourceKey, BetaManagedAgentsAgent] = TTLCache[
            _ResourceKey, BetaManagedAgentsAgent
        ](500, 30, timer=timer)
        self.environments: TTLCache[_ResourceKey, BetaEnvironment] = TTLCache[
            _ResourceKey, BetaEnvironment
        ](500, 30, timer=timer)
        self.agent_retrieves: dict[_ResourceKey, asyncio.Task[BetaManagedAgentsAgent]] = {}
        self.environment_retrieves: dict[_ResourceKey, asyncio.Task[BetaEnvironment]] = {}
        # (account_id, agent_id, public_url) -> MCP vault id. Finding a vault
        # walks every vault in the workspace; a hit is checked live (one
        # retrieve) before use, so a deleted or archived vault is replaced.
        self.mcp_vault_ids: TTLCache[tuple[uuid.UUID, uuid.UUID, str], str] = TTLCache[
            tuple[uuid.UUID, uuid.UUID, str], str
        ](1024, 600, timer=timer)
        # `list_skills_lenient` for channel-skill turns. Short lived: it only
        # screens mount-name clashes, and a new skill should show up quickly.
        self.skills_listing: TTLCache[str, _SkillsListing] = TTLCache[str, _SkillsListing](
            1, 30, timer=timer
        )
        self.skills_listing_inflight: dict[str, asyncio.Task[_SkillsListing]] = {}
        # (tenant_id, derived agent uuid) -> MA agent id. The uuid is a fixed
        # uuid5 of that pair, so an entry never goes stale; liveness and tenant
        # are re-checked on every read, and the TTL only bounds memory.
        self.derived_agent_ids: TTLCache[tuple[uuid.UUID, uuid.UUID], str] = TTLCache[
            tuple[uuid.UUID, uuid.UUID], str
        ](4096, 86400, timer=timer)
        self.derived_agent_listings: dict[uuid.UUID, asyncio.Task[_DerivedAgents]] = {}
        # Keyless teams whose defaults were seeded lately: a name still missing is a miss.
        self.seeded: TTLCache[uuid.UUID, bool] = TTLCache[uuid.UUID, bool](4096, ttl, timer=timer)


async def _retrieve_shared[Resource: (BetaManagedAgentsAgent, BetaEnvironment)](
    cache: TTLCache[_ResourceKey, Resource],
    inflight: dict[_ResourceKey, asyncio.Task[Resource]],
    key: _ResourceKey,
    load: Callable[[], Awaitable[Resource]],
) -> Resource:
    hit = cache.get(key)
    if hit is not None:
        return hit
    task = inflight.get(key)
    if task is None:

        async def fetch() -> Resource:
            result = await load()
            # Publish before the task completes: otherwise its done callback can
            # clear inflight before a waiting caller populates the cache.
            if result.archived_at is None and result.metadata.get(MA_METADATA_KEY_TENANT) == str(
                key[0]
            ):
                cache[key] = result
            return result

        task = asyncio.create_task(fetch())
        inflight[key] = task

        def clear(done: asyncio.Task[Resource]) -> None:
            if inflight.get(key) is done:
                del inflight[key]
            if not done.cancelled():
                done.exception()

        task.add_done_callback(clear)
    return await asyncio.shield(task)


async def retrieve_agent_cached(
    client: AsyncAnthropic,
    cache: ResolverCache,
    tenant_id: uuid.UUID,
    agent_id: str,
    *,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaManagedAgentsAgent:
    """`records` reads an agent Daimon keeps itself, on OpenAI, Gemini or its own computer."""
    backend_scope = resource_scope(tenant_id=str(tenant_id))
    key = (tenant_id, agent_id)
    try:
        return await _retrieve_shared(
            cache.agents,
            cache.agent_retrieves,
            key,
            lambda: retrieve_agent(client, agent_id, scope=backend_scope, records=records),
        )
    except ScopeViolation:
        cache.agents.pop(key, None)
        raise
    except APIStatusError as err:
        if err.status_code in (400, 404):
            cache.agents.pop(key, None)
        raise


async def retrieve_environment_cached(
    client: AsyncAnthropic,
    cache: ResolverCache,
    tenant_id: uuid.UUID,
    environment_id: str,
    *,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaEnvironment:
    backend_scope = resource_scope(tenant_id=str(tenant_id))
    key = (tenant_id, environment_id)
    try:
        return await _retrieve_shared(
            cache.environments,
            cache.environment_retrieves,
            key,
            lambda: retrieve_environment(
                client, environment_id, scope=backend_scope, records=records
            ),
        )
    except ScopeViolation:
        cache.environments.pop(key, None)
        raise
    except APIStatusError as err:
        if err.status_code in (400, 404):
            cache.environments.pop(key, None)
        raise


async def list_skills_lenient_cached(
    client: AsyncAnthropic, cache: ResolverCache
) -> _SkillsListing:
    """`list_skills_lenient`, shared by concurrent callers and reused for 30 s.

    Every turn in a channel with channel skills reads the whole org's skills
    list; this keeps a busy channel to one listing per window. A failed
    listing is not cached. Callers must not mutate the returned list.
    """
    hit = cache.skills_listing.get(_SKILLS_KEY)
    if hit is not None:
        return hit
    task = cache.skills_listing_inflight.get(_SKILLS_KEY)
    if task is None:

        async def fetch() -> _SkillsListing:
            listing = await list_skills_lenient(client)
            # Publish before the task completes, as `_retrieve_shared` does.
            cache.skills_listing[_SKILLS_KEY] = listing
            return listing

        task = asyncio.create_task(fetch())
        cache.skills_listing_inflight[_SKILLS_KEY] = task

        def clear(done: asyncio.Task[_SkillsListing]) -> None:
            if cache.skills_listing_inflight.get(_SKILLS_KEY) is done:
                del cache.skills_listing_inflight[_SKILLS_KEY]
            if not done.cancelled():
                done.exception()

        task.add_done_callback(clear)
    return await asyncio.shield(task)


async def _list_derived_agents(
    client: AsyncAnthropic,
    cache: ResolverCache,
    tenant_id: uuid.UUID,
    records: async_sessionmaker[AsyncSession] | None,
) -> _DerivedAgents:
    """The tenant's live agents by derived uuid, one listing for concurrent callers."""
    task = cache.derived_agent_listings.get(tenant_id)
    if task is None:

        async def load() -> _DerivedAgents:
            agents = {
                derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id): agent
                for agent in await list_agents_by_tenant(
                    client, tenant_id=tenant_id, records=records
                )
            }
            # Publish before the task completes, as `_retrieve_shared` does.
            for derived, agent in agents.items():
                cache.derived_agent_ids[(tenant_id, derived)] = agent.id
            return agents

        task = asyncio.create_task(load())
        cache.derived_agent_listings[tenant_id] = task

        def clear(done: asyncio.Task[_DerivedAgents]) -> None:
            if cache.derived_agent_listings.get(tenant_id) is done:
                del cache.derived_agent_listings[tenant_id]
            if not done.cancelled():
                done.exception()

        task.add_done_callback(clear)
    return await asyncio.shield(task)


async def find_agent_by_derived_uuid_cached(
    client: AsyncAnthropic,
    cache: ResolverCache,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaManagedAgentsAgent | None:
    """`find_agent_by_derived_uuid` without listing every agent in the org per call.

    Ordinary tool calls resolve their executing agent this way, and the
    listing pages the whole org. A known uuid costs one uncached retrieve, so
    callers deciding policy or isolation see the agent as fresh as the listing
    did; only an unknown uuid lists. None exactly where the listing would find
    nothing: an archived, deleted or re-tenanted agent.
    """
    key = (tenant_id, agent_id)
    ma_agent_id = cache.derived_agent_ids.get(key)
    if ma_agent_id is None:
        return (await _list_derived_agents(client, cache, tenant_id, records)).get(agent_id)
    try:
        agent = await retrieve_agent(
            client, ma_agent_id, scope=resource_scope(tenant_id=str(tenant_id)), records=records
        )
    except ScopeViolation:
        return None  # the agent is stamped for another tenant now
    except APIStatusError as err:
        if err.status_code not in (400, 404):
            raise
        cache.derived_agent_ids.pop(key, None)
        return None
    if agent.archived_at is not None or agent.metadata.get(MA_METADATA_KEY_TENANT) != str(
        tenant_id
    ):
        return None
    return agent


def new_resolver_cache() -> ResolverCache:
    """Construct a bounded TTL cache for MA resolver results.

    maxsize=500: supports 100-tenant deployments with 5 simultaneous
    agent+environment resolutions each without eviction.
    ttl=1800: 30 minutes limits org-wide MA listings during active turns.
    """
    return ResolverCache()


class MAResolverMissError(Exception):
    """Resolver could not produce a live MA id even after apply_callable ran."""

    def __init__(self, *, kind: Kind, tenant_id: uuid.UUID, daimon_tag: str) -> None:
        super().__init__(
            f"could not resolve {kind} {daimon_tag!r} for tenant {tenant_id} "
            f"(apply_defaults did not produce a matching resource)"
        )
        self.kind: Kind = kind
        self.tenant_id: uuid.UUID = tenant_id
        self.daimon_tag: str = daimon_tag


async def _is_live_agent(client: AsyncAnthropic, agent_id: str, tenant_id: uuid.UUID) -> bool:
    backend_scope = resource_scope(tenant_id=str(tenant_id))
    try:
        obj = await retrieve_agent(client, agent_id, scope=backend_scope)
    except ScopeViolation:
        return False
    except APIStatusError as err:
        # MA returns 400 for malformed / unknown ids (probe
        # `archived_retrieve_shape.py` §13: status_code=400,
        # type=invalid_request_error, message="Invalid agent ID.") and 404 for
        # ids that fail an internal lookup. Both mean "this cached id won't
        # ever resolve a live resource"; fall through to tag lookup so a
        # corrupt DB cell can self-heal. 5xx / 401 / 403 / 429 still propagate.
        if err.status_code in (400, 404):
            return False
        raise
    # Ownership check alongside liveness: a stored id pointing at another
    # tenant's live agent (re-key drift) must not be adopted — fall through to
    # the tenant-filtered tag lookup instead.
    return obj.archived_at is None and obj.metadata.get(MA_METADATA_KEY_TENANT) == str(tenant_id)


async def _is_live_environment(client: AsyncAnthropic, env_id: str, tenant_id: uuid.UUID) -> bool:
    backend_scope = resource_scope(tenant_id=str(tenant_id))
    try:
        obj = await retrieve_environment(client, env_id, scope=backend_scope)
    except ScopeViolation:
        return False
    except APIStatusError as err:
        # MA returns 400 for malformed / unknown ids (probe
        # `archived_retrieve_shape.py` §13: status_code=400,
        # type=invalid_request_error, message="Invalid agent ID.") and 404 for
        # ids that fail an internal lookup. Both mean "this cached id won't
        # ever resolve a live resource"; fall through to tag lookup so a
        # corrupt DB cell can self-heal. 5xx / 401 / 403 / 429 still propagate.
        if err.status_code in (400, 404):
            return False
        raise
    # Same ownership check as _is_live_agent.
    return obj.archived_at is None and obj.metadata.get(MA_METADATA_KEY_TENANT) == str(tenant_id)


async def _list_tag_ids(
    client: AsyncAnthropic,
    tenant_id: uuid.UUID,
    kind: Kind,
) -> dict[str, str]:
    agents: list[BetaManagedAgentsAgent] | None = None
    # Anthropic's own only: a record's name is settled before this, and the cache
    # these fill also serves callers that must never get a record.
    if kind == "agent":
        resources = agents = await list_agents_by_tenant(client, tenant_id=tenant_id)
    else:
        resources = await list_environments_by_tenant(client, tenant_id=tenant_id)
    canonical: dict[str, tuple[str, object, str | None]] = {}
    duplicates: dict[str, list[str | None]] = {}
    for resource in resources:
        name = resource.metadata.get(MA_METADATA_KEY_NAME)
        if name is None:
            continue
        prior = canonical.get(name)
        account = resource.metadata.get(MA_METADATA_KEY_ACCOUNT)
        if prior is None:
            canonical[name] = (resource.id, resource.created_at, account)
        elif str(resource.created_at) > str(prior[1]):
            duplicates.setdefault(name, []).append(prior[2])
            canonical[name] = (resource.id, resource.created_at, account)
        else:
            duplicates.setdefault(name, []).append(account)
    for name, accounts in duplicates.items():
        adopted_id, _, adopted_account = canonical[name]
        _log.warning("ma_index.multi_match", kind=f"{kind}s", count=len(accounts) + 1)
        if kind == "agent":
            _log.warning(
                "ma_index.resolver_ambiguous_name",
                tenant_id=str(tenant_id),
                name=name,
                count=len(accounts) + 1,
                adopted_id=adopted_id,
                adopted_account=adopted_account,
                duplicate_accounts=accounts,
            )
    found = {name: resource_id for name, (resource_id, _, _) in canonical.items()}
    if agents is not None:
        _route_builtin(found, agents, tenant_id)
    return found


def _route_builtin(
    found: dict[str, str], agents: list[BetaManagedAgentsAgent], tenant_id: uuid.UUID
) -> None:
    """Point the built-in name at the seeded agent, or at the old one on a miss.

    A workspace's own `default` keeps the name unless the seeded one holds it too.
    `daimon` still answers with the seeded agent once renamed, for a reference
    a rollback wrote under the old name (`LEGACY_BUILTIN_AGENT_NAME`).
    """
    seeded = route_builtin_agent(agents, tenant_id=tenant_id, surface="ma_resolver")
    if seeded and (BUILTIN_AGENT_NAME not in found or is_renamed_seeded_agent(seeded[0].metadata)):
        found[BUILTIN_AGENT_NAME] = seeded[0].id
    renamed = pick_renamed_seeded_agent(agents)
    if renamed is not None:
        found.setdefault(LEGACY_BUILTIN_AGENT_NAME, renamed.id)


async def _lookup_tags(
    client: AsyncAnthropic,
    tenant_id: uuid.UUID,
    kind: Kind,
    cache: ResolverCache,
) -> dict[str, str]:
    scope = (tenant_id, kind)
    task = cache.inflight.get(scope)
    if task is None:

        async def load() -> dict[str, str]:
            found = await _list_tag_ids(client, tenant_id, kind)
            for name, resource_id in found.items():
                cache[(tenant_id, kind, name)] = resource_id
            return found

        task = asyncio.create_task(load())
        cache.inflight[scope] = task

        def clear(done: asyncio.Task[dict[str, str]]) -> None:
            if cache.inflight.get(scope) is done:
                del cache.inflight[scope]
            if not done.cancelled():
                done.exception()

        task.add_done_callback(clear)
    return await asyncio.shield(task)


@overload
async def named_record(
    records: async_sessionmaker[AsyncSession], scope: Scope, kind: Literal["agent"], name: str
) -> Agent | None: ...
@overload
async def named_record(
    records: async_sessionmaker[AsyncSession],
    scope: Scope,
    kind: Literal["environment"],
    name: str,
) -> Environment | None: ...
@overload
async def named_record(
    records: async_sessionmaker[AsyncSession], scope: Scope, kind: Kind, name: str
) -> Agent | Environment | None: ...
async def named_record(
    records: async_sessionmaker[AsyncSession], scope: Scope, kind: Kind, name: str
) -> Agent | Environment | None:
    """The Daimon record `name` names, else None. A name a record holds means that record on
    every path; only other names go to Managed Agents. The built-in name follows
    `resolve_owned_agent`."""
    try:
        if kind == "agent":
            return await resolve_owned_agent(records, scope, name)
        return await SelfHostedEnvironments(records).resolve(scope, name)
    except ProviderError as miss:
        if miss.category != "not_found":
            raise
        return None


async def find_agent_id_cached(
    client: AsyncAnthropic,
    cache: ResolverCache,
    *,
    tenant_id: uuid.UUID,
    name: str,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> str | None:
    """The live agent `name` (its daimon tag) resolves to: the Daimon record it names, else
    from the cache or one shared listing; None when there is none or no Anthropic key.
    Unlike `resolve_agent`, never applies defaults."""
    scope = resource_scope(tenant_id=str(tenant_id))
    if records is not None and (record := await named_record(records, scope, "agent", name)):
        return record.ref.id
    if not anthropic_configured(client):
        return None
    found = cache.get((tenant_id, "agent", name))
    return found or (await _lookup_tags(client, tenant_id, "agent", cache)).get(name)


async def resolve_agent(
    client: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    daimon_tag: str,
    apply_callable: Callable[[], Awaitable[object]],
    cache: ResolverCache,
    cached_id: str | None = None,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> str:
    return await _resolve(
        kind="agent",
        client=client,
        tenant_id=tenant_id,
        daimon_tag=daimon_tag,
        cached_id=cached_id,
        apply_callable=apply_callable,
        cache=cache,
        liveness=_is_live_agent,
        records=records,
    )


async def read_agent_for_fire(
    client: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    daimon_tag: str,
    cache: ResolverCache,
    cached_id: str | None = None,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> str | None:
    """Read the agent the fire would use before any reconciliation."""
    found, _ = await _read_resolution(
        kind="agent",
        client=client,
        tenant_id=tenant_id,
        daimon_tag=daimon_tag,
        cached_id=cached_id,
        cache=cache,
        liveness=_is_live_agent,
        records=records,
    )
    return found


async def resolve_environment(
    client: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    daimon_tag: str,
    apply_callable: Callable[[], Awaitable[object]],
    cache: ResolverCache,
    cached_id: str | None = None,
    records: async_sessionmaker[AsyncSession] | None = None,
    agent_id: str | None = None,
) -> str:
    """`agent_id` is the agent the environment serves (`environment_records`)."""
    return await _resolve(
        kind="environment",
        client=client,
        tenant_id=tenant_id,
        daimon_tag=daimon_tag,
        cached_id=cached_id,
        apply_callable=apply_callable,
        cache=cache,
        liveness=_is_live_environment,
        records=environment_records(client, records, agent_id),
    )


async def _read_resolution(
    *,
    kind: Kind,
    client: AsyncAnthropic,
    tenant_id: uuid.UUID,
    daimon_tag: str,
    cached_id: str | None,
    cache: ResolverCache,
    liveness: Callable[[AsyncAnthropic, str, uuid.UUID], Awaitable[bool]],
    records: async_sessionmaker[AsyncSession] | None = None,
) -> tuple[str | None, Scope | None]:
    """An existing id, or the record scope to seed when no provider key is present."""
    key: _CacheKey = (tenant_id, kind, daimon_tag)

    # 0. a name a Daimon record holds means the record. With no Anthropic key there is
    # nothing else: the defaults are seeded as records, then read again (as admission does).
    if records is not None:
        scope = resource_scope(tenant_id=str(tenant_id))
        if record := await named_record(records, scope, kind, daimon_tag):
            return record.ref.id, None
        if not anthropic_configured(client):
            return None, scope

    # 1. cached_id liveness probe
    if cached_id is not None:
        if await liveness(client, cached_id, tenant_id):
            cache[key] = cached_id
            return cached_id, None
        cache.pop(key, None)

    # 2. TTL cache
    hit = cache.get(key)
    if hit is not None:
        return hit, None

    # 3. tag lookup
    found = (await _lookup_tags(client, tenant_id, kind, cache)).get(daimon_tag)
    if found is not None:
        cache[key] = found
    return found, None


async def _resolve(
    *,
    kind: Kind,
    client: AsyncAnthropic,
    tenant_id: uuid.UUID,
    daimon_tag: str,
    cached_id: str | None,
    apply_callable: Callable[[], Awaitable[object]],
    cache: ResolverCache,
    liveness: Callable[[AsyncAnthropic, str, uuid.UUID], Awaitable[bool]],
    records: async_sessionmaker[AsyncSession] | None = None,
) -> str:
    found, seed_scope = await _read_resolution(
        kind=kind,
        client=client,
        tenant_id=tenant_id,
        daimon_tag=daimon_tag,
        cached_id=cached_id,
        cache=cache,
        liveness=liveness,
        records=records,
    )
    if found is not None:
        return found
    if seed_scope is not None:
        assert records is not None
        if tenant_id not in cache.seeded:
            await apply_callable()
            cache.seeded[tenant_id] = True
            if record := await named_record(records, seed_scope, kind, daimon_tag):
                return record.ref.id
        raise MAResolverMissError(kind=kind, tenant_id=tenant_id, daimon_tag=daimon_tag)

    # 4. apply_callable + retry (idempotent per fire)
    _log.info(
        "ma_resolver.total_miss_applying_defaults",
        kind=kind,
        daimon_tag=daimon_tag,
        tenant_id=str(tenant_id),
    )
    await apply_callable()

    retried = (await _lookup_tags(client, tenant_id, kind, cache)).get(daimon_tag)
    if retried is not None:
        cache[(tenant_id, kind, daimon_tag)] = retried
        return retried

    # 5. still missing -> raise
    raise MAResolverMissError(kind=kind, tenant_id=tenant_id, daimon_tag=daimon_tag)
