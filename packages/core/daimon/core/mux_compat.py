"""Temporary M0 host edge for legacy Anthropic error and model consumers.

No provider requests belong here. Remove SDK model decoding once every host
consumer uses the neutral resource records (tracked in sprint FOLLOWUPS.md).
"""

from __future__ import annotations

from collections.abc import (
    AsyncGenerator,
    AsyncIterable,
    AsyncIterator,
    Awaitable,
    Callable,
    Mapping,
    Sequence,
)
from contextlib import AbstractAsyncContextManager
from typing import TYPE_CHECKING, cast
from uuid import UUID, uuid4

from anthropic import AnthropicError, AsyncAnthropic
from anthropic._models import construct_type
from anthropic.types.beta import (
    BetaEnvironment,
    BetaManagedAgentsAgent,
    BetaManagedAgentsMemoryStore,
    FileMetadata,
    SkillCreateResponse,
    SkillListResponse,
)
from anthropic.types.beta.memory_stores.beta_managed_agents_memory import BetaManagedAgentsMemory
from anthropic.types.beta.memory_stores.beta_managed_agents_memory_list_item import (
    BetaManagedAgentsMemoryListItem,
)
from anthropic.types.beta.skills import VersionCreateResponse, VersionListResponse
from daimon.core.agent_record_facts import TOOLSET_NAMES, server_rules
from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES
from daimon.core.model_presets import ModelSelection, resolve_model
from daimon.core.mux_backend import managed_agents, resource_ref
from daimon.core.skills.latest_versions import LATEST_VERSIONS
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from mux.contracts.config import DEFAULT_BACKEND
from mux.contracts.ids import Provider, Revision, Scope, SkillRef
from mux.contracts.ports import SkillVersions
from mux.contracts.resources import (
    Agent,
    AgentFilter,
    AgentPatch,
    AgentSpec,
    Environment,
    EnvironmentFilter,
    EnvironmentPatch,
    EnvironmentSpec,
    MCPConnection,
    SkillUpload,
    SkillUploadFile,
    ToolSpec,
)
from mux.drivers.anthropic import (
    AGENT_TOOLS_NAMESPACE,
    AGENT_VERSIONS_NAMESPACE,
    AgentVersions,
    CredentialFileUpload,
    EnvironmentConfig,
    EnvironmentReads,
    NativeArtifacts,
    NativeMemoryStores,
    ResourceAuthorization,
    ResourceWalk,
    StoreCreate,
    agent_record,
    environment_record,
)
from mux.drivers.anthropic import update_agent_ignored as native_update_agent_ignored
from mux.errors import ProviderError
from mux.profiles import DAIMON_RECORD_PROVIDERS, selectable_models
from mux.profiles.anthropic import (
    AGENT_CREATE_NULLS_NAMESPACE,
    ARTIFACTS_NAMESPACE,
    ENVIRONMENT_CONFIG_NAMESPACE,
    ENVIRONMENT_READS_NAMESPACE,
    MEMORY_STORES_NAMESPACE,
    MODEL_CONFIG_NAMESPACE,
    MULTIAGENT_NAMESPACE,
    RESOURCE_WALK_NAMESPACE,
    SKILLS_VERSIONS_NAMESPACE,
    VAULTS_NAMESPACE,
)
from mux.profiles.selfhosted import LOOP
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from anthropic.types.beta import BetaManagedAgentsVault
    from anthropic.types.beta.vaults.beta_managed_agents_credential import (
        BetaManagedAgentsCredential,
    )
    from mux.contracts.resources import Skill, SkillVersion
    from mux.drivers.anthropic import AnthropicManagedAgents
    from mux.drivers.anthropic import Vaults as NativeVaults


async def legacy_call[T](call: Awaitable[T]) -> T:
    """Preserve today's exception type, message and response at the host edge."""
    try:
        return await call
    except ProviderError as error:
        if isinstance(error.__cause__, AnthropicError):
            raise error.__cause__ from None
        raise


async def legacy_iter[T](items: AsyncIterable[T]) -> AsyncIterator[T]:
    try:
        async for item in items:
            yield item
    except ProviderError as error:
        if isinstance(error.__cause__, AnthropicError):
            raise error.__cause__ from None
        raise


# Payload codecs are deliberately at the host edge: existing authoring models
# mirror SDK kwargs, while all calls themselves consume neutral specs/patches.


def _mapping(value: object) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        raise TypeError("expected resource object")
    return cast(Mapping[str, object], value)


def _list(value: object) -> list[object]:
    if not isinstance(value, (list, tuple)):
        raise TypeError("expected resource list")
    return list(cast(Sequence[object], value))


def model_provider(model_id: str) -> Provider:
    """The provider serving `model_id`: a Daimon record's OpenAI or Gemini model, else Claude."""
    for provider in DAIMON_RECORD_PROVIDERS:
        if model_id in selectable_models(provider):
            return provider
    return DEFAULT_BACKEND


def _agent_values(payload: Mapping[str, object]) -> dict[str, object]:
    result = dict(payload)
    extensions: dict[str, object] = {}
    if "model" in result and result["model"] is not None:
        model = resolve_model(cast("ModelSelection", result["model"]))
        model_id = model if isinstance(model, str) else str(_mapping(model)["id"])
        provider = model_provider(model_id)
        result["model"] = {"provider": provider, "id": model_id}
        # A record's model object carries its provider; Claude's model config never does,
        # and an OpenAI or Gemini model has no Claude config to keep.
        if not isinstance(model, str) and provider == DEFAULT_BACKEND:
            config = {k: v for k, v in _mapping(model).items() if k != "provider"}
            extensions[MODEL_CONFIG_NAMESPACE] = {
                "namespace": MODEL_CONFIG_NAMESPACE,
                "version": 1,
                "value": {"model": config},
            }
    if "tools" in result and result["tools"] is not None:
        extensions[AGENT_TOOLS_NAMESPACE] = {
            "namespace": AGENT_TOOLS_NAMESPACE,
            "version": 1,
            "value": {"tools": result.pop("tools")},
        }
    if "multiagent" in result:
        value = result.pop("multiagent")
        extensions[MULTIAGENT_NAMESPACE] = {
            "namespace": MULTIAGENT_NAMESPACE,
            "version": 1,
            "value": value if value is not None else {"clear": True},
        }
    if "mcp_servers" in result and result["mcp_servers"] is not None:
        result["mcp_servers"] = [
            {"name": _mapping(s)["name"], "url": _mapping(s)["url"]}
            for s in _list(result["mcp_servers"])
        ]
    if "skills" in result and result["skills"] is not None:
        result["skills"] = [
            {
                "id": _mapping(s)["skill_id"],
                "source": _mapping(s)["type"],
                **({"version": _mapping(s)["version"]} if "version" in _mapping(s) else {}),
            }
            for s in _list(result["skills"])
        ]
    if extensions:
        result["extensions"] = extensions
    return result


def agent_spec(payload: Mapping[str, object]) -> AgentSpec:
    values = _agent_values(payload)
    extensions = list(_mapping(values.pop("extensions", {})).values())
    nulls = [
        name
        for name in ("description", "system", "tools", "mcp_servers", "skills", "metadata")
        if name in payload and payload[name] is None
    ]
    if nulls:
        extensions.append(
            {"namespace": AGENT_CREATE_NULLS_NAMESPACE, "version": 1, "value": {"fields": nulls}}
        )
    if extensions:
        values["extensions"] = tuple(extensions)
    return AgentSpec.model_validate(values)


def source_agent_record(item: BetaManagedAgentsAgent, scope: Scope) -> Agent | None:
    """Retain the driver's complete source record without another native read."""
    try:
        record = agent_record(item, "", scope)
    except (AttributeError, TypeError, ValueError):
        # Preview reads tolerate partial SDK replies; execution needs the full record.
        return None
    if not item.id.startswith("dm_agent_"):
        return record
    # A Daimon record's projection is Managed Agents shaped; its facts carry the provider.
    carried = (item.model.model_extra or {}).get("provider")
    provider: Provider = carried if carried in DAIMON_RECORD_PROVIDERS else DEFAULT_BACKEND
    # The carried field is routing, not a model option the provider receives.
    options = {k: v for k, v in record.spec.model.options.items() if k != "provider"}
    model = record.spec.model.model_copy(update={"provider": provider, "options": options})
    return record.model_copy(
        update={
            "ref": record.ref.model_copy(update={"provider": provider}),
            "spec": record.spec.model_copy(update={"model": model}),
        }
    )


def source_environment_record(item: BetaEnvironment, scope: Scope) -> Environment:
    """Project an already-authorized native environment without I/O."""
    record = environment_record(item, "", scope)
    native = record.spec.native_config
    if native is None:
        return record
    try:
        network, packages = EnvironmentConfig.model_validate(dict(native.value)).intent()
    except ValueError:
        return record
    return record.model_copy(
        update={
            "spec": EnvironmentSpec.model_validate(
                {
                    **record.spec.model_dump(mode="json"),
                    "native_config": None,
                    "network": network,
                    "packages": packages,
                    "sources": (),
                }
            )
        }
    )


def agent_patch(payload: Mapping[str, object]) -> AgentPatch:
    return AgentPatch.model_validate(_agent_values(payload))


def record_patch(payload: Mapping[str, object], held: AgentSpec) -> AgentPatch:
    """`payload` as an agent Daimon keeps itself holds it: its tools one by one, and what some of
    a server's tools may do beside the server. `held` is the agent as it is. A server the payload
    leaves at its address keeps the name of its key and its rules, which the payload cannot say."""
    patch = agent_patch({name: value for name, value in payload.items() if name != "tools"})
    before = {(server.name, server.url): server for server in held.mcp_servers or ()}
    named = held.mcp_servers if patch.mcp_servers is None else patch.mcp_servers
    servers = {s.name: before.get((s.name, s.url), s) for s in named or ()}
    changes: dict[str, object] = {}
    if payload.get("tools") is not None:
        given = [_mapping(tool) for tool in _list(payload["tools"])]
        changes["tools"] = _record_tools(given, held, servers)
    if servers or patch.mcp_servers is not None:
        changes["mcp_servers"] = tuple(servers.values())
    return patch.model_copy(update=changes)


def _record_tools(
    given: Sequence[Mapping[str, object]], held: AgentSpec, servers: dict[str, MCPConnection]
) -> tuple[ToolSpec, ...] | None:
    """The tools as a record holds them, with the rules of each of `servers` put on it. None
    where the host goes on supplying its own."""
    builtin: dict[str, str] = {}
    tools: list[ToolSpec] = []
    default = dict.fromkeys(sorted(TOOLSET_NAMES), "auto")
    for tool in given:
        if tool["type"] == "mcp_toolset":
            continue
        if tool["type"] == "custom":
            fields = {name: tool.get(name) for name in ("name", "description", "input_schema")}
            tools.append(ToolSpec.model_validate({"kind": "custom", **fields}))
            continue
        rule, own = _rules_of(tool, "auto")
        builtin |= dict.fromkeys(default, rule) | own
    supplied = held.tools is None and not tools and builtin in ({}, default)
    toolsets: list[ToolSpec] = []
    for tool in given:
        name = str(tool.get("mcp_server_name"))
        if tool["type"] != "mcp_toolset" or (server := servers.get(name)) is None:
            continue
        rule, own = _rules_of(tool, "ask")
        # A list the host supplies names no server, so what this one had said is not in `given`.
        kept = server_rules(server, "auto")[1] if held.tools is None else {}
        # The toolset below says "auto" or "ask" of the whole server, where there is one.
        whole = {"*": rule} if rule == "deny" or (supplied and rule == "ask") else {}
        servers[name] = server.model_copy(update={"tool_policy": kept | own | whole})
        permission = "auto" if rule == "auto" else "ask"
        toolsets.append(ToolSpec(name=name, kind="mcp_toolset", permission=permission))
    if supplied and (held.model.provider == LOOP.provider or not toolsets):
        return None
    if supplied:  # a list of its own takes the place of the host's, so it says the same
        builtin = default
        if DAIMON_SERVER_NAME in servers.keys() - {tool.name for tool in toolsets}:
            toolsets.insert(0, ToolSpec(name=DAIMON_SERVER_NAME, kind="mcp_toolset"))
    # Tools the payload has no word for stay as they are.
    other = [t for t in held.tools or () if t.kind == "builtin" and t.name not in TOOLSET_NAMES]
    listed = [
        ToolSpec.model_validate({"name": name, "kind": "builtin", "permission": rule})
        for name, rule in builtin.items()
        if rule != "deny"
    ]
    return (*listed, *other, *tools, *toolsets)


def _rules_of(toolset: Mapping[str, object], unsaid: str) -> tuple[str, dict[str, str]]:
    """What a toolset lets run ("auto", "ask" or "deny"): all of it, and each tool it names.
    `unsaid` is for a tool that is on with no word on whether it asks."""

    def rule(config: object, otherwise: str) -> str:
        values = _mapping(config or {})
        policy = _mapping(values.get("permission_policy") or {}).get("type")
        if values.get("enabled") is False:
            return "deny"
        if policy is not None:
            return "auto" if policy == "always_allow" else "ask"
        return unsaid if values.get("enabled") and otherwise == "deny" else otherwise

    whole = rule(toolset.get("default_config"), unsaid)
    configs = [_mapping(config) for config in _list(toolset.get("configs") or ())]
    return whole, {str(config["name"]): rule(config, whole) for config in configs}


def _environment_values(payload: Mapping[str, object]) -> dict[str, object]:
    result = dict(payload)
    if "config" in result:
        config = result.pop("config")
        result["native_config"] = {
            "namespace": ENVIRONMENT_CONFIG_NAMESPACE,
            "version": 1,
            "value": {"config": config},
        }
    return result


def environment_spec(payload: Mapping[str, object]) -> EnvironmentSpec:
    values = _environment_values(payload)
    if "description" in payload and payload["description"] is None:
        native = _mapping(values.get("native_config", {}))
        native_values = dict(_mapping(native.get("value", {})))
        native_values["create_nulls"] = ["description"]
        values["native_config"] = {
            "namespace": ENVIRONMENT_CONFIG_NAMESPACE,
            "version": 1,
            "value": native_values,
        }
    return EnvironmentSpec.model_validate(values)


def environment_patch(payload: Mapping[str, object]) -> EnvironmentPatch:
    return EnvironmentPatch.model_validate(_environment_values(payload))


def sdk_agent(record: Agent) -> BetaManagedAgentsAgent:
    if record.native is not None:
        return BetaManagedAgentsAgent.model_construct(_fields_set=None, **_mapping(record.native))
    spec = record.spec
    from mux.drivers.anthropic import agent_payload

    payload = agent_payload(spec)
    if isinstance(payload["model"], str):
        payload["model"] = {"id": payload["model"]}
    payload.update(
        {
            "id": record.ref.id,
            "version": record.revision.local,
            "type": "agent",
            "created_at": record.created_at,
            "updated_at": record.updated_at,
            "archived_at": record.archived_at,
        }
    )
    return BetaManagedAgentsAgent.model_validate(payload)


def sdk_environment(record: Environment) -> BetaEnvironment:
    if record.native is not None:
        return BetaEnvironment.model_construct(_fields_set=None, **_mapping(record.native))
    from mux.drivers.anthropic import environment_payload

    payload = environment_payload(record.spec)
    if record.spec.packages is not None:
        config = dict(cast(Mapping[str, object], payload["config"]))
        networking = cast(dict[str, object] | None, config.get("networking"))
        if isinstance(networking, dict) and networking.get("type") == "limited":
            networking.update(allow_mcp_servers=False, allow_package_managers=False)
        config["packages"] = {
            "apt": list(record.spec.packages.get("system", ())),
            "pip": list(record.spec.packages.get("python", ())),
            "npm": list(record.spec.packages.get("npm", ())),
            "cargo": [],
            "gem": [],
            "go": [],
        }
        payload["config"] = config
    payload.update(
        id=record.ref.id,
        type="environment",
        **record.model_dump(mode="json", include={"created_at", "updated_at", "archived_at"}),
    )
    # Native responses can carry a null description despite the SDK's str annotation.
    # Validate every other field strictly, then restore that exact response metadata.
    null_description = record.spec.description is None
    if null_description:
        payload["description"] = ""
    environment = BetaEnvironment.model_validate(payload)
    return environment.model_copy(update={"description": None}) if null_description else environment


async def list_agents(
    client: AsyncAnthropic | None,
    *,
    include_archived: bool = False,
    scope: Scope,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> AsyncIterator[BetaManagedAgentsAgent]:
    backend = managed_agents(client, records=records, scope=scope)
    port = backend.extension(ResourceWalk, namespace=RESOURCE_WALK_NAMESPACE, version=1)
    async for record in legacy_iter(
        port.agents(scope, filters=AgentFilter(include_archived=include_archived))
    ):
        yield sdk_agent(record)


async def list_environments(
    client: AsyncAnthropic | None,
    *,
    include_archived: bool = False,
    scope: Scope,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> AsyncIterator[BetaEnvironment]:
    backend = managed_agents(client, records=records, scope=scope)
    port = backend.extension(ResourceWalk, namespace=RESOURCE_WALK_NAMESPACE, version=1)
    async for record in legacy_iter(
        port.environments(scope, filters=EnvironmentFilter(include_archived=include_archived))
    ):
        yield sdk_environment(record)


async def retrieve_agent(
    client: AsyncAnthropic | None,
    agent_id: str,
    *,
    scope: Scope,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaManagedAgentsAgent:
    backend = managed_agents(
        client, records=records, scope=scope, resources=frozenset({("agent", agent_id)})
    )
    return sdk_agent(
        await legacy_call(
            backend.agents.retrieve(scope, resource_ref(backend, "agent", agent_id, scope=scope))
        )
    )


async def retrieve_agent_version(
    client: AsyncAnthropic | None,
    agent_id: str,
    version: int,
    *,
    scope: Scope,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaManagedAgentsAgent:
    """One stored version of an agent, such as the one a session started on."""
    backend = managed_agents(
        client, records=records, scope=scope, resources=frozenset({("agent", agent_id)})
    )
    port = backend.extension(AgentVersions, namespace=AGENT_VERSIONS_NAMESPACE, version=1)
    record = await legacy_call(
        port.retrieve_version(scope, resource_ref(backend, "agent", agent_id, scope=scope), version)
    )
    return BetaManagedAgentsAgent.model_validate(record.native)


async def create_agent(
    client: AsyncAnthropic | None,
    payload: Mapping[str, object] | AgentSpec,
    *,
    scope: Scope,
    key: str | None = None,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaManagedAgentsAgent:
    backend = managed_agents(client, records=records, scope=scope)
    return sdk_agent(
        await legacy_call(
            backend.agents.create(
                scope,
                payload if isinstance(payload, AgentSpec) else agent_spec(payload),
                key=key if key is not None else str(uuid4()),
            )
        )
    )


async def create_owned_agent(
    client: AsyncAnthropic | None,
    spec: AgentSpec,
    *,
    scope: Scope,
    records: async_sessionmaker[AsyncSession],
    key: str | None = None,
) -> BetaManagedAgentsAgent:
    """Create a Daimon-owned agent record; it never reaches Managed Agents."""
    backend = managed_agents(client, records=records, scope=scope)
    created = await backend.routed_agents.create_owned(
        scope, spec, key=key if key is not None else str(uuid4())
    )
    return sdk_agent(created)


async def create_owned_environment(
    client: AsyncAnthropic | None,
    spec: EnvironmentSpec,
    *,
    scope: Scope,
    records: async_sessionmaker[AsyncSession],
    key: str | None = None,
) -> BetaEnvironment:
    """Create a Daimon-owned environment record; it never reaches Managed Agents."""
    backend = managed_agents(client, records=records, scope=scope)
    created = await backend.routed_environments.create_owned(
        scope, spec, key=key if key is not None else str(uuid4())
    )
    return BetaEnvironment.model_validate(created.native)


async def update_agent(
    client: AsyncAnthropic | None,
    agent_id: str,
    *,
    version: int,
    payload: Mapping[str, object],
    scope: Scope,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaManagedAgentsAgent:
    backend = managed_agents(
        client, records=records, scope=scope, resources=frozenset({("agent", agent_id)})
    )
    ref = resource_ref(backend, "agent", agent_id, scope=scope)
    if agent_id.startswith(DAIMON_ID_PREFIXES):
        held = await legacy_call(backend.agents.retrieve(scope, ref))
        patch = record_patch(payload, held.spec)
    else:
        patch = agent_patch(payload)
    return sdk_agent(
        await legacy_call(
            backend.agents.update(
                scope,
                ref,
                patch,
                expected=Revision(local=version, native=str(version)),
                key=str(uuid4()),
            )
        )
    )


async def update_agent_ignored(
    client: AsyncAnthropic,
    agent_id: str,
    *,
    version: int,
    payload: Mapping[str, object],
    scope: Scope,
) -> None:
    """Preserve SDK leniency when the old mutation caller ignored its reply."""
    await legacy_call(
        native_update_agent_ignored(
            client,
            scope,
            agent_id,
            agent_patch(payload),
            expected=Revision(local=version, native=str(version)),
            authorization=ResourceAuthorization(scope, frozenset({("agent", agent_id)})),
        )
    )


async def archive_agent[T](
    client: AsyncAnthropic | None,
    agent_id: str,
    *,
    scope: Scope,
    deleting_tenant: bool = False,
    wait_for_names: bool = True,
    created_name: str | None = None,
    reference_name: str | None = None,
    key: str | None = None,
    dry_run: bool = False,
    validate: Callable[[AsyncSession, BetaManagedAgentsAgent], Awaitable[None]] | None = None,
    around: Callable[[AsyncSession, BetaManagedAgentsAgent], AbstractAsyncContextManager[T]]
    | None = None,
    discard_native: Callable[[async_sessionmaker[AsyncSession] | None, str], Awaitable[None]]
    | None = None,
) -> T | None:
    """Own the archive locks; commit retirement before returning to the caller."""
    from daimon.core.agent_ownership import lock_agent_names
    from daimon.core.agent_space_references import (
        archive_routing_names,
        require_agent_unclaimed_by_spaces,
    )
    from daimon.core.db import archive_database
    from daimon.core.defaults.ma_index import list_agents_by_tenant
    from daimon.core.defaults.metadata import MA_METADATA_KEY_TENANT
    from daimon.core.errors import AgentArchiveChanged, UserFacingError
    from daimon.core.stores.access_policy import (
        AccessPolicyUnreadable,
        lock_policy_writes_exclusive_retrying,
    )
    from mux.errors import ProviderError
    from pydantic import ValidationError

    local = agent_id.startswith(DAIMON_ID_PREFIXES)

    async def commit(factory: async_sessionmaker[AsyncSession] | None) -> None:
        if discard_native is not None:
            await discard_native(factory, agent_id)
            return
        backend = managed_agents(
            None if local else client,
            records=factory,
            scope=scope,
            resources=frozenset({("agent", agent_id)}),
        )
        await legacy_call(
            backend.agents.archive(
                scope,
                resource_ref(backend, "agent", agent_id, scope=scope),
                key=key or str(uuid4()),
            )
        )

    if deleting_tenant:
        if scope.authorization_id != "tenant-retirement" and scope.platform_reason != (
            "sentinel cleanup: explicit destructive opt-in, enumerates all tenants"
        ):
            raise UserFacingError(
                "You need permission to remove the whole team to archive this agent."
            )
        await commit(None)
        return None

    platform_agent = None
    if scope.is_platform:
        platform_agent = await retrieve_agent(client, agent_id, scope=scope, records=None)
        tenant = platform_agent.metadata.get(MA_METADATA_KEY_TENANT)
        if tenant is None:
            if not dry_run:
                await commit(None)
            return None
        tenant_id = UUID(tenant)
    else:
        tenant_id = UUID(scope.tenant_id)

    async def find(
        factory: async_sessionmaker[AsyncSession],
    ) -> BetaManagedAgentsAgent | None:
        if local:
            try:
                found = await retrieve_agent(None, agent_id, scope=scope, records=factory)
            except ProviderError as exc:
                if exc.category == "not_found":
                    return None
                raise
            return found if found.archived_at is None else None
        return next(
            (
                item
                for item in await list_agents_by_tenant(client, tenant_id=tenant_id, records=None)
                if item.id == agent_id
            ),
            None,
        )

    try:
        async with archive_database() as factory, factory.begin() as tx:
            snapshot = platform_agent or await find(factory)
            if snapshot is None and created_name is None:
                if around is not None:
                    raise AgentArchiveChanged()
                return None
            # A just-created id might not be in the provider's listing yet.
            names = (
                archive_routing_names(snapshot) if snapshot is not None else (created_name or "",)
            )
            locked_names = names if reference_name is None else (*names, reference_name)
            await lock_agent_names(tx, tenant_id=tenant_id, names=locked_names, wait=wait_for_names)
            await lock_policy_writes_exclusive_retrying(tx, tenant_id=tenant_id)

            async def check() -> BetaManagedAgentsAgent | None:
                live = await find(factory)
                if live is None and created_name is None:
                    raise AgentArchiveChanged()
                if live is not None and not set(archive_routing_names(live)).issubset(names):
                    raise AgentArchiveChanged()
                if live is not None and validate is not None:
                    await validate(tx, live)
                await require_agent_unclaimed_by_spaces(
                    tx, tenant_id=tenant_id, agent=live, created_name=created_name
                )
                return live

            live = await check()
            if dry_run:
                return None
            if around is None or live is None:
                await commit(factory)
                return None
            async with around(tx, live) as result:
                await check()
                # For a local agent, this is a separate commit. The policy and
                # name locks stay held, even if returning its receipt fails.
                await commit(factory)
            return result
    except ValidationError as exc:
        raise AccessPolicyUnreadable(tenant_id=tenant_id) from exc


async def archive_environment(
    client: AsyncAnthropic | None,
    environment_id: str,
    *,
    scope: Scope,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> None:
    backend = managed_agents(
        client, records=records, scope=scope, resources=frozenset({("environment", environment_id)})
    )
    await legacy_call(
        backend.environments.archive(
            scope,
            resource_ref(backend, "environment", environment_id, scope=scope),
            key=str(uuid4()),
        )
    )


async def delete_environment(client: AsyncAnthropic, environment_id: str, *, scope: Scope) -> None:
    backend = managed_agents(
        client, scope=scope, resources=frozenset({("environment", environment_id)})
    )
    await legacy_call(
        backend.environments.delete(
            scope,
            resource_ref(backend, "environment", environment_id, scope=scope),
            key=str(uuid4()),
        )
    )


async def create_environment(
    client: AsyncAnthropic | None,
    payload: Mapping[str, object],
    *,
    scope: Scope,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaEnvironment:
    backend = managed_agents(client, records=records, scope=scope)
    return sdk_environment(
        await legacy_call(
            backend.environments.create(scope, environment_spec(payload), key=str(uuid4()))
        )
    )


async def update_environment(
    client: AsyncAnthropic | None,
    environment_id: str,
    payload: Mapping[str, object],
    *,
    scope: Scope,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaEnvironment:
    backend = managed_agents(
        client, records=records, scope=scope, resources=frozenset({("environment", environment_id)})
    )
    return sdk_environment(
        await legacy_call(
            backend.environments.update(
                scope,
                resource_ref(backend, "environment", environment_id, scope=scope),
                environment_patch(payload),
                expected=Revision(local=0),
                key=str(uuid4()),
            )
        )
    )


def sdk_skill(record: Skill) -> SkillListResponse:
    if record.native is not None:
        return SkillListResponse.model_construct(_fields_set=None, **_mapping(record.native))
    return SkillListResponse.model_validate(
        {
            "id": record.id,
            "display_title": record.display_title,
            "source": record.source,
            "latest_version": record.latest_version.version if record.latest_version else None,
            "created_at": record.created_at,
            "updated_at": record.updated_at,
            "type": "skill",
        }
    )


def sdk_skill_version(record: SkillVersion) -> VersionListResponse:
    if record.native is not None:
        return VersionListResponse.model_construct(_fields_set=None, **_mapping(record.native))
    return VersionListResponse.model_validate(
        {
            "id": record.ref.id,
            "skill_id": record.ref.id,
            "version": record.version,
            "name": record.name,
            "description": record.description,
            "directory": record.name,
            "created_at": record.created_at,
            "type": "skill_version",
        }
    )


async def collect_skills(
    client: AsyncAnthropic, *, limit: int, scope: Scope
) -> tuple[list[SkillListResponse], bool]:
    backend = managed_agents(client, scope=scope)
    port = backend.extension(ResourceWalk, namespace=RESOURCE_WALK_NAMESPACE, version=1)
    rows: list[SkillListResponse] = []
    truncated = False
    async for page in legacy_iter(port.skill_pages(scope, limit=limit)):
        rows.extend(sdk_skill(record) for record in page.data)
        truncated = truncated or (len(page.data) >= limit and not page.has_more)
    return rows, truncated


async def create_skill(
    client: AsyncAnthropic,
    *,
    display_title: str,
    data: bytes,
    filename: str = "SKILL.zip",
    media_type: str = "application/zip",
    scope: Scope,
) -> SkillCreateResponse:
    backend = managed_agents(client, scope=scope)
    record = await legacy_call(
        backend.skills.create(
            scope,
            SkillUpload(
                display_title=display_title,
                files=(SkillUploadFile(path=filename, content=data, media_type=media_type),),
            ),
            key=str(uuid4()),
        )
    )
    return SkillCreateResponse.model_construct(
        **sdk_skill(record).model_dump(mode="json", exclude_unset=True)
    )


async def publish_skill_version(
    client: AsyncAnthropic,
    skill_id: str,
    *,
    data: bytes,
    filename: str = "SKILL.zip",
    media_type: str = "application/zip",
    scope: Scope,
) -> VersionCreateResponse:
    backend = managed_agents(client, scope=scope, resources=frozenset({("skill", skill_id)}))
    record = await legacy_call(
        backend.skills.publish_version(
            scope,
            skill_id,
            SkillUpload(
                files=(SkillUploadFile(path=filename, content=data, media_type=media_type),)
            ),
            key=str(uuid4()),
        )
    )
    LATEST_VERSIONS.forget(skill_id)
    return VersionCreateResponse.model_construct(
        **sdk_skill_version(record).model_dump(mode="json", exclude_unset=True)
    )


async def list_skill_versions(
    client: AsyncAnthropic, skill_id: str, *, limit: int | None = None, scope: Scope
) -> AsyncGenerator[VersionListResponse, None]:
    backend = managed_agents(client, scope=scope, resources=frozenset({("skill", skill_id)}))
    port = backend.extension(ResourceWalk, namespace=RESOURCE_WALK_NAMESPACE, version=1)
    async for record in legacy_iter(port.skill_versions(scope, skill_id, limit=limit)):
        yield sdk_skill_version(record)


async def download_skill_version(
    client: AsyncAnthropic, skill_id: str, version: str, *, scope: Scope
) -> bytes:
    backend = managed_agents(client, scope=scope, resources=frozenset({("skill", skill_id)}))
    port = backend.extension(SkillVersions, namespace=SKILLS_VERSIONS_NAMESPACE, version=1)
    return b"".join(
        [
            chunk
            async for chunk in legacy_iter(
                port.download(scope, SkillRef(id=skill_id, source="custom", version=version))
            )
        ]
    )


async def list_native_skill_versions(
    client: AsyncAnthropic, skill_id: str, *, scope: Scope
) -> AsyncIterator[VersionListResponse]:
    from mux.drivers.anthropic import NativeSkillVersions

    backend = managed_agents(client, scope=scope, resources=frozenset({("skill", skill_id)}))
    port = backend.extension(NativeSkillVersions, namespace=SKILLS_VERSIONS_NAMESPACE, version=1)
    async for row in legacy_iter(port.walk_native(scope, skill_id)):
        yield VersionListResponse.model_construct(_fields_set=None, **row)


async def download_skill_version_id(
    client: AsyncAnthropic, skill_id: str, version_id: str, *, scope: Scope
) -> bytes:
    from mux.drivers.anthropic import NativeSkillVersions

    backend = managed_agents(client, scope=scope, resources=frozenset({("skill", skill_id)}))
    port = backend.extension(NativeSkillVersions, namespace=SKILLS_VERSIONS_NAMESPACE, version=1)
    return b"".join(
        [chunk async for chunk in legacy_iter(port.download_by_id(scope, skill_id, version_id))]
    )


async def delete_skill_version(
    client: AsyncAnthropic, skill_id: str, version: str, *, scope: Scope
) -> None:
    backend = managed_agents(client, scope=scope, resources=frozenset({("skill", skill_id)}))
    port = backend.extension(SkillVersions, namespace=SKILLS_VERSIONS_NAMESPACE, version=1)
    await legacy_call(
        port.delete_version(
            scope,
            SkillRef(id=skill_id, source="custom", version=version),
            key=str(uuid4()),
        )
    )
    LATEST_VERSIONS.forget(skill_id)


async def delete_skill(client: AsyncAnthropic, skill_id: str, *, scope: Scope) -> None:
    backend = managed_agents(client, scope=scope, resources=frozenset({("skill", skill_id)}))
    await legacy_call(backend.skills.delete(scope, skill_id, key=str(uuid4())))
    LATEST_VERSIONS.forget(skill_id)


# PR3 host edge; append after existing skill helpers.


def _credential_refs(payload: Mapping[str, object]) -> tuple[dict[str, object], dict[str, str]]:
    """The host retains material; only opaque references enter driver DTOs."""
    secrets: dict[str, str] = {}
    secret_names = {"token", "access_token", "refresh_token", "client_secret", "secret_value"}

    def replace(node: object) -> object:
        if not isinstance(node, Mapping):
            return node
        result: dict[str, object] = {}
        for name, value in _mapping(cast(Mapping[str, object], node)).items():
            if name in secret_names:
                if value is None:
                    result[name + "_ref"] = None
                else:
                    if not isinstance(value, str):
                        raise TypeError("credential material must be text")
                    reference = str(uuid4())
                    secrets[reference] = value
                    result[name + "_ref"] = reference
            else:
                result[name] = replace(value)
        return result

    result = dict(payload)
    if "auth" in result:
        result["auth"] = replace(result["auth"])
    return result, secrets


def _vault_port(
    client: AsyncAnthropic,
    *,
    scope: Scope,
    vault_id: str | None = None,
    secrets: Mapping[str, str] | None = None,
) -> tuple[AnthropicManagedAgents, NativeVaults]:
    from mux.drivers.anthropic import Vaults

    backend = managed_agents(
        client,
        scope=scope,
        resources=frozenset({("vault", vault_id)}) if vault_id is not None else frozenset(),
        secrets=(lambda _scope, reference: secrets[reference]) if secrets is not None else None,
    )
    return backend, backend.extension(Vaults, namespace=VAULTS_NAMESPACE, version=1)


async def list_vaults(
    client: AsyncAnthropic, *, scope: Scope, include_archived: bool = False
) -> AsyncIterator[BetaManagedAgentsVault]:
    from anthropic.types.beta import BetaManagedAgentsVault

    _backend, port = _vault_port(client, scope=scope)
    async for record in legacy_iter(port.walk(scope, include_archived=include_archived)):
        yield BetaManagedAgentsVault.model_construct(_fields_set=None, **_mapping(record.native))


async def retrieve_vault(
    client: AsyncAnthropic, vault_id: str, *, scope: Scope
) -> BetaManagedAgentsVault:
    from anthropic.types.beta import BetaManagedAgentsVault

    backend, port = _vault_port(client, scope=scope, vault_id=vault_id)
    record = await legacy_call(
        port.retrieve(scope, resource_ref(backend, "vault", vault_id, scope=scope))
    )
    return BetaManagedAgentsVault.model_construct(_fields_set=None, **_mapping(record.native))


async def create_vault(
    client: AsyncAnthropic, display_name: str, *, scope: Scope
) -> BetaManagedAgentsVault:
    from anthropic.types.beta import BetaManagedAgentsVault

    _backend, port = _vault_port(client, scope=scope)
    record = await legacy_call(port.create(scope, display_name, key=str(uuid4())))
    return BetaManagedAgentsVault.model_construct(_fields_set=None, **_mapping(record.native))


async def archive_vault(client: AsyncAnthropic, vault_id: str, *, scope: Scope) -> None:
    backend, port = _vault_port(client, scope=scope, vault_id=vault_id)
    await legacy_call(
        port.archive(scope, resource_ref(backend, "vault", vault_id, scope=scope), key=str(uuid4()))
    )


async def delete_vault(client: AsyncAnthropic, vault_id: str, *, scope: Scope) -> None:
    backend, port = _vault_port(client, scope=scope, vault_id=vault_id)
    await legacy_call(
        port.delete(scope, resource_ref(backend, "vault", vault_id, scope=scope), key=str(uuid4()))
    )


async def list_credentials(
    client: AsyncAnthropic, vault_id: str, *, scope: Scope, require_complete: bool = False
) -> AsyncIterator[BetaManagedAgentsCredential]:
    from anthropic.types.beta.vaults.beta_managed_agents_credential import (
        BetaManagedAgentsCredential,
    )

    backend, port = _vault_port(client, scope=scope, vault_id=vault_id)
    async for record in legacy_iter(
        port.credential_walk(
            scope,
            resource_ref(backend, "vault", vault_id, scope=scope),
            require_complete=require_complete,
        )
    ):
        yield BetaManagedAgentsCredential.model_construct(
            _fields_set=None, **_mapping(record.native)
        )


async def create_credential(
    client: AsyncAnthropic, vault_id: str, payload: Mapping[str, object], *, scope: Scope
) -> BetaManagedAgentsCredential:
    from anthropic.types.beta.vaults.beta_managed_agents_credential import (
        BetaManagedAgentsCredential,
    )
    from mux.drivers.anthropic import CredentialCreate

    refs, secrets = _credential_refs(payload)
    try:
        backend, port = _vault_port(client, scope=scope, vault_id=vault_id, secrets=secrets)
        record = await legacy_call(
            port.create_credential(
                scope,
                resource_ref(backend, "vault", vault_id, scope=scope),
                CredentialCreate.model_validate(refs),
                key=str(uuid4()),
            )
        )
        return BetaManagedAgentsCredential.model_construct(
            _fields_set=None, **_mapping(record.native)
        )
    finally:
        secrets.clear()


async def store_credential(
    client: AsyncAnthropic, vault_id: str, payload: Mapping[str, object], *, scope: Scope
) -> None:
    """Keep the original write paths that discarded the SDK create response."""
    from mux.drivers.anthropic import CredentialCreate

    refs, secrets = _credential_refs(payload)
    try:
        backend, port = _vault_port(client, scope=scope, vault_id=vault_id, secrets=secrets)
        await legacy_call(
            port.store_credential(
                scope,
                resource_ref(backend, "vault", vault_id, scope=scope),
                CredentialCreate.model_validate(refs),
                key=str(uuid4()),
            )
        )
    finally:
        secrets.clear()


async def update_credential(
    client: AsyncAnthropic,
    vault_id: str,
    credential_id: str,
    payload: Mapping[str, object],
    *,
    scope: Scope,
) -> BetaManagedAgentsCredential:
    from anthropic.types.beta.vaults.beta_managed_agents_credential import (
        BetaManagedAgentsCredential,
    )
    from mux.drivers.anthropic import CredentialUpdate

    refs, secrets = _credential_refs(payload)
    try:
        backend, port = _vault_port(client, scope=scope, vault_id=vault_id, secrets=secrets)
        record = await legacy_call(
            port.update_credential(
                scope,
                resource_ref(backend, "vault", vault_id, scope=scope),
                credential_id,
                CredentialUpdate.model_validate(refs),
                key=str(uuid4()),
            )
        )
        return BetaManagedAgentsCredential.model_construct(
            _fields_set=None, **_mapping(record.native)
        )
    finally:
        secrets.clear()


async def delete_credential(
    client: AsyncAnthropic, vault_id: str, credential_id: str, *, scope: Scope
) -> None:
    backend, port = _vault_port(client, scope=scope, vault_id=vault_id)
    await legacy_call(
        port.remove(
            scope,
            resource_ref(backend, "vault", vault_id, scope=scope),
            credential_id,
            key=str(uuid4()),
        )
    )


async def upload_credential_file(
    client: AsyncAnthropic,
    content: bytes,
    *,
    filename: str,
    media_type: str,
    secret_values: list[str],
    scope: Scope,
) -> FileMetadata:
    # The host owns material; the closed driver spec holds only opaque refs.
    content_ref = str(uuid4())
    secrets = {content_ref: content.decode("utf-8")}
    value_refs: list[str] = []
    for value in secret_values:
        reference = str(uuid4())
        value_refs.append(reference)
        secrets[reference] = value
    try:
        backend = managed_agents(
            client, scope=scope, secrets=lambda _scope, reference: secrets[reference]
        )
        port = backend.extension(NativeArtifacts, namespace=ARTIFACTS_NAMESPACE, version=1)
        config = CredentialFileUpload(
            filename=filename,
            media_type=media_type,
            content_ref=content_ref,
            secret_refs=tuple(value_refs),
        )
        record = await legacy_call(port.upload_credential_file(scope, config, key=str(uuid4())))
        return FileMetadata.model_construct(_fields_set=None, **_mapping(record.native))
    finally:
        secrets.clear()


async def rotate_session_repo_token(
    client: AsyncAnthropic, session_id: str, resource_id: str, token: str, *, scope: Scope
) -> None:
    reference = str(uuid4())
    secrets = {reference: token}
    try:
        backend = managed_agents(
            client,
            scope=scope,
            resources=frozenset({("session", session_id)}),
            secrets=lambda _scope, ref: secrets[ref],
        )
        await legacy_call(
            backend.session_admin.rotate_repo_token(
                scope,
                resource_ref(backend, "session", session_id, scope=scope),
                resource_id,
                reference,
                key=str(uuid4()),
            )
        )
    finally:
        secrets.clear()


async def archive_session(client: AsyncAnthropic, session_id: str, *, scope: Scope) -> None:
    backend = managed_agents(client, scope=scope, resources=frozenset({("session", session_id)}))
    await legacy_call(
        backend.session_admin.archive(
            scope, resource_ref(backend, "session", session_id, scope=scope), key=str(uuid4())
        )
    )


def _memory_port(
    client: AsyncAnthropic | None,
    records: async_sessionmaker[AsyncSession] | None,
    store_id: str | None,
    *,
    scope: Scope,
) -> tuple[AnthropicManagedAgents, NativeMemoryStores]:
    # Memory stays Managed Agents: the routed backend refuses it on a keyless install.
    backend = managed_agents(
        client,
        records=records,
        scope=scope,
        resources=frozenset({("memory_store", store_id)}) if store_id is not None else frozenset(),
    )
    return backend, backend.extension(
        NativeMemoryStores, namespace=MEMORY_STORES_NAMESPACE, version=1
    )


async def create_memory_store(
    client: AsyncAnthropic | None,
    payload: Mapping[str, object],
    *,
    scope: Scope,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaManagedAgentsMemoryStore:
    _backend, port = _memory_port(client, records, None, scope=scope)
    record = await legacy_call(
        port.create_native(scope, StoreCreate.model_validate(payload), key=str(uuid4()))
    )
    return BetaManagedAgentsMemoryStore.model_construct(_fields_set=None, **_mapping(record.native))


async def retrieve_memory_store(
    client: AsyncAnthropic | None,
    store_id: str,
    *,
    scope: Scope,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaManagedAgentsMemoryStore:
    backend, port = _memory_port(client, records, store_id, scope=scope)
    record = await legacy_call(
        port.retrieve(scope, resource_ref(backend, "memory_store", store_id, scope=scope))
    )
    return BetaManagedAgentsMemoryStore.model_construct(_fields_set=None, **_mapping(record.native))


async def list_memory_entries(
    client: AsyncAnthropic | None,
    store_id: str,
    *,
    path_prefix: str,
    scope: Scope,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> AsyncIterator[BetaManagedAgentsMemoryListItem]:
    backend, port = _memory_port(client, records, store_id, scope=scope)
    async for entry in legacy_iter(
        port.walk_native(
            scope,
            resource_ref(backend, "memory_store", store_id, scope=scope),
            path_prefix=path_prefix,
        )
    ):
        yield cast(
            BetaManagedAgentsMemoryListItem,
            construct_type(type_=BetaManagedAgentsMemoryListItem, value=entry.native),
        )


async def read_memory(
    client: AsyncAnthropic | None,
    store_id: str,
    memory_id: str,
    *,
    scope: Scope,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaManagedAgentsMemory:
    backend, port = _memory_port(client, records, store_id, scope=scope)
    record = await legacy_call(
        port.read_native(
            scope, resource_ref(backend, "memory_store", store_id, scope=scope), memory_id
        )
    )
    return BetaManagedAgentsMemory.model_construct(_fields_set=None, **record.native)


async def delete_memory(
    client: AsyncAnthropic | None,
    store_id: str,
    memory_id: str,
    *,
    expected_content_sha256: str,
    scope: Scope,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> None:
    backend, port = _memory_port(client, records, store_id, scope=scope)
    await legacy_call(
        port.delete_memory(
            scope,
            resource_ref(backend, "memory_store", store_id, scope=scope),
            memory_id,
            expected_content_sha256=expected_content_sha256,
            key=str(uuid4()),
        )
    )


async def create_memory(
    client: AsyncAnthropic | None,
    store_id: str,
    path: str,
    content: str,
    *,
    scope: Scope,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> str:
    """Create one memory and return its id."""
    backend, port = _memory_port(client, records, store_id, scope=scope)
    created = await legacy_call(
        port.write(
            scope,
            resource_ref(backend, "memory_store", store_id, scope=scope),
            path,
            content,
            expected=None,
            key=str(uuid4()),
        )
    )
    return created.id


async def update_memory(
    client: AsyncAnthropic | None,
    store_id: str,
    memory_id: str,
    content: str,
    *,
    expected_content_sha256: str,
    scope: Scope,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> None:
    """Replace one memory's content while it still hashes to the expected value."""
    backend, port = _memory_port(client, records, store_id, scope=scope)
    await legacy_call(
        port.update_memory(
            scope,
            resource_ref(backend, "memory_store", store_id, scope=scope),
            memory_id,
            content,
            expected_content_sha256=expected_content_sha256,
            key=str(uuid4()),
        )
    )


async def delete_memory_store(
    client: AsyncAnthropic | None,
    store_id: str,
    *,
    scope: Scope,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> None:
    backend, port = _memory_port(client, records, store_id, scope=scope)
    await legacy_call(
        port.delete(
            scope, resource_ref(backend, "memory_store", store_id, scope=scope), key=str(uuid4())
        )
    )


async def archive_memory_store(
    client: AsyncAnthropic | None,
    store_id: str,
    *,
    scope: Scope,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> None:
    backend, port = _memory_port(client, records, store_id, scope=scope)
    await legacy_call(
        port.archive(
            scope, resource_ref(backend, "memory_store", store_id, scope=scope), key=str(uuid4())
        )
    )


async def retrieve_environment(
    client: AsyncAnthropic | None,
    environment_id: str,
    *,
    scope: Scope,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaEnvironment:
    backend = managed_agents(
        client, records=records, scope=scope, resources=frozenset({("environment", environment_id)})
    )
    port = backend.extension(EnvironmentReads, namespace=ENVIRONMENT_READS_NAMESPACE, version=1)
    record = await legacy_call(
        port.retrieve_native(
            scope, resource_ref(backend, "environment", environment_id, scope=scope)
        )
    )
    return BetaEnvironment.model_construct(_fields_set=None, **record.native)
