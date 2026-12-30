"""Temporary helpers: what a helper made for one job may use, and what it is told.

It runs as the agent that asked for it, narrowed: a fixed prompt, a sandbox and only the
tools it was handed, never one the asking agent or its person can't use. An agent made
during the asking turn is narrowed too, to what its maker has. The limits narrow the turn's
toolset (`Admission.toolset`), which every provider builds, checks and updates from.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Mapping
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Final, cast
from urllib.parse import urlsplit

from anthropic import AnthropicError
from anthropic.types.beta import BetaManagedAgentsAgent
from anthropic.types.beta.agent_create_params import Tool
from daimon.core.capability_tools import ISOLATED_AGENT_TOOLS
from daimon.core.connector_relay import relay_key
from daimon.core.errors import UserFacingError
from daimon.core.features.model_input import SessionToolset, builtin_enabled
from daimon.core.features.registry import BUILTIN_TOOLS, FEATURES
from daimon.core.features.resolver import ResolvedFeature, extent
from daimon.core.features.snapshot import FeatureSnapshot
from daimon.core.features.tool_gate import CONNECTION_KEYS, GATED_KEYS, connections_open
from daimon.core.finer_drops import kept_environment, sandbox_losses
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_server_url import GITHUB_COPILOT_MCP_URL, same_mcp_url
from daimon.core.memory_store import keeps_daimon_memory
from daimon.core.permissions import agent_permissions
from daimon.core.self_helpers import TURN_BUDGET_USD, is_self_roster
from daimon.core.stores import agent_tool_rules, connections
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.domain import BackendAgent, HelperSetup
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from mux.contracts.config import DEFAULT_BACKEND
from mux.contracts.ids import Provider
from mux.errors import ProviderError
from mux.profiles import backend_profile, get_profile
from mux.profiles.selfhosted import LOOP
from pydantic import JsonValue

if TYPE_CHECKING:
    from anthropic.types.beta import BetaEnvironment
    from daimon.core.turn.admission import Admission, HelperCall
    from daimon.core.turn.deps import TurnDeps
    from mux.contracts.resources import AgentSpec, EnvironmentSpec

TEMPORARY_PROMPT: Final = (
    "You are a temporary helper for another agent, working on one job it gives you. Do exactly "
    "that job. Your reply goes to that agent, not to a person: put the answer first, say what you "
    "checked and what you are unsure of, and leave out greetings. You have a sandbox and a folder "
    "shared with the agent and its other helpers. You cannot see its conversation; if something "
    "you need is missing, say what it is instead of guessing."
)
WEB_TOOLS: Final = ("web_search", "web_fetch")
SANDBOX_TOOLS: Final = frozenset(BUILTIN_TOOLS).difference(WEB_TOOLS)
"""What other providers than Claude and self-hosted run as one tool: any one off cuts all."""
MADE_LEEWAY: Final = timedelta(seconds=5)
"""How far an agent's `created_at`, its provider's clock, may be behind ours. One made in the
turn is a model call younger than its start; one from the message before is older than this."""
OFF_FEATURES: Final[tuple[str, ...]] = (
    "platform_prompt", "platform_skills", "agent_skills", "channel_skills",
    "memory_personal", "memory_shared", "memory_channel", "agent_env_file",
    "repo_memory", "web_awareness", "self_knowledge",
    "mcp_briefing", "context_provider", "origin_fragments",
)  # fmt: skip
"""What a temporary helper goes without, whatever its place says."""

AGENT_LIMITS: Final = tuple(
    key
    for key, spec in FEATURES.items()
    if "agent" in spec.tiers
    and key != "approvals"  # A helper's turn already follows its asker's.
    and (
        spec.effect in ("capability", "guardrail")
        or key in GATED_KEYS
        or key.startswith(("outbound_", "long_jobs_"))
    )
)
"""The features that limit what an agent does with Daimon's tools when set for it alone. Each
lists its strictest value last, or is a number."""

RUN_LIMITS: Final = tuple(
    key
    for key, spec in FEATURES.items()
    if "agent" in spec.tiers and spec.effect == "limit" and key not in AGENT_LIMITS
)
"""The limits on an agent's own runs: how long, how much history, what a model may cost a day.
The day's cap counts the team's spending on that model whoever answers, so an agent made in the
turn can spend there only what its maker still could."""


class HelperRefused(UserFacingError):
    """A helper that can't run as asked, in plain words for the agent that asked."""


COORDINATOR_REFUSED: Final = (
    "it leads other agents on Claude, and they bring tools of their own that can't be taken "
    "away for one job. Ask a copy or a saved agent instead."
)
FIXED_AGENT_REFUSED: Final = (
    "this channel answers with an agent set up at its model provider, and nothing can be taken "
    "away from that agent. Ask a copy or a saved agent instead."
)
MODEL_REFUSED: Final = (
    "the model you named can't run it here. Name another model, or none for your own."
)
SANDBOX_REFUSED: Final = (
    "the model it runs on always comes with a sandbox, and yours is off or cut down. "
    "Make it on another model."
)
NETWORK_REFUSED: Final = (
    "this channel's environment limits the network, and that limit can't hold {where}. "
    "Name another model."
)
WIDENED_REFUSED: Final = (
    "{what} was turned on for it during this message, and you can't use {it} here yourself. "
    "Ask it again once the person sends their next message."
)
UNREAD_REFUSED: Final = (
    "it was changed during this message, and what it had before can't be read. "
    "Ask it again once the person sends their next message."
)
TOOL_REFUSED: Final = (
    "the model it would run on can't use every tool you named here. "
    "Name fewer tools, or another model."
)
SEARCH_REFUSED: Final = (
    "the model it would run on can't search the web here. "
    "Leave out web_search, or name another model."
)


@dataclass(frozen=True)
class HelperMaker:
    """What the asking agent has, for an agent made during its turn (`since`) to share."""

    since: datetime
    server_urls: frozenset[str]
    builtins: frozenset[str]
    daimon_tools: bool
    connections: bool = False
    """Without Daimon's other tools, it still has the ones that use shared connections."""
    run_limits: tuple[ResolvedFeature, ...] = ()
    """`RUN_LIMITS` as they hold for it here."""


@dataclass(frozen=True)
class HelperLimits:
    """What a limited helper keeps. `bare`: a temporary helper, which also takes nothing of
    the agent it runs as but its model and sandbox."""

    servers: frozenset[str]
    builtins: frozenset[str]
    bare: bool = True
    connections_only: bool = False
    """Of Daimon's server it keeps the tools that use shared connections, and no more."""
    environment: EnvironmentSpec | None = None
    """The sandbox another provider than Claude sets up where the place limits the network."""
    asked_on: str | None = None
    """The provider the asking agent runs on."""
    money: Decimal = TURN_BUDGET_USD
    """What is left of the asking turn's helper money, in US dollars."""
    run_limits: tuple[ResolvedFeature, ...] = ()
    """What its maker's own runs are held to."""

    @property
    def cut_builtins(self) -> frozenset[str]:
        return frozenset(BUILTIN_TOOLS) - self.builtins

    def narrow(self, toolset: SessionToolset) -> SessionToolset:
        daimon = DAIMON_SERVER_NAME in self.servers
        whole = daimon and toolset.daimon_tools
        alone = (
            whole and self.connections_only and toolset.off_capabilities.isdisjoint(CONNECTION_KEYS)
        )
        return replace(
            toolset,
            daimon_tools=whole and not self.connections_only,
            connections=alone or (daimon and toolset.connections),
            builtins={**toolset.builtins, **dict.fromkeys(self.cut_builtins, False)},
            env_file=False,
            repositories=False,
            own_memory=not self.bare and not self.connections_only,
            servers=self.servers,
        )


def _limited_environment(deps: TurnDeps, environment: BetaEnvironment) -> EnvironmentSpec | None:
    """`environment`, when it limits the network, as every provider can be told of it: the hosts
    it allows and Daimon's own, which serves the shared folder. Its other permissions (package
    managers, MCP servers) have no counterpart elsewhere and are left out."""
    from mux.contracts.resources import EnvironmentSpec, NetworkPolicy

    config = environment.config
    if config.type != "cloud" or config.networking.type != "limited":
        return None
    daimon = urlsplit(deps.mcp.app_root_url or "").hostname
    hosts = [*config.networking.allowed_hosts]
    if daimon and daimon not in hosts:
        hosts.append(daimon)
    held = config.packages
    return EnvironmentSpec(
        name=environment.name,
        network=NetworkPolicy(mode="limited", allowed_hosts=tuple(hosts)),
        packages={"system": tuple(held.apt), "python": tuple(held.pip), "npm": tuple(held.npm)},
    )


def helper_limits(
    deps: TurnDeps, call: HelperCall, agent: BetaManagedAgentsAgent, environment: BetaEnvironment
) -> HelperLimits | None:
    """The limits a helper's turn as `agent` runs under; None for a saved agent or a copy."""
    kept = _kept_tools(call.setup, call.maker, agent)
    if kept is None:
        return None
    limited = _limited_environment(deps, environment)
    return replace(kept, environment=limited, asked_on=call.asked_on, money=call.money)


def _kept_tools(
    setup: HelperSetup | None, maker: HelperMaker | None, agent: BetaManagedAgentsAgent
) -> HelperLimits | None:
    if setup is not None:
        named = frozenset(setup.tools)
        web = named.intersection(WEB_TOOLS)
        return HelperLimits(servers=named - web, builtins=SANDBOX_TOOLS | web)
    if maker is None or agent.created_at < maker.since - MADE_LEEWAY:
        return None
    kept = {
        server.name
        for server in agent.mcp_servers
        if any(same_mcp_url(server.url, url) for url in maker.server_urls)
    }
    # An agent that doesn't list Daimon's server has none of it to keep, unless it is a
    # self-hosted record: the harness adds the server to those.
    has = keeps_daimon_memory(agent.id) or any(
        server.name == DAIMON_SERVER_NAME for server in agent.mcp_servers
    )
    if has and (maker.daimon_tools or maker.connections):
        kept.add(DAIMON_SERVER_NAME)
    else:
        kept.discard(DAIMON_SERVER_NAME)
    return HelperLimits(
        servers=frozenset(kept),
        builtins=maker.builtins,
        bare=False,
        connections_only=maker.connections and not maker.daimon_tools,
        run_limits=maker.run_limits,
    )


def limited_features(snapshot: FeatureSnapshot, limits: HelperLimits) -> FeatureSnapshot:
    """`snapshot` with everything a temporary helper goes without Off and locked, or with the
    stricter of its own and its maker's run limits."""
    if limits.bare:
        held = {key: ResolvedFeature(key, "off", "agent", locked=True) for key in OFF_FEATURES}
    else:
        held = {
            maker.key: maker
            for maker in limits.run_limits
            if (own := snapshot.features.get(maker.key)) is None or _tighter(maker, own)
        }
    return replace(snapshot, features={**snapshot.features, **held})


def _tighter(maker: ResolvedFeature, own: ResolvedFeature) -> bool:
    """Whether `maker` holds a run to more than `own`. A limit nobody set may hold nothing (the
    daily cap), so one that was set is kept over it at the same size."""
    size = [extent(FEATURES[own.key], limit.value) for limit in (maker, own)]
    return size[0] < size[1] or (size[0] == size[1] and own.tier == "default")


def narrowed_target(target: AgentSpec, limits: HelperLimits) -> AgentSpec:
    """`target`, what a provider other than Claude would run, under `limits`."""
    from mux.drivers.anthropic import AGENT_TOOLS_NAMESPACE
    from mux.profiles.anthropic import MULTIAGENT_NAMESPACE

    if target.model.provider != DEFAULT_BACKEND and DAIMON_SERVER_NAME not in limits.servers:
        # A connected server is reached through Daimon's there, so none comes without it.
        limits = replace(limits, servers=frozenset())
    cut = limits.cut_builtins
    if cut & SANDBOX_TOOLS and target.model.provider not in (DEFAULT_BACKEND, LOOP.provider):
        cut |= get_profile(backend_profile(target.model.provider)).execution_tools
    extensions = tuple(
        extension
        if extension.namespace != AGENT_TOOLS_NAMESPACE
        else extension.model_copy(
            update={"value": {**extension.value, "tools": _kept_native(extension.value, limits)}}
        )
        for extension in target.extensions or ()
        if extension.namespace != MULTIAGENT_NAMESPACE
    )
    kept: dict[str, object] = {
        "mcp_servers": tuple(s for s in target.mcp_servers or () if s.name in limits.servers),
        "tools": None
        if target.tools is None
        else tuple(
            tool
            for tool in target.tools
            if (tool.name in limits.servers if tool.kind == "mcp_toolset" else True)
            and not (tool.kind == "builtin" and tool.name in cut)
        ),
        "extensions": extensions if target.extensions is not None else None,
    }
    # What goes with Daimon's server, the last server or the agent's own setup is left out on
    # purpose; in order, as the catalog keeps them.
    left_out = {
        "mcp": not kept["mcp_servers"],
        "memory": limits.bare
        or limits.connections_only
        or DAIMON_SERVER_NAME not in limits.servers,
        "skills": limits.bare,
    }
    drops = {*target.declared_drops, *(name for name, gone in left_out.items() if gone)}
    kept["declared_drops"] = tuple(sorted(drops))
    if limits.bare:
        kept.update(system=TEMPORARY_PROMPT, description=None, skills=())
    return target.model_copy(update=kept)


def narrowed_source(source: BackendAgent, limits: HelperLimits) -> BackendAgent:
    """`source` as a provider other than Claude reads it under `limits`: its spec and each
    translation of it, so a provider's own checks compare the helper with itself. Where the
    place limits the network, so does the sandbox each translation asks for.

    The owner's setup stays whole: consent to a move is pinned to it, not to one job.
    """
    spec = source.effective_spec
    if spec is None:
        return source
    return source.model_copy(
        update={
            "owner_spec": source.owner_spec or source.ungated_spec or spec,
            "effective_spec": narrowed_target(spec, limits),
            "representations": tuple(
                each.model_copy(
                    update={
                        "target": narrowed_target(each.target, limits),
                        "session_skills": () if limits.bare else each.session_skills,
                        "environment": each.environment
                        if limits.environment is None
                        else kept_environment(
                            backend_profile(each.target.model.provider), limits.environment
                        ),
                    }
                )
                for each in source.representations
            ),
        }
    )


def carries_named(target: AgentSpec, limits: HelperLimits) -> bool:
    """Whether a narrowed `target` has every tool a temporary helper was handed."""
    from daimon.core.turn.web_search_sources import native_searches

    servers = {server.name for server in target.mcp_servers or ()}
    if target.model.provider == LOOP.provider:
        # The harness takes no server at Daimon's relay: that is how one a Claude agent lists
        # itself is represented. It relays those of its own records.
        servers = {s.name for s in target.mcp_servers or () if relay_key(s.url) is None}
        # The harness adds Daimon's server itself, and searches by its model's abilities.
        return limits.servers <= servers | {DAIMON_SERVER_NAME}
    return limits.servers <= servers and (
        "web_search" not in limits.builtins or native_searches(target)
    )


def _kept_native(value: Mapping[str, JsonValue], limits: HelperLimits) -> list[Any]:
    """An Anthropic toolset extension's tools under `limits`."""
    from daimon.core.features.model_input import with_builtin

    tools = [
        tool
        for tool in cast("list[Any]", value.get("tools") or [])
        if tool.get("type") != "mcp_toolset" or tool.get("mcp_server_name") in limits.servers
    ]
    for name in sorted(limits.cut_builtins):
        if builtin_enabled(cast(list[Tool], tools), name):
            tools = with_builtin(cast(list[Tool], tools), name, False)
    return list(tools)


async def offered_tools(deps: TurnDeps, admission: Admission) -> tuple[str, ...]:
    """What `admission`'s agent can hand a temporary helper that runs where it does, as
    `HelperSetup.tools` names it: its web tools, then the servers it and its person can use.

    GitHub's server is never one: repositories stay with the asking agent.
    """
    from daimon.core.agent_mcp_credentials import resolve_hidden_mcp_server_names
    from daimon.core.features.snapshot import deployment_on

    agent, toolset, tools = admission.agent, admission.toolset, _tools_here(admission)
    web = [name for name in WEB_TOOLS if builtin_enabled(_reply_tools(deps, admission), name)]
    tenant_id = _tenant_of(admission)
    claude = _provider(admission) == DEFAULT_BACKEND
    hidden = await resolve_hidden_mcp_server_names(
        deps.sessionmaker,
        tenant_id=tenant_id,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id),
        account_id=admission.shared_owner or admission.account_id,
        server_urls={server.name: server.url for server in agent.mcp_servers},
        daimon_refreshes=not claude,
    )
    callable_ = {str(t["mcp_server_name"]) for t in tools if t.get("type") == "mcp_toolset"}
    connected = (
        sorted(
            server.name
            for server in agent.mcp_servers
            if server.name in callable_ - hidden - {DAIMON_SERVER_NAME}
            and not same_mcp_url(server.url, GITHUB_COPILOT_MCP_URL)
        )
        if claude or deployment_on(deps.settings, "mcp_connector_relay", _platform(admission))
        else []
    )
    # Claude mounts Daimon's server only for an agent that lists it, or for its connections.
    daimon = toolset.connections or (
        toolset.daimon_tools and (not claude or DAIMON_SERVER_NAME in callable_)
    )
    return (*web, *([DAIMON_SERVER_NAME] if daimon else ()), *connected)


async def tools_refusal(deps: TurnDeps, admission: Admission, tools: Collection[str]) -> str | None:
    """Why a helper that runs where `admission` does can't have all of `tools`; None when it can."""
    offered = await offered_tools(deps, admission)
    lacking = [name for name in dict.fromkeys(tools) if name not in offered]
    if lacking:
        can = ", ".join(_named(name) for name in offered) or "nothing"
        return (
            f"it can't have {', '.join(lacking)} here. A helper gets only what you can use here "
            f"yourself. What you can give it: {can}."
        )
    # Other providers reach a connector, and read a page, through Daimon's own connection.
    riding = [name for name in tools if name not in ("web_search", DAIMON_SERVER_NAME)]
    if riding and DAIMON_SERVER_NAME not in tools and _provider(admission) != DEFAULT_BACKEND:
        return (
            f"on this model {', '.join(riding)} works only with Daimon's own tools. "
            f"Give it {DAIMON_SERVER_NAME} too."
        )
    return None


def _tools_here(admission: Admission) -> list[dict[str, Any]]:
    """The agent's own toolsets with what this place's switches change."""
    return admission.toolset.apply_builtins(
        [tool.model_dump(mode="json", exclude_none=True) for tool in admission.agent.tools]
    )


def _reply_tools(deps: TurnDeps, admission: Admission) -> list[Tool]:
    """The toolsets `admission`'s own reply runs. No tools when that can't be told."""
    tools = _own_tools(deps, admission.agent, _tenant_of(admission)) or []
    return cast(list[Tool], admission.toolset.apply_builtins(tools))


def _own_tools(
    deps: TurnDeps, agent: BetaManagedAgentsAgent, tenant_id: uuid.UUID
) -> list[dict[str, Any]] | None:
    """The toolsets `agent` runs with, before its place's switches; a record its provider keeps
    may list none, and then runs its host's. None when that can't be told."""
    from daimon.core.mux_backend import resource_scope
    from daimon.core.mux_compat import source_agent_record
    from daimon.core.turn.runtime_manifest import hosted_spec
    from mux.drivers.anthropic import AGENT_TOOLS_NAMESPACE

    if not agent.id.startswith("dm_agent_"):
        return [tool.model_dump(mode="json", exclude_none=True) for tool in agent.tools]
    record = source_agent_record(agent, resource_scope(tenant_id=str(tenant_id)))
    if record is None:
        return None
    return [
        tool
        for extension in hosted_spec(deps, agent.id, record.spec).extensions or ()
        if extension.namespace == AGENT_TOOLS_NAMESPACE
        for tool in cast("list[dict[str, Any]]", extension.value.get("tools") or [])
    ]


_OFF, _ASKS, _FREE = range(3)


def _use_of(toolset: dict[str, Any] | None, name: str | None) -> int:
    """How freely `toolset` runs its tool `name`: off, asking a person first, or at once. None
    is any tool it does not name."""
    if toolset is None:
        return _OFF
    whole: dict[str, Any] = toolset.get("default_config") or {}
    named: dict[str, dict[str, Any]] = {c["name"]: c for c in toolset.get("configs") or ()}
    config = named.get(name or "", whole)
    if not config.get("enabled", whole.get("enabled", True)):
        return _OFF
    policy = config.get("permission_policy") or whole.get("permission_policy")
    return _ASKS if policy == {"type": "always_ask"} else _FREE


def _toolset(tools: list[dict[str, Any]], server: str | None = None) -> dict[str, Any] | None:
    """The toolset of `server` in `tools`; None is that of the built-in tools."""
    return next(
        (
            tool
            for tool in tools
            if (
                str(tool.get("type")).startswith("agent_toolset")
                if server is None
                else tool.get("mcp_server_name") == server
            )
        ),
        None,
    )


def _asking_builtins(tools: list[Tool]) -> frozenset[str]:
    """The built-in tools `tools` sets to ask a person first, which an agent made in the turn
    would run unasked."""
    own = _toolset(cast("list[dict[str, Any]]", tools))
    return frozenset(name for name in BUILTIN_TOOLS if _use_of(own, name) == _ASKS)


async def _lists_the_sandbox(deps: TurnDeps, admission: Admission, tools: list[Tool]) -> bool:
    """Whether an agent saved at its provider lists that provider's one tool for the sandbox,
    with none of the six it stands for turned off, by the agent or by its place."""
    from daimon.core.features.snapshot import resolve_features

    profile, features = (
        get_profile(backend_profile(cast(Provider, _provider(admission)))),
        admission.features,
    )
    if not admission.agent.id.startswith("dm_agent_") or features is None:
        return False
    if not builtin_enabled(tools, profile.execution_tool):
        return False
    # Read without the agent's own list: what it leaves out would hide its place's switch.
    keys = tuple(f"tool.{name}" for name in SANDBOX_TOOLS)
    here = await resolve_features(deps.sessionmaker, deps.settings, features.place, keys=keys)
    off = {
        config.get("name")
        for tool in cast("list[dict[str, Any]]", tools)
        if str(tool.get("type")).startswith("agent_toolset")
        for config in tool.get("configs") or ()
        if config.get("enabled") is False
    }
    return all(map(here.on, keys)) and not off & SANDBOX_TOOLS


def _stricter(own: ResolvedFeature, others: ResolvedFeature) -> bool:
    """Whether a feature set for one agent holds it to more than the others in its place."""
    spec = FEATURES[own.key]
    if own.tier != "agent":
        return False
    if spec.effect == "limit":
        return extent(spec, own.value) < extent(spec, others.value)
    return own.value == list(spec.values)[-1] != others.value


_CONNECTING: Final = ISOLATED_AGENT_TOOLS | {None}
"""The tools of Daimon's that use shared connections."""


async def _limited_servers(deps: TurnDeps, admission: Admission) -> tuple[set[str], bool]:
    """The servers `admission`'s agent has only in part: a tool off or asking first in its own
    toolset, a rule that refuses or asks first, or, for Daimon's, a stricter feature or a rule on
    where it runs; and whether a limit on Daimon's may touch its shared connections.
    Those limits are kept for that agent, so one it makes would have the server without them."""
    from daimon.core.features.snapshot import resolve_features
    from daimon.core.turn.approvals import channel_for_tool_rules

    # On Claude, Daimon's own rules decide who is asked, never the agent's toolset.
    asks = _provider(admission) != DEFAULT_BACKEND
    limited: set[str] = set()
    tools: set[str | None] = set()  # Of Daimon's own; None stands for all of them.
    for tool in admission.agent.tools:
        if tool.type != "mcp_toolset":
            continue
        for name, config in ((None, tool.default_config), *((c.name, c) for c in tool.configs)):
            if not config.enabled or (asks and config.permission_policy.type == "always_ask"):
                limited.add(tool.mcp_server_name)
                if tool.mcp_server_name == DAIMON_SERVER_NAME:
                    tools.add(name)
    tenant_id = _tenant_of(admission)
    channel_id = channel_for_tool_rules(
        platform=_platform(admission),
        channel_id=admission.origin_channel_id,
        private_dm_id=admission.private_dm_id,
    )
    async with deps.sessionmaker() as db:
        rules = [
            rule
            for rule in await agent_tool_rules.list_rules(
                db, tenant_id=tenant_id, agent_id=admission.agent.id
            )
            if rule.rule in ("ask", "deny") and rule.channel_id in (None, channel_id)
        ]
        policy = await load_access_policy(db, tenant_id=tenant_id)
        connected = {row.url for row in await connections.list_connections(db, tenant_id=tenant_id)}
    if deps.tool_safety.enabled and deps.tool_safety.agent_rules:
        for server, _, name in (rule.tool_key.partition("/") for rule in rules):
            limited.add(server)
            if server == DAIMON_SERVER_NAME:
                tools.add(name)
    # A connection is used through Daimon's own tools, and its rules hold whatever the switches say.
    connecting = any(rule.server_url in connected for rule in rules)
    assert admission.grant is not None and admission.features is not None, (
        "an admitted turn keeps both"
    )
    # Kept to some channels, it posts only there and publishes only after asking.
    connecting |= bool(agent_permissions(policy, admission.grant.agent.names).runs_in)
    place = admission.features.place
    own, others = [
        await resolve_features(
            deps.sessionmaker,
            deps.settings,
            replace(place, agent_id=agent_id),
            keys=AGENT_LIMITS,
            server_setup=False,
        )
        for agent_id in (place.agent_id, None)
    ]
    stricter = {key for key in AGENT_LIMITS if _stricter(own.get(key), others.get(key))}
    connecting |= not (stricter.isdisjoint(CONNECTION_KEYS) and tools.isdisjoint(_CONNECTING))
    if stricter or connecting:
        limited.add(DAIMON_SERVER_NAME)
    return limited, connecting


async def helper_maker(deps: TurnDeps, admission: Admission, *, since: datetime) -> HelperMaker:
    """What the agent of the asking turn `admission`, begun at `since`, has to share: a server
    passes on only when that agent has all of it."""
    (limited, connecting), servers = (
        await _limited_servers(deps, admission),
        admission.agent.mcp_servers,
    )
    usable = frozenset(await offered_tools(deps, admission))
    offered = usable - limited
    # By address: a limited server is not passed on under a second name either.
    cut = [server.url for server in servers if server.name in limited]
    if DAIMON_SERVER_NAME in limited and deps.mcp.public_url is not None:
        cut.append(str(deps.mcp.public_url))
    urls = {
        server.url
        for server in servers
        if server.name in offered and not any(same_mcp_url(server.url, url) for url in cut)
    }
    assert admission.features is not None, "an admitted turn keeps its features"
    here = admission.features.features
    daimon = DAIMON_SERVER_NAME in offered and admission.toolset.daimon_tools
    if daimon and deps.mcp.public_url is not None:
        urls.add(str(deps.mcp.public_url))
    tools = _reply_tools(deps, admission)
    builtins = frozenset(name for name in BUILTIN_TOOLS if builtin_enabled(tools, name))
    if _provider(admission) != DEFAULT_BACKEND:
        builtins -= _asking_builtins(tools)
    if _provider(admission) not in (DEFAULT_BACKEND, LOOP.provider):
        whole = builtins >= SANDBOX_TOOLS or await _lists_the_sandbox(deps, admission, tools)
        builtins = builtins | SANDBOX_TOOLS if whole else builtins - SANDBOX_TOOLS
    return HelperMaker(
        since=since,
        server_urls=frozenset(urls),
        builtins=builtins,
        daimon_tools=daimon,
        connections=DAIMON_SERVER_NAME in usable and not connecting and connections_open(here),
        run_limits=tuple(here[key] for key in RUN_LIMITS if key in here),
    )


def refuse_open_network(limits: HelperLimits, provider: str) -> None:
    """Refuse a helper whose sandbox on `provider` can't hold the place's network limit. An
    agent that runs there already has no limit to pass on."""
    if limits.environment is None or limits.asked_on == provider:
        return
    where = "on the model it would run on"
    if provider == LOOP.provider:
        where = "on your team's own server, where that model runs"
    raise HelperRefused(NETWORK_REFUSED.format(where=where))


def session_money(admission: Admission) -> Decimal | None:
    """The most a limited helper's session on Claude may cost when its agent leads copies of
    itself: the turn doesn't see what those cost until it ends."""
    limits, leads = admission.limits, admission.agent.multiagent is not None
    return limits.money if limits and leads and _provider(admission) == DEFAULT_BACKEND else None


async def refuse_unmet_limits(deps: TurnDeps, admission: Admission) -> None:
    """Raise `HelperRefused` where `admission`'s limits can't hold, or give what was named."""
    from daimon.core.turn.unattended import shell_always_on

    limits, provider = admission.limits, _provider(admission)
    if limits is None:
        return
    # A session's settings hold for the agent and its copies, but not for others it leads.
    team = admission.agent.multiagent
    if (
        provider == DEFAULT_BACKEND
        and team is not None
        and not (team.type == "coordinator" and is_self_roster(team.agents, admission.agent.id))
    ):
        raise HelperRefused(COORDINATOR_REFUSED)
    if admission.backend_revision_origin == "channel" and provider not in (
        DEFAULT_BACKEND,
        LOOP.provider,
    ):
        raise HelperRefused(FIXED_AGENT_REFUSED)
    revision = admission.backend_revision
    if revision is not None and limits.environment is not None and provider != DEFAULT_BACKEND:
        kept = kept_environment(revision.profile, limits.environment)
        if "network_rules" in sandbox_losses(limits.environment, kept):
            refuse_open_network(limits, provider)
    always = revision is not None and shell_always_on(revision.profile)
    if always and limits.cut_builtins & SANDBOX_TOOLS:
        raise HelperRefused(SANDBOX_REFUSED)
    if limits.bare:
        named = limits.servers | limits.builtins.intersection(WEB_TOOLS)
        # Judged on what the agent itself has here, before its limits.
        whole = replace(admission, limits=None)
        if named and (why := await tools_refusal(deps, whole, sorted(named))) is not None:
            raise HelperRefused(why)


async def refuse_widened(deps: TurnDeps, call: HelperCall, admission: Admission) -> None:
    """Raise `HelperRefused` for an agent whose record got a tool or a server since the asking
    turn began, unless the asking agent has it too: no one approves such a change."""
    agent, maker, asking, limits = admission.agent, call.maker, call.asking, admission.limits
    if asking is not None and agent.id == asking.id:
        was = asking  # A copy or a temporary helper: the agent as its own turn began.
    elif maker is None or limits is not None or agent.updated_at < maker.since - MADE_LEEWAY:
        return
    else:
        was = await _before(deps, agent, _tenant_of(admission), maker.since - MADE_LEEWAY)
    if was is not None and was.version == agent.version:
        return
    tenant_id = _tenant_of(admission)
    had = None if was is None else _own_tools(deps, was, tenant_id)
    has = _own_tools(deps, agent, tenant_id)
    if was is None or had is None or has is None:
        raise HelperRefused(UNREAD_REFUSED)
    now, then = _toolset(has), _toolset(had)
    builtins = {name for name in BUILTIN_TOOLS if _use_of(now, name) > _use_of(then, name)}
    if builtins & SANDBOX_TOOLS and _provider(admission) not in (DEFAULT_BACKEND, LOOP.provider):
        builtins |= SANDBOX_TOOLS  # One tool there: the last one on brings them all.
    servers = {
        server.name: server.url
        for server in agent.mcp_servers
        if _freer(
            _toolset(has, server.name),
            [_toolset(had, s.name) for s in was.mcp_servers if same_mcp_url(s.url, server.url)],
        )
    }
    if limits is not None:
        builtins &= limits.builtins
        servers = {name: url for name, url in servers.items() if name in limits.servers}
    if maker is not None:
        builtins -= maker.builtins
        servers = {
            name: url
            for name, url in servers.items()
            if not (name == DAIMON_SERVER_NAME and maker.daimon_tools)
            and not any(same_mcp_url(url, own) for own in maker.server_urls)
        }
    if gained := [*sorted(builtins), *servers]:
        raise HelperRefused(
            WIDENED_REFUSED.format(
                what=", ".join(map(_named, gained)), it="it" if len(gained) == 1 else "them"
            )
        )


def _freer(own: dict[str, Any] | None, before: list[dict[str, Any] | None]) -> bool:
    """Whether a server's toolset runs any tool more freely than `before`, its toolset then."""
    was = before[0] if before else None
    named = {c["name"] for tool in (own, was) if tool for c in tool.get("configs") or ()}
    return any(_use_of(own, name) > _use_of(was, name) for name in (None, *named))


async def _before(
    deps: TurnDeps, agent: BetaManagedAgentsAgent, tenant_id: uuid.UUID, moment: datetime
) -> BetaManagedAgentsAgent | None:
    """`agent` as it stood at `moment`; None when that can't be read."""
    from daimon.core.mux_backend import resource_scope
    from daimon.core.mux_compat import retrieve_agent_version

    scope = resource_scope(tenant_id=str(tenant_id))
    for version in range(agent.version - 1, 0, -1):
        try:
            was = await retrieve_agent_version(
                deps.anthropic, agent.id, version, scope=scope, records=deps.sessionmaker
            )
        except (AnthropicError, ProviderError):
            return None
        if was.updated_at < moment:
            return was
    return None


def _named(tool: str) -> str:
    return f"{tool} (Daimon's own tools)" if tool == DAIMON_SERVER_NAME else tool


def _provider(admission: Admission) -> str:
    from daimon.core.turn.admission import running_on

    return running_on(admission)["provider"]


def _tenant_of(admission: Admission) -> uuid.UUID:
    assert admission.grant is not None, "an admitted turn keeps its grant"
    return admission.grant.tenant_id


def _platform(admission: Admission) -> str:
    grant = admission.grant
    return (grant.platform if grant is not None else None) or ""
