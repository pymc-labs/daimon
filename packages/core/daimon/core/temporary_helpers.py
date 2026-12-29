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
from typing import TYPE_CHECKING, Any, Final, cast

from anthropic.types.beta import BetaManagedAgentsAgent
from anthropic.types.beta.agent_create_params import Tool
from daimon.core.errors import UserFacingError
from daimon.core.features.model_input import SessionToolset, builtin_enabled
from daimon.core.features.registry import BUILTIN_TOOLS, FEATURES
from daimon.core.features.resolver import ResolvedFeature, extent
from daimon.core.features.snapshot import FeatureSnapshot
from daimon.core.features.tool_gate import GATED_KEYS
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_server_url import GITHUB_COPILOT_MCP_URL, same_mcp_url
from daimon.core.permissions import agent_permissions
from daimon.core.stores import agent_tool_rules, connections
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.domain import BackendAgent, HelperSetup
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from mux.contracts.config import DEFAULT_BACKEND
from mux.contracts.ids import Provider
from mux.profiles import backend_profile, get_profile
from mux.profiles.selfhosted import LOOP
from pydantic import JsonValue

if TYPE_CHECKING:
    from daimon.core.turn.admission import Admission
    from daimon.core.turn.deps import TurnDeps
    from mux.contracts.resources import AgentSpec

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


class HelperRefused(UserFacingError):
    """A helper that can't run as asked, in plain words for the agent that asked."""


COORDINATOR_REFUSED: Final = (
    "it leads a team of agents on Claude, and that team can't be taken away for one job. "
    "Ask a copy or a saved agent instead."
)
FIXED_AGENT_REFUSED: Final = (
    "this channel answers with an agent set up at its model provider, and nothing can be taken "
    "away from that agent."
)
MODEL_REFUSED: Final = (
    "the model you named can't run it here. Name another model, or none for your own."
)
SANDBOX_REFUSED: Final = (
    "the model it runs on always comes with a sandbox, and yours is off or cut down. "
    "Make it on another model."
)
TOOL_REFUSED: Final = "the model it would run on can't use every tool you named here."


@dataclass(frozen=True)
class HelperMaker:
    """What the asking agent has, for an agent made during its turn (`since`) to share."""

    since: datetime
    server_urls: frozenset[str]
    builtins: frozenset[str]
    daimon_tools: bool


@dataclass(frozen=True)
class HelperLimits:
    """What a limited helper keeps. `bare`: a temporary helper, which also takes nothing of
    the agent it runs as but its model and sandbox."""

    servers: frozenset[str]
    builtins: frozenset[str]
    bare: bool = True

    @property
    def cut_builtins(self) -> frozenset[str]:
        return frozenset(BUILTIN_TOOLS) - self.builtins

    def narrow(self, toolset: SessionToolset) -> SessionToolset:
        daimon = DAIMON_SERVER_NAME in self.servers
        return replace(
            toolset,
            daimon_tools=daimon and toolset.daimon_tools,
            connections=daimon and toolset.connections,
            builtins={**toolset.builtins, **dict.fromkeys(self.cut_builtins, False)},
            env_file=False,
            repositories=False,
            own_memory=not self.bare,
            servers=self.servers,
        )


def helper_limits(
    setup: HelperSetup | None, maker: HelperMaker | None, agent: BetaManagedAgentsAgent
) -> HelperLimits | None:
    """The limits a helper's turn as `agent` runs under; None for a saved agent or a copy."""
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
    if not maker.daimon_tools:
        kept.discard(DAIMON_SERVER_NAME)
    elif all(server.name != DAIMON_SERVER_NAME for server in agent.mcp_servers):
        # Providers other than Claude add Daimon's server to an agent that doesn't list it.
        kept.add(DAIMON_SERVER_NAME)
    return HelperLimits(servers=frozenset(kept), builtins=maker.builtins, bare=False)


def without_agent_features(snapshot: FeatureSnapshot) -> FeatureSnapshot:
    """`snapshot` with everything a temporary helper goes without Off and locked."""
    from daimon.core.features.resolver import ResolvedFeature

    off = {key: ResolvedFeature(key, "off", "agent", locked=True) for key in OFF_FEATURES}
    return replace(snapshot, features={**snapshot.features, **off})


def narrowed_target(target: AgentSpec, limits: HelperLimits) -> AgentSpec:
    """`target`, what a provider other than Claude would run, under `limits`."""
    from mux.drivers.anthropic import AGENT_TOOLS_NAMESPACE
    from mux.profiles.anthropic import MULTIAGENT_NAMESPACE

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
        "memory": limits.bare or DAIMON_SERVER_NAME not in limits.servers,
        "skills": limits.bare,
    }
    drops = {*target.declared_drops, *(name for name, gone in left_out.items() if gone)}
    kept["declared_drops"] = tuple(sorted(drops))
    if limits.bare:
        kept.update(system=TEMPORARY_PROMPT, description=None, skills=())
    return target.model_copy(update=kept)


def narrowed_source(source: BackendAgent, limits: HelperLimits) -> BackendAgent:
    """`source` as a provider other than Claude reads it under `limits`: its spec and each
    translation of it, so a provider's own checks compare the helper with itself.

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
    web = [name for name in WEB_TOOLS if builtin_enabled(cast(list[Tool], tools), name)]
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
        return f"it can't have {', '.join(lacking)} here. What you can give it: {can}."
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
    """The toolsets `admission`'s own reply runs; a record its provider keeps may list none, and
    then runs its host's. None at all when that can't be told."""
    from daimon.core.mux_backend import resource_scope
    from daimon.core.mux_compat import source_agent_record
    from daimon.core.turn.runtime_manifest import hosted_spec
    from mux.drivers.anthropic import AGENT_TOOLS_NAMESPACE

    agent = admission.agent
    if not agent.id.startswith("dm_agent_"):
        return cast(list[Tool], _tools_here(admission))
    record = source_agent_record(agent, resource_scope(tenant_id=str(_tenant_of(admission))))
    if record is None:
        return []
    tools = [
        tool
        for extension in hosted_spec(deps, agent.id, record.spec).extensions or ()
        if extension.namespace == AGENT_TOOLS_NAMESPACE
        for tool in cast("list[dict[str, Any]]", extension.value.get("tools") or [])
    ]
    return cast(list[Tool], admission.toolset.apply_builtins(tools))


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


async def _limited_servers(deps: TurnDeps, admission: Admission) -> set[str]:
    """The servers `admission`'s agent has only in part: a tool off in its own toolset, a rule
    that refuses or asks first, or, for Daimon's, a stricter feature or a rule on where it runs.
    Those limits are kept for that agent, so one it makes would have the server without them."""
    from daimon.core.features.snapshot import resolve_features
    from daimon.core.turn.approvals import channel_for_tool_rules

    limited = {
        tool.mcp_server_name
        for tool in admission.agent.tools
        if tool.type == "mcp_toolset"
        and not all(config.enabled for config in (tool.default_config, *tool.configs))
    }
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
        limited.update(rule.tool_key.partition("/")[0] for rule in rules)
    # A connection is used through Daimon's own tools, and its rules hold whatever the switches say.
    if any(rule.server_url in connected for rule in rules):
        limited.add(DAIMON_SERVER_NAME)
    assert admission.grant is not None and admission.features is not None, (
        "an admitted turn keeps both"
    )
    # Kept to some channels, it posts only there and publishes only after asking.
    if agent_permissions(policy, admission.grant.agent.names).runs_in:
        limited.add(DAIMON_SERVER_NAME)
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
    if any(_stricter(own.get(key), others.get(key)) for key in AGENT_LIMITS):
        limited.add(DAIMON_SERVER_NAME)
    return limited


async def helper_maker(deps: TurnDeps, admission: Admission, *, since: datetime) -> HelperMaker:
    """What the agent of the asking turn `admission`, begun at `since`, has to share: a server
    passes on only when that agent has all of it."""
    limited, servers = await _limited_servers(deps, admission), admission.agent.mcp_servers
    offered = frozenset(await offered_tools(deps, admission)) - limited
    # By address: a limited server is not passed on under a second name either.
    cut = [server.url for server in servers if server.name in limited]
    if DAIMON_SERVER_NAME in limited and deps.mcp.public_url is not None:
        cut.append(str(deps.mcp.public_url))
    urls = {
        server.url
        for server in servers
        if server.name in offered and not any(same_mcp_url(server.url, url) for url in cut)
    }
    daimon = DAIMON_SERVER_NAME in offered and admission.toolset.daimon_tools
    if daimon and deps.mcp.public_url is not None:
        urls.add(str(deps.mcp.public_url))
    tools = _reply_tools(deps, admission)
    builtins = frozenset(name for name in BUILTIN_TOOLS if builtin_enabled(tools, name))
    if _provider(admission) not in (DEFAULT_BACKEND, LOOP.provider):
        whole = builtins >= SANDBOX_TOOLS or await _lists_the_sandbox(deps, admission, tools)
        builtins = builtins | SANDBOX_TOOLS if whole else builtins - SANDBOX_TOOLS
    return HelperMaker(
        since=since,
        server_urls=frozenset(urls),
        builtins=builtins,
        daimon_tools=daimon,
    )


async def refuse_unmet_limits(deps: TurnDeps, admission: Admission) -> None:
    """Raise `HelperRefused` where `admission`'s limits can't hold, or give what was named."""
    from daimon.core.turn.unattended import shell_always_on

    limits, provider = admission.limits, _provider(admission)
    if limits is None:
        return
    # A session's settings can replace an agent's prompt, skills, servers and tools, but not
    # the agents it leads.
    if provider == DEFAULT_BACKEND and admission.agent.multiagent is not None:
        raise HelperRefused(COORDINATOR_REFUSED)
    if admission.backend_revision_origin == "channel" and provider not in (
        DEFAULT_BACKEND,
        LOOP.provider,
    ):
        raise HelperRefused(FIXED_AGENT_REFUSED)
    revision = admission.backend_revision
    always = revision is not None and shell_always_on(revision.profile)
    if always and limits.cut_builtins & SANDBOX_TOOLS:
        raise HelperRefused(SANDBOX_REFUSED)
    if limits.bare:
        named = limits.servers | limits.builtins.intersection(WEB_TOOLS)
        # Judged on what the agent itself has here, before its limits.
        whole = replace(admission, limits=None)
        if named and (why := await tools_refusal(deps, whole, sorted(named))) is not None:
            raise HelperRefused(why)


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
