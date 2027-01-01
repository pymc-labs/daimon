"""Relay a person's MCP connectors through Daimon's own MCP server.

A provider that cannot hold a connector's credential (OpenAI, Gemini, a
self-hosted harness) is pointed at `{public_url}/connectors/{server_key}` with
the turn's own Daimon credential. Daimon resolves the key within the turn's
tenant and agent, gates each call, and calls the connector with a token the
provider never sees. This module is the pure part: URLs, per-tool permissions,
the call verdict and the requester-keyed catalogue cache.
"""

from __future__ import annotations

import hashlib
import time
import uuid
from collections import OrderedDict
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final, Literal
from urllib.parse import urlsplit

from daimon.core.agent_record_facts import server_rules
from daimon.core.mcp_server_url import GITHUB_COPILOT_MCP_URL, github_router_url, same_mcp_url
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall
from pydantic import JsonValue

if TYPE_CHECKING:
    from daimon.core.config import GithubAppSettings, Settings
    from daimon.core.stores.domain import TurnOriginRow
    from daimon.core.tool_safety import ToolSafetyPolicy, ToolVerdict
    from daimon.core.turn.approvals import RuleLookup
    from daimon.core.turn.posture import PolicyApproval
    from mux.contracts.resources import AgentSpec
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

    #: A workflow step's tool policy and decider (`workflows.agent_step.work_decider`).
    StepDecider = tuple[ToolSafetyPolicy, Callable[[PolicyApproval], PolicyApproval]]

__all__ = [
    "CACHE_TTL_S",
    "RELAY_PATH",
    "Connector",
    "RelayDecision",
    "ToolsCache",
    "connectors_of",
    "daimon_destination",
    "finds_agent_by_id",
    "github_app_set_up",
    "harness_connectors",
    "relay_key",
    "relay_url",
    "relay_verdict",
    "routed_through_app",
]

RELAY_PATH: Final = "/connectors"
CACHE_TTL_S: Final = 300.0
CACHE_MAX_ENTRIES: Final = 512

Permission = Literal["auto", "ask", "disabled"]
Verdict = Literal["run", "ask", "refuse"]
_RULES: Final[Mapping[str, Permission]] = {"auto": "auto", "ask": "ask", "deny": "disabled"}


def relay_url(public_url: str, key: str) -> str:
    return f"{public_url.rstrip('/')}{RELAY_PATH}/{key}"


def relay_key(url: str) -> str | None:
    """The server key a relay URL names, else None (any origin: callers check it)."""
    head, _, key = urlsplit(url).path.rstrip("/").rpartition("/")
    return key if key and head.endswith(RELAY_PATH) else None


def daimon_destination(destination: str, public_url: str) -> str | None:
    """`public_url` when `destination` is Daimon's MCP server or one of its relay URLs.

    The relay authenticates the same turn credential, so a mount resolves it
    for Daimon's own server; anything else is no Daimon destination.
    """
    base = public_url.rstrip("/")
    target = destination.rstrip("/")
    if target == base:
        return public_url
    key = relay_key(target)
    return public_url if key is not None and target == relay_url(base, key) else None


@dataclass(frozen=True, slots=True)
class Connector:
    """One source connector the relay may serve: its upstream URL and tool permissions."""

    key: str
    url: str
    default: Permission
    tools: Mapping[str, Permission] = field(default_factory=dict[str, Permission])
    moved_to: tuple[uuid.UUID, ...] = ()
    """The connections it became (`connection.moved`): people's sign-ins are kept there."""

    def permission(self, tool: str) -> Permission:
        return self.tools.get(tool, self.default)


def _native_permission(enabled: bool | None, policy: str | None) -> Permission | None:
    if enabled is False:
        return "disabled"
    if policy == "always_allow":
        return "auto"
    # An unresolved policy is never permission to run: a person is asked.
    return "ask" if policy is not None or enabled is not None else None


def finds_agent_by_id(settings: Settings, key: str, *, provider_turn: bool) -> bool:
    """How the agent whose server `key` a turn calls is found: by its id for a registered data
    server on a provider, and otherwise by its name, which another agent may have taken since."""
    return provider_turn and any(door.name == key for door in settings.mcp_identity.doors)


def github_app_set_up(app: GithubAppSettings) -> bool:
    """Whether Daimon can act on GitHub as its App, so that its router has tokens to give."""
    return app.app_id is not None and app.private_key is not None


def routed_through_app(app: GithubAppSettings, url: str, public_url: str) -> bool:
    """Whether the relay treats a server at `url` as Daimon's GitHub router, which no contained run
    may dial: at the router's own address, however spelled, and at GitHub's with the App set up."""
    return same_mcp_url(url, github_router_url(public_url)) or (
        github_app_set_up(app) and same_mcp_url(url, GITHUB_COPILOT_MCP_URL)
    )


def connectors_of(spec: AgentSpec) -> dict[str, Connector]:
    """Every user connector `spec` mounts with a toolset, keyed by its server name.

    A server without a toolset is not callable on its own provider, so it
    is not relayed either.
    """
    from mux.drivers.anthropic import AGENT_TOOLS_NAMESPACE, MCPToolset, agent_tools

    listed = {s.name: s for s in spec.mcp_servers or () if s.name != DAIMON_SERVER_NAME}
    servers = {name: server.url for name, server in listed.items()}
    found: dict[str, Connector] = {}
    for tool in spec.tools or ():
        if tool.kind == "mcp_toolset" and tool.name in servers:
            default, rules = server_rules(listed[tool.name], tool.permission)
            found[tool.name] = Connector(
                tool.name,
                servers[tool.name],
                _RULES[default],
                {name: _RULES[rule] for name, rule in rules.items()},
            )
    for extension in spec.extensions or ():
        if extension.namespace != AGENT_TOOLS_NAMESPACE:
            continue
        for native in agent_tools(extension).tools:
            if not isinstance(native, MCPToolset) or native.mcp_server_name not in servers:
                continue
            defaults = native.default_config
            default = _native_permission(
                defaults.enabled if defaults else None,
                defaults.permission_policy.type
                if defaults and defaults.permission_policy
                else None,
            )
            tools: dict[str, Permission] = {}
            for config in native.configs or ():
                own = _native_permission(
                    config.enabled,
                    config.permission_policy.type if config.permission_policy else None,
                )
                if own is not None:
                    tools[config.name] = own
            name = native.mcp_server_name
            found[name] = Connector(name, servers[name], default or "ask", tools)
    return found


def harness_connectors(spec: AgentSpec) -> dict[str, Connector]:
    """The connectors a self-hosted harness reaches through the relay.

    A server with a harness credential (`credential_ref`) is the operator's own
    connection and is mounted directly; every other one signs in through Daimon,
    under the same permissions the harness asks by. A spec the harness refuses
    relays nothing.
    """
    from mux.drivers.selfhosted import agent_tool_policy
    from mux.errors import UnsupportedCapability

    try:
        policy = agent_tool_policy(spec)
    except UnsupportedCapability:
        return {}
    found: dict[str, Connector] = {}
    for server in spec.mcp_servers or ():
        if server.name == DAIMON_SERVER_NAME or server.credential_ref is not None:
            continue
        prefix = server.name + "/"
        tools: dict[str, Permission] = {
            name.removeprefix(prefix): _RULES[permission]
            for name, permission in policy.items()
            if name.startswith(prefix) and name != prefix + "*"
        }
        default = _RULES[policy.get(prefix + "*", "auto")]
        found[server.name] = Connector(server.name, server.url, default, tools)
    return found


def record_connector_access(provider: str, *, carded: bool, confirmed: bool) -> bool:
    """Whether a credential can relay the tools of this local record."""
    from daimon.core.host_calls import gate_path

    return not (gate_path(provider) == "in_process" and carded and not confirmed)


@dataclass(frozen=True, slots=True)
class RelayDecision:
    """A relayed call's verdict; `text`, what the agent reads instead of a refused result."""

    verdict: Verdict
    text: str | None = None


async def relay_verdict(
    policy: ToolSafetyPolicy,
    connector: Connector,
    call: ToolCall,
    *,
    attended: bool,
    step: StepDecider | None = None,
    rules_for: RuleLookup | None = None,
) -> RelayDecision:
    """Run, card or refuse one relayed call: the agent's permission, then the operator's.

    A connector is never a trusted server. Nobody can press a card on an
    unattended turn, so there it runs only what the unattended rules allow. The agent's
    tool rules (`rules_for`) are read as Claude's deciders read them (`rule_for`). A workflow
    step's call is decided by its step's decider around that, as its Managed Agents
    session decides it: its writes, scoped writes, tools list and proposals.
    """
    from daimon.core.turn.posture import PolicyApproval, ToolConfirmationResult

    if step is None:
        verdict, _ = await _verdict(policy, connector, call, attended=attended, rules_for=rules_for)
        return RelayDecision(verdict)
    step_policy, decider = step

    async def base(inner: ToolCall) -> ToolConfirmationResult:
        verdict, checked = await _verdict(
            step_policy, connector, inner, attended=False, rules_for=rules_for
        )
        return ToolConfirmationResult(allow=verdict == "run", verdict=checked)

    result = await decider(PolicyApproval(decide=base)).decide(call)
    return RelayDecision("run") if result.allow else RelayDecision("refuse", result.deny_message)


async def turn_verdict(
    policy: ToolSafetyPolicy,
    sessions: async_sessionmaker[AsyncSession],
    origin: TurnOriginRow,
    connector: Connector,
    call: ToolCall,
    *,
    step: StepDecider | None = None,
) -> RelayDecision:
    """`relay_verdict` of a call in `origin`'s turn, by the rules that turn reads."""
    from daimon.core.turn.approvals import origin_rule_lookup

    return await relay_verdict(
        policy,
        connector,
        call,
        attended=origin.attended,
        step=step,
        rules_for=origin_rule_lookup(sessions, origin, {connector.key: connector.url}),
    )


async def _verdict(
    policy: ToolSafetyPolicy,
    connector: Connector,
    call: ToolCall,
    *,
    attended: bool,
    rules_for: RuleLookup | None,
) -> tuple[Verdict, ToolVerdict | None]:
    from daimon.core.turn.approvals import read_error_verdict, rule_for, tool_call_verdict

    permission = connector.permission(call.tool_name)
    if permission == "disabled":
        return "refuse", None
    rule, read_error = await rule_for(policy, call, rules_for)
    verdict = await tool_call_verdict(
        policy,
        call,
        attended=attended,
        trusted_servers=frozenset(),
        confirmed_tools=frozenset(),
        agent_rule=rule,
    )
    if read_error:
        verdict = read_error_verdict(verdict, attended=attended)
    if verdict.outcome == "deny":
        return "refuse", verdict
    if verdict.outcome == "allow" and permission == "auto":
        return "run", verdict
    return ("ask" if attended else "refuse"), verdict


def token_fingerprint(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


_Owner = tuple[uuid.UUID, uuid.UUID | None, str]
Tools = tuple[dict[str, JsonValue], ...]


class ToolsCache:
    """`tools/list` per (tenant, requester, server, token): one caller's catalogue never
    lists for another, and a changed credential drops the old entry."""

    def __init__(
        self, *, ttl_s: float = CACHE_TTL_S, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self._ttl, self._clock = ttl_s, clock
        self._entries: OrderedDict[_Owner, tuple[str, float, Tools]] = OrderedDict()

    def get(
        self, tenant_id: uuid.UUID, requester: uuid.UUID | None, url: str, token: str
    ) -> Tools | None:
        owner = (tenant_id, requester, url)
        entry = self._entries.get(owner)
        if entry is None:
            return None
        fingerprint, stored, tools = entry
        if fingerprint != token_fingerprint(token) or self._clock() - stored > self._ttl:
            del self._entries[owner]
            return None
        self._entries.move_to_end(owner)
        return tools

    def put(
        self,
        tenant_id: uuid.UUID,
        requester: uuid.UUID | None,
        url: str,
        token: str,
        tools: Tools,
    ) -> None:
        owner = (tenant_id, requester, url)
        self._entries[owner] = (token_fingerprint(token), self._clock(), tools)
        self._entries.move_to_end(owner)
        while len(self._entries) > CACHE_MAX_ENTRIES:
            self._entries.popitem(last=False)

    def drop(self, tenant_id: uuid.UUID, requester: uuid.UUID | None, url: str) -> None:
        self._entries.pop((tenant_id, requester, url), None)
