"""An agent's definition as the move to connections reads and changes it (`connections.move`): at
the provider, or in Daimon's own record of an agent it runs itself."""

from __future__ import annotations

import uuid
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import anthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.agent_editing import ma_tool_to_param
from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES
from daimon.core.agent_servers import definition_may_hold
from daimon.core.config import Settings
from daimon.core.connections import declared
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.model import free_key
from daimon.core.connector_relay import Connector, connectors_of, harness_connectors
from daimon.core.defaults.mcp_merge import get_reserved_mcp_rejection
from daimon.core.defaults.metadata import BUILTIN_AGENT_NAMES
from daimon.core.defaults.rename_agents import agent_scope
from daimon.core.features.model_input import is_isolated
from daimon.core.ma import update_agent_with_version_retry
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_MANAGED
from daimon.core.mcp_identity import relay_base, relay_url
from daimon.core.mcp_server_url import same_ascii_mcp_url
from daimon.core.mux_compat import retrieve_agent, update_agent
from daimon.core.stores.agent_avatars import normalize_agent_name
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.tool_safety import get_mcp_server_name_rejection
from mux.contracts.ids import Revision
from mux.contracts.resources import AgentPatch, AgentSpec, MCPConnection, ToolSpec
from mux.errors import ProviderError
from mux.profiles.selfhosted import LOOP


class AgentGone(Exception):
    """The agent was deleted."""


@dataclass(frozen=True, slots=True)
class Server:
    """An outside server as a definition holds it. `entry` is all of it, to put it back:
    `toolsets` in the provider's shape, which `moved.said` reads, and for an agent Daimon runs
    itself also its `record`. `declared` names the operator's server it is, where that one is a
    connection already."""

    name: str
    url: str
    entry: dict[str, Any]
    declared: str | None = None


Change = tuple[Collection[str], Sequence[Mapping[str, Any]]]
"""The names of servers to take out of a definition, and the entries to put back."""


def is_record(agent_id: str) -> bool:
    return agent_id.startswith(DAIMON_ID_PREFIXES)


def outside_servers(
    agent: BetaManagedAgentsAgent, settings: Settings, record: AgentSpec | None = None
) -> list[Server]:
    """The servers that move out of the agent's definition; `record` is its record where Daimon
    keeps it. None where Daimon has no public address, as nothing could reach a connection there,
    nor for an isolated agent, which has none of Daimon's tools."""
    public = settings.mcp.public_url
    if public is None or is_isolated(agent):
        return []
    found: list[Server] = []
    for server in agent.mcp_servers:
        name, url = str(server.name), str(server.url)
        ours = _declared(agent, name, url, settings, str(public))
        if ours is None and (
            definition_may_hold(url, settings) or _reserved(name, url, settings, str(public))
        ):
            continue
        entry: dict[str, Any] = {
            "server": server.model_dump(mode="json", exclude_none=True),
            "toolsets": [
                dict(ma_tool_to_param(tool))
                for tool in agent.tools
                if tool.type == "mcp_toolset" and tool.mcp_server_name == name
            ],
        }
        if record is not None:
            kept = _of_record(record, name)
            if kept is None:
                continue
            entry |= kept
        found.append(Server(name, url, entry, ours))
    return found


def _of_record(record: AgentSpec, name: str) -> dict[str, Any] | None:
    """One server of a record, with what its tools may do as Daimon's relay decides it. None for
    one whose key is in the operator's own harness: only the harness can call it."""
    [server] = [server for server in record.mcp_servers or () if server.name == name]
    harness = record.model.provider == LOOP.provider
    connector = (harness_connectors if harness else connectors_of)(record).get(name)
    if server.credential_ref is not None or (harness and connector is None):
        return None
    return {
        "toolsets": [] if connector is None else [_toolset(connector)],
        "record": {
            "server": server.model_dump(mode="json"),
            "tools": [
                tool.model_dump(mode="json")
                for tool in record.tools or ()
                if tool.kind == "mcp_toolset" and tool.name == name
            ],
        },
    }


def _toolset(connector: Connector) -> dict[str, Any]:
    def config(permission: str) -> dict[str, Any]:
        policy = "always_allow" if permission == "auto" else "always_ask"
        return {"enabled": permission != "disabled", "permission_policy": {"type": policy}}

    return {
        "type": "mcp_toolset",
        "mcp_server_name": connector.key,
        "default_config": config(connector.default),
        "configs": [{"name": tool, **config(each)} for tool, each in connector.tools.items()],
    }


def _declared(
    agent: BetaManagedAgentsAgent, name: str, url: str, settings: Settings, public_url: str
) -> str | None:
    """The operator's server that is a connection and that this agent can use through the relay
    now. One whose declaration does not list the agent gives it nothing, and stays."""
    built_in = agent.metadata.get(MA_METADATA_KEY_MANAGED) == "true" and _is_built_in(agent.name)
    for server in declared.servers(settings.mcp_identity):
        if server.name != name or not same_ascii_mcp_url(url, relay_url(public_url, name)):
            continue
        listed = not server.agents or agent.name in server.agents
        if listed or (built_in and any(map(_is_built_in, server.agents))):
            return name
    return None


def _is_built_in(name: str) -> bool:
    return normalize_agent_name(name) in BUILTIN_AGENT_NAMES


def _reserved(name: str, url: str, settings: Settings, public_url: str) -> bool:
    """A name or address that is Daimon's or the operator's, though the definition holds it
    wrongly: Daimon's own server, a door, a relay address no server has any more, or a relay of a
    public address used before."""
    path = urlsplit(url).path.rstrip("/")
    return (
        get_mcp_server_name_rejection(name) is not None
        or get_reserved_mcp_rejection(server_name=name, url=url, public_url=public_url) is not None
        or declared.looks_declared(
            settings.mcp_identity, public_url, name=name, key=free_key(name, ()), url=url
        )
        or url.startswith(relay_base(public_url))
        or any(
            path == urlsplit(relay_url(public_url, server.name)).path
            for server in (*settings.mcp_identity.doors, *settings.mcp_identity.ordinary_servers)
        )
    )


async def read(
    deps: CallDeps, tenant_id: uuid.UUID, agent_id: str
) -> tuple[BetaManagedAgentsAgent, list[Server]]:
    """The agent and its outside servers now. Raises `AgentGone`."""
    sessions, scope = deps.upstream.sessions, agent_scope(agent_id, tenant_id)
    try:
        agent = await retrieve_agent(deps.changes.client, agent_id, scope=scope, records=sessions)
        if agent.archived_at is not None:
            raise AgentGone
        return agent, await _servers(deps, tenant_id, agent)
    except (anthropic.NotFoundError, ProviderError) as error:
        raise _gone(error) from error


async def _servers(
    deps: CallDeps, tenant_id: uuid.UUID, agent: BetaManagedAgentsAgent
) -> list[Server]:
    servers = outside_servers(agent, deps.settings)
    if servers and is_record(str(agent.id)):
        record = await _record(deps, tenant_id, str(agent.id))
        servers = outside_servers(agent, deps.settings, record)
    return servers


async def _record(deps: CallDeps, tenant_id: uuid.UUID, agent_id: str) -> AgentSpec:
    records, scope = SelfHostedAgents(deps.upstream.sessions), agent_scope(agent_id, tenant_id)
    return (await records.retrieve(scope, records.record_ref(scope, agent_id))).spec


async def change(
    deps: CallDeps,
    tenant_id: uuid.UUID,
    agent_id: str,
    decide: Callable[[BetaManagedAgentsAgent, list[Server]], Change],
) -> BetaManagedAgentsAgent:
    """Take servers out of the definition or put some back, as `decide` says of the agent as it
    is at that moment, so an edit made meanwhile is kept. Raises `AgentGone`."""
    sessions, client = deps.upstream.sessions, deps.changes.client
    scope = agent_scope(agent_id, tenant_id)

    async def apply(fresh: BetaManagedAgentsAgent) -> BetaManagedAgentsAgent:
        without, plus = decide(fresh, await _servers(deps, tenant_id, fresh))
        if not without and not plus:
            return fresh
        if is_record(agent_id):
            records = SelfHostedAgents(sessions)
            await records.update(
                scope,
                records.record_ref(scope, agent_id),
                _patch(await _record(deps, tenant_id, agent_id), without, plus),
                expected=Revision(local=fresh.version),
                key=str(uuid.uuid4()),
            )
            return await retrieve_agent(client, agent_id, scope=scope, records=sessions)
        payload = _payload(fresh, without, plus)
        return await update_agent(
            client,
            agent_id,
            version=fresh.version,
            payload=payload,
            scope=scope,
            records=sessions,
        )

    try:
        return await update_agent_with_version_retry(
            client, agent_id, apply, scope=scope, records=sessions
        )
    except (anthropic.NotFoundError, ProviderError) as error:
        raise _gone(error) from error


def _gone(error: anthropic.NotFoundError | ProviderError) -> Exception:
    missing = not isinstance(error, ProviderError) or error.category == "not_found"
    return AgentGone() if missing else error


def _payload(
    agent: BetaManagedAgentsAgent, without: Collection[str], plus: Sequence[Mapping[str, Any]]
) -> dict[str, object]:
    return {
        "mcp_servers": [
            *(
                server.model_dump(mode="json", exclude_none=True)
                for server in agent.mcp_servers
                if server.name not in without
            ),
            *(entry["server"] for entry in plus),
        ],
        "tools": [
            *(
                ma_tool_to_param(tool)
                for tool in agent.tools
                if tool.type != "mcp_toolset" or tool.mcp_server_name not in without
            ),
            *(toolset for entry in plus for toolset in entry["toolsets"]),
        ],
    }


def _patch(
    record: AgentSpec, without: Collection[str], plus: Sequence[Mapping[str, Any]]
) -> AgentPatch:
    kept = [server for server in record.mcp_servers or () if server.name not in without]
    back = [MCPConnection.model_validate(entry["record"]["server"]) for entry in plus]
    if record.tools is None:  # the host supplies its own
        return AgentPatch(mcp_servers=(*kept, *back))
    tools = [t for t in record.tools if t.kind != "mcp_toolset" or t.name not in without]
    more = [ToolSpec.model_validate(tool) for e in plus for tool in e["record"]["tools"]]
    return AgentPatch(mcp_servers=(*kept, *back), tools=(*tools, *more))
