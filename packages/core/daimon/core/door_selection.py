"""Select declared receiver reads for a personal session."""

from __future__ import annotations

import datetime as dt
import uuid
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TypeGuard, cast

from anthropic.types.beta import (
    BetaManagedAgentsAgent,
    BetaManagedAgentsCustomTool,
    BetaManagedAgentsMCPServerURLDefinition,
    BetaManagedAgentsMCPToolset,
)
from daimon.core import spaces
from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES
from daimon.core.call_place import CallPlace
from daimon.core.config import DoorServer, Settings
from daimon.core.door_registration import DoorRegistration, eligible_door_registrations
from daimon.core.mcp_identity import identity_relay_urls
from daimon.core.mcp_server_url import same_receiver_endpoint
from daimon.core.place_decision import Operation, Placed, decide_operation, rule_for
from daimon.core.session_snapshot import MaTool
from daimon.core.stores import agent_mcp_credentials, connector_tokens, mcp_oauth_flows
from daimon.core.tool_safety import ToolSafetyPolicy, operator_denied_key
from pydantic import BaseModel, TypeAdapter
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_SERVER: TypeAdapter[BetaManagedAgentsMCPServerURLDefinition] = TypeAdapter(
    BetaManagedAgentsMCPServerURLDefinition
)
_TOOL: TypeAdapter[MaTool] = TypeAdapter(MaTool)


@dataclass(frozen=True, slots=True)
class DoorRequest:
    settings: Settings = field(repr=False)
    candidates: tuple[DoorRegistration, ...]
    caller: CallPlace


@dataclass(frozen=True, slots=True)
class DoorChoice:
    registration: DoorRegistration
    reads: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class DoorConnections:
    names: frozenset[str]
    urls: frozenset[str]


def door_declaration(settings: Settings, registration: DoorRegistration) -> DoorServer | None:
    if registration not in eligible_door_registrations(settings):
        return None
    return next(
        (door for door in settings.mcp_identity.doors if door.name == registration.name), None
    )


def checked_door_arrays(
    *, servers: object, tools: object
) -> tuple[tuple[BetaManagedAgentsMCPServerURLDefinition, ...], tuple[MaTool, ...]]:
    try:
        if type(servers) not in (list, tuple) or type(tools) not in (list, tuple):
            raise ValueError
        checked_servers: list[BetaManagedAgentsMCPServerURLDefinition] = []
        for entry in cast("Sequence[object]", servers):
            raw = _plain(entry)
            if not isinstance(raw, dict) or raw.keys() != {"type", "name", "url"}:
                raise ValueError
            server = _SERVER.validate_python(raw, strict=True)
            if not _nonblank(server.name) or not _endpoint(server.url):
                raise ValueError
            checked_servers.append(server)

        checked_tools: list[MaTool] = []
        for entry in cast("Sequence[object]", tools):
            raw = _plain(entry)
            if not isinstance(raw, dict):
                raise ValueError
            fields = cast("dict[str, object]", raw)
            if fields.get("type") not in (
                "agent_toolset_20260401",
                "mcp_toolset",
                "custom",
            ):
                raise ValueError
            tool = _TOOL.validate_python(fields, strict=True)
            if isinstance(tool, BetaManagedAgentsMCPToolset):
                names = [config.name for config in tool.configs]
                if (
                    not _nonblank(tool.mcp_server_name)
                    or any(not _nonblank(name) for name in names)
                    or len(set(names)) != len(names)
                ):
                    raise ValueError
            elif isinstance(tool, BetaManagedAgentsCustomTool) and not _nonblank(tool.name):
                raise ValueError
            checked_tools.append(tool)
        return tuple(checked_servers), tuple(checked_tools)
    except (AttributeError, RecursionError, TypeError, ValueError):
        raise ValueError("invalid receiver array evidence") from None


def door_pair(
    choice: DoorChoice,
) -> tuple[BetaManagedAgentsMCPServerURLDefinition, BetaManagedAgentsMCPToolset]:
    name = choice.registration.name
    return (
        BetaManagedAgentsMCPServerURLDefinition.model_validate(
            {"type": "url", "name": name, "url": choice.registration.local_url}
        ),
        BetaManagedAgentsMCPToolset.model_validate(
            {
                "type": "mcp_toolset",
                "mcp_server_name": name,
                "default_config": {"enabled": False, "permission_policy": {"type": "always_ask"}},
                "configs": [
                    {"name": read, "enabled": True, "permission_policy": {"type": "always_ask"}}
                    for read in choice.reads
                ],
            }
        ),
    )


def door_pair_present(
    choice: DoorChoice,
    *,
    servers: Sequence[BetaManagedAgentsMCPServerURLDefinition],
    tools: Sequence[MaTool],
    tool_name: str,
) -> bool:
    try:
        checked_servers, checked_tools = checked_door_arrays(servers=servers, tools=tools)
    except ValueError:
        return False

    name = choice.registration.name
    matching_servers = [server for server in checked_servers if server.name == name]
    matching_toolsets = [
        tool
        for tool in checked_tools
        if isinstance(tool, BetaManagedAgentsMCPToolset) and tool.mcp_server_name == name
    ]
    if len(matching_servers) != 1 or len(matching_toolsets) != 1:
        return False
    (server,) = matching_servers
    (toolset,) = matching_toolsets
    selected = {config.name for config in toolset.configs}
    if tool_name not in selected or not selected.issubset(choice.reads):
        return False

    expected_server, expected_toolset = door_pair(
        DoorChoice(choice.registration, tuple(read for read in choice.reads if read in selected))
    )
    return (
        server == expected_server
        and toolset == expected_toolset
        and _plain(server) == _plain(expected_server)
        and _plain(toolset) == _plain(expected_toolset)
    )


async def door_connections(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID, account_id: uuid.UUID
) -> DoorConnections:
    revisions = await agent_mcp_credentials.list_credential_revisions(
        session, tenant_id=tenant_id, agent_id=agent_id
    )
    sign_ins = await mcp_oauth_flows.list_account_sign_ins(
        session, tenant_id=tenant_id, account_id=account_id
    )
    connector_urls = await connector_tokens.list_mount_token_urls(
        session, tenant_id=tenant_id, agent_id=agent_id, account_id=account_id
    )
    applicable = [entry for entry in sign_ins if entry.agent_id == agent_id]
    return DoorConnections(
        frozenset(entry.server_name for entry in applicable),
        connector_urls.union(
            (url for _, url, _ in revisions), (entry.mcp_server_url for entry in applicable)
        ),
    )


def door_conflicts(
    registration: DoorRegistration,
    *,
    saved: BetaManagedAgentsAgent,
    servers: Sequence[BetaManagedAgentsMCPServerURLDefinition],
    tools: Sequence[MaTool],
    connections: DoorConnections,
    hidden: frozenset[str] = frozenset(),
    vault_urls: Collection[str] = (),
) -> bool:
    try:
        saved_servers, saved_tools = _agent_arrays(saved)
        effective_servers, effective_tools = checked_door_arrays(servers=servers, tools=tools)
    except ValueError:
        return True

    ordinary_servers = (*saved_servers, *effective_servers)
    names = set(connections.names | hidden)
    names.update(server.name for server in ordinary_servers)
    names.update(
        tool.mcp_server_name
        for tool in (*saved_tools, *effective_tools)
        if isinstance(tool, BetaManagedAgentsMCPToolset)
    )
    if registration.name in names:
        return True
    urls = connections.urls.union(vault_urls, (server.url for server in ordinary_servers))
    return any(
        same_receiver_endpoint(address, url) is not False
        for address in (registration.local_url, registration.upstream_url)
        for url in urls
    )


async def placed_doors(
    sessions: async_sessionmaker[AsyncSession],
    request: DoorRequest,
    *,
    agent: BetaManagedAgentsAgent,
    policy: ToolSafetyPolicy,
    clock: Callable[[], dt.datetime],
) -> tuple[DoorChoice, ...]:
    if not request.candidates:
        return ()
    eligible = eligible_door_registrations(request.settings)
    declarations = {door.name: door for door in request.settings.mcp_identity.doors}
    requested = [
        (registration, declaration)
        for registration in eligible
        if registration in request.candidates
        and (declaration := declarations[registration.name]).channel_scoped is False
        and any(kind == "read" for _, kind in declaration.door.tools)
    ]
    public_url = request.settings.mcp.public_url
    if not requested or public_url is None or not _personal_caller(request.caller):
        return ()
    if (
        not {"id", "name", "version"} <= agent.model_fields_set
        or not _nonblank(agent.id)
        or agent.id.startswith(DAIMON_ID_PREFIXES)
        or not _nonblank(agent.name)
        or type(agent.version) is not int
    ):
        return ()
    try:
        servers, _ = _agent_arrays(agent)
    except ValueError:
        return ()
    if identity_relay_urls((server.url for server in servers), public_url=str(public_url)):
        return ()

    choices: list[DoorChoice] = []
    for registration, declaration in requested:
        if agent.name not in declaration.agents:
            continue
        name = registration.name
        decision = await decide_operation(
            sessions,
            request.caller,
            Operation(agent.id, name, registration.local_url, listing=True),
            clock=clock,
        )
        if (
            not isinstance(decision, Placed)
            or decision.classification != "space"
            or decision.standing != "member"
            or decision.all_readers_internal is not True
            or len(decision.spaces) != 1
        ):
            continue
        (space,) = decision.spaces
        if space.name == spaces.WORKSPACE or name not in space.servers:
            continue
        reads = tuple(
            tool
            for tool, kind in declaration.door.tools
            if kind == "read" and _read_permitted(decision, policy, name, tool)
        )
        if reads:
            choices.append(DoorChoice(registration, reads))
    return tuple(choices)


def _nonblank(value: object) -> TypeGuard[str]:
    return type(value) is str and bool(value) and value == value.strip()


def _endpoint(value: object) -> bool:
    return _nonblank(value) and same_receiver_endpoint(value, value) is True


def _plain(value: object) -> object:
    if isinstance(value, BaseModel):
        fields: dict[str, object] = {
            name: getattr(value, name)
            for name in value.model_fields_set & type(value).model_fields.keys()
        }
        fields.update(value.model_extra or {})
        return _plain(fields)
    if isinstance(value, Mapping):
        plain: dict[str, object] = {}
        for key, child in cast("Mapping[object, object]", value).items():
            if type(key) is not str:
                raise ValueError
            plain[key] = _plain(child)
        return plain
    if type(value) is list:
        return [_plain(item) for item in cast("list[object]", value)]
    if value is None or type(value) in (str, bool, int, float):
        return value
    raise ValueError


def _agent_arrays(
    agent: BetaManagedAgentsAgent,
) -> tuple[tuple[BetaManagedAgentsMCPServerURLDefinition, ...], tuple[MaTool, ...]]:
    if (
        not {"mcp_servers", "tools"} <= agent.model_fields_set
        or type(agent.mcp_servers) is not list
        or type(agent.tools) is not list
    ):
        raise ValueError("invalid receiver array evidence")
    return checked_door_arrays(servers=agent.mcp_servers, tools=agent.tools)


def _personal_caller(caller: CallPlace) -> bool:
    return (
        caller.entry == "turn"
        and caller.platform == "discord"
        and caller.kind == "channel"
        and isinstance(caller.person, uuid.UUID)
        and _nonblank(caller.asker_user_id)
        and _nonblank(caller.room_id)
        and _nonblank(caller.thread_id)
        and caller.room_id != caller.thread_id
        and caller.public_thread is True
        and caller.attended is True
        and caller.routine_id is None
        and caller.reach is False
        and caller.held in (None, caller.room_id)
    )


def _read_permitted(decision: Placed, policy: ToolSafetyPolicy, server: str, tool: str) -> bool:
    key = f"{server}/{tool}"
    if (
        operator_denied_key(policy, server_name=server, tool_name=tool) is not None
        or policy.effects.get(key, policy.effects.get(server)) == "write"
    ):
        return False
    return all(
        restriction is None or restriction.rule not in ("ask", "deny")
        for restriction in (rule_for(decision, key), rule_for(decision, f"{server}/*"))
    )
