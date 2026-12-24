"""Plan a server move: what each agent, saved rule and Space becomes, and what stops it."""

from __future__ import annotations

import re
import uuid
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field, replace

from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsMCPToolset
from daimon.adapters.cli.runtime import CliRuntime
from daimon.core.agent_record_facts import agent_facts
from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES
from daimon.core.anthropic_guard import anthropic_configured
from daimon.core.config import DoorServer, McpIdentitySettings
from daimon.core.db import read_only_snapshot
from daimon.core.defaults import ma_index
from daimon.core.door_registration import DoorRegistration, eligible_door_registrations
from daimon.core.door_selection import agent_arrays
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_identity import identity_relay_urls, relay_url
from daimon.core.mcp_server_url import same_mcp_url, same_receiver_endpoint
from daimon.core.observability import redact_text
from daimon.core.relay_scope import scoped_relay_names
from daimon.core.stores.agent_mcp_credentials import list_connection_metadata
from daimon.core.stores.agent_tool_rules import StoredAgentToolRule, rule_writer_space
from daimon.core.stores.selfhosted_resources import list_live_agent_records
from daimon.core.stores.tenants import tenant_by_workspace
from daimon.core.tool_safety import (
    ToolSafetyPolicy,
    operator_denied_key,
)
from mux.contracts.ids import Provider
from mux.contracts.resources import Agent, MCPConnection
from mux.drivers.anthropic import AGENT_TOOLS_NAMESPACE, MCPToolset, agent_tools
from mux.drivers.selfhosted import agent_tool_policy
from mux.profiles import DAIMON_RECORD_PROVIDERS, MANAGED_AGENTS, backend_profile, get_profile
from sqlalchemy.ext.asyncio import AsyncSession

from .names import Hit, Name, Table, tool_name
from .swap_reach import Reach, compare_reach
from .swap_report import (
    AgentSnapshot,
    IncompleteSwapRead,
    ProjectedRules,
    RoomResult,
    RuleMove,
    RulePlace,
    SwapReport,
    SwitchedOff,
    prepare_swap,
    project_rules,
    read_projection,
    resolve_rooms,
    successor_for,
)
from .swap_spaces import SpacePlan, plan_spaces

_UNSAID = "Another old server may provide this tool. Switch it on or off by name first."
_URL = re.compile(r"(?i)\b[a-z][a-z0-9+.-]*://\S+")


def safe(line: str) -> str:
    printable = "".join(char if char.isprintable() else " " for char in line)
    return _URL.sub("[address]", redact_text(printable))


def _addresses(
    settings: McpIdentitySettings,
    root: str,
    agents: Sequence[BetaManagedAgentsAgent],
    sources: list[str],
) -> dict[str, tuple[str, ...]]:
    """Each old server's own address and its relay address, from its registration."""
    registered = {server.name: server.url for server in settings.ordinary_servers}
    addresses: dict[str, tuple[str, ...]] = {}
    for name in sources:
        if name not in registered:
            raise IncompleteSwapRead(
                f"Keep {name} in DAIMON_MCP_IDENTITY__SERVERS until every agent has moved."
            )
        addresses[name] = registered[name], relay_url(root, name)
    for entry in (entry for agent in agents for entry in agent.mcp_servers):
        if entry.name in addresses and not _at(entry.url, addresses[entry.name]):
            raise IncompleteSwapRead(
                f"An agent uses {entry.name} at an address that is not in its registration."
            )
    return addresses


def _at(url: str, addresses: Iterable[str]) -> bool:
    return any(same_mcp_url(url, address) for address in addresses)


def _place(row: StoredAgentToolRule) -> str:
    space = f" Space {row.space_id}" if row.space_id else ""
    return f"agent {row.agent_id}{space} room {row.channel_id or 'all'}"


def _setting(row: StoredAgentToolRule) -> str:
    return f"{row.tool_key}={row.rule or 'cleared'}/{row.scope}"


@dataclass(frozen=True)
class ConnectionPlan:
    agent_id: str | None
    kind: str
    name: str | None
    matched: tuple[str, ...]
    receiver_conflict: bool
    lines: tuple[str, ...]
    review: bool


async def _connections(
    session: AsyncSession,
    report: SwapReport,
    registration: DoorRegistration,
    addresses: dict[str, tuple[str, ...]],
    by_id: dict[str, BetaManagedAgentsAgent],
) -> tuple[tuple[ConnectionPlan, ...], dict[str, frozenset[str]]]:
    owners = {
        derive_agent_uuid(tenant_id=report.tenant_id, ma_agent_id=agent.id): agent
        for agent in report.inventory.agents
    }
    records = await list_connection_metadata(session, tenant_id=report.tenant_id)
    matches = {
        url: tuple(sorted(name for name, known in addresses.items() if _at(url, known)))
        for url in {record[3] for record in records}
    }
    known = {agent.id: set(addresses).union(agent.source_names) for agent in owners.values()}
    for item in report.outcomes:
        row = item.source
        if row.agent_id in known:
            known[row.agent_id].add(row.tool_key.partition("/")[0])
    for owner, _, name, url in records:
        agent = owners.get(owner)
        if agent is not None and name and matches[url]:
            known[agent.id].add(name)

    aliases: dict[str, frozenset[str]] = {}
    for saved in owners.values():
        bound = {entry.name for entry in by_id[saved.id].mcp_servers}
        unrelated = bound.difference(saved.source_names)
        aliases[saved.id] = frozenset(known[saved.id] - unrelated)

    endpoints = (registration.local_url, registration.upstream_url)
    plans: list[ConnectionPlan] = []
    for owner, kind, name, url in records:
        matched = matches[url]
        agent = owners.get(owner)
        who = (
            f"Agent {agent.name} ({agent.id})"
            if agent is not None
            else f"Unknown or inactive agent {owner}"
        )
        prefix = f"{who} saved {kind}"
        conflict = name == registration.name or any(
            same_receiver_endpoint(url, endpoint) is not False for endpoint in endpoints
        )
        lines: list[str] = []
        if conflict:
            lines.append(f"{prefix} conflicts with {registration.name}")
        review = conflict
        if matched:
            lines.append(f"{prefix} for {', '.join(matched)} stays unused")
        elif name and name in (addresses if agent is None else aliases[agent.id]):
            lines.append(f"{prefix} uses an old server name at another address")
            review = True
        plans.append(
            ConnectionPlan(
                agent.id if agent is not None else None,
                kind,
                name,
                matched,
                conflict,
                tuple(lines),
                review,
            )
        )
    return tuple(plans), aliases


def _operator(
    policy: ToolSafetyPolicy, sources: set[str], door: DoorServer, names: Table
) -> tuple[list[str], bool]:
    lines: list[str] = []
    review = False
    tools = dict(door.door.tools)
    restrictions = {("deny", key) for key in policy.denied}
    restrictions.update(("write", key) for key, value in policy.effects.items() if value == "write")
    for kind, key in sorted(restrictions):
        server, separator, _ = key.partition("/")
        if server not in sources:
            continue
        prefix = f"Operator {kind} {key}"
        if separator:
            new = successor_for(key, names).new
            if new is None or new not in tools:
                lines.append(f"{prefix} has no declared successor")
                review = True
                continue
            target = f"{door.name}/{new}"
            covered = operator_denied_key(policy, server_name=door.name, tool_name=new) is not None
            if kind == "write":
                covered |= policy.effects.get(target, policy.effects.get(door.name)) == "write"
        else:
            target = door.name
            covered = target in policy.denied
            if kind == "write":
                covered |= policy.effects.get(target) == "write" and all(
                    policy.effects.get(f"{target}/{tool}", "write") == "write"
                    or operator_denied_key(policy, server_name=target, tool_name=tool) is not None
                    for tool in tools
                )
        status = "covered" if covered else "uncovered"
        lines.append(f"{prefix} -> {target} {status}")
        review |= not covered
    return lines, review


@dataclass(frozen=True)
class ResolvedMove:
    move: RuleMove
    rows: tuple[StoredAgentToolRule, ...]
    rooms: tuple[RoomResult, ...]
    operator_denial: str | None
    clash: bool


def _resolve_move(
    report: SwapReport,
    move: RuleMove,
    projected: ProjectedRules,
    spaces: SpacePlan,
    platform: str,
    policy: ToolSafetyPolicy,
) -> ResolvedMove:
    rooms = resolve_rooms(report, move, projected, spaces.routing, platform, spaces.placements)
    evidence = tuple(row for room in rooms for row in room.evidence)
    rows = tuple(dict.fromkeys((*move.sources, *move.existing, *evidence)))
    clash = False
    denied = None
    if move.reason is None:
        # Whether a restriction still holds everywhere is `compare_reach`'s to say.
        clash = not rooms or any(room.place.agent_id is None for room in rooms)
        server, _, tool = move.tool_key.partition("/")
        denied = operator_denied_key(policy, server_name=server, tool_name=tool)
        if denied is not None:
            clash |= any(row.rule != "deny" for row in move.sources)
    return ResolvedMove(move, rows, rooms, denied, clash)


def _where(place: RulePlace) -> str:
    where = f"room {place.room}" if place.room is not None else "workspace"
    if place.space is None:
        return where
    space = f"Space {place.space}"
    return space if place.room is None else f"{where} in {space}"


def _move_line(decision: ResolvedMove) -> str:
    move = decision.move
    inputs = ", ".join(f"{_place(row)} {_setting(row)}" for row in decision.rows)
    if move.reason:
        result = f"blocked. {move.reason}"
    elif move.target is not None:
        rule = move.target.rule
        revision = move.target.expected_revision
        result = f"would save {rule.rule}/{rule.scope} expected revision {revision}"
    else:
        held = next(row for row in move.existing if row.tool_key == move.tool_key)
        result = f"already saved {held.rule}/{held.scope} revision {held.revision}"
    if move.reason is None:
        if not decision.rooms:
            result += ", destination placement needs review"
        for room in decision.rooms:
            place = room.place
            where = _where(place)
            winner = room.rule
            if place.agent_id is None:
                result += f", calling agent needs review in {where}"
            elif winner is None and all(row.rule == "allow" for row in move.sources):
                result += f", no saved rule in effect in {where} for {place.agent_id}"
            elif winner is None:
                result += f", destination placement needs review in {where}"
            else:
                setting = f"{winner.rule}/{winner.scope}"
                result += f", effective saved {setting} in {where} for {place.agent_id}"
        if decision.operator_denial is not None:
            result += f", operator deny {decision.operator_denial}"
    label = "Clash" if decision.clash else "Rule"
    return f"{label} {inputs} -> {move.tool_key} {result}"


def _toolsets(agent: BetaManagedAgentsAgent, record: Agent | None) -> list[MCPToolset]:
    _, tools = agent_arrays(agent)
    found = [
        MCPToolset.model_validate(tool.model_dump(mode="json", exclude_unset=True))
        for tool in tools
        if isinstance(tool, BetaManagedAgentsMCPToolset)
    ]
    if record is None:
        return found
    extensions = [
        entry for entry in record.spec.extensions or () if entry.namespace == AGENT_TOOLS_NAMESPACE
    ]
    if len(extensions) > 1:
        raise ValueError("Ambiguous native toolsets.")
    for extension in extensions:
        native = agent_tools(extension)
        found.extend(tool for tool in native.tools if isinstance(tool, MCPToolset))
    return found


async def _switched_off(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agents: Sequence[BetaManagedAgentsAgent],
    addresses: dict[str, tuple[str, ...]],
    door: DoorServer,
    names: Table,
) -> tuple[SwitchedOff, tuple[str, ...]]:
    """The denies that carry toolset settings over, and notes for skipped settings.

    The receiver's own toolset is written for each session, so what the old one switched off
    has to become a rule. A per-tool `always_ask` or `always_allow` holds nothing back: the
    host sets both itself for every session.
    """
    found: list[tuple[StoredAgentToolRule, Name]] = []
    notes: list[str] = []
    destination_tools = tuple(tool for tool, _ in door.door.tools)
    for agent in agents:
        old = {
            server.name: server.url
            for server in agent.mcp_servers
            if any(_at(server.url, known) for known in addresses.values())
        }
        if not old or agent.id.startswith(DAIMON_ID_PREFIXES):
            continue
        space = await rule_writer_space(session, tenant_id=tenant_id, agent_id=agent.id)
        toolsets = [
            (
                tool.mcp_server_name,
                tool.default_config.enabled if tool.default_config else None,
                {config.name: config.enabled for config in tool.configs or ()},
            )
            for tool in _toolsets(agent, None)
            if tool.mcp_server_name in old
        ]
        on = {
            successor_for(f"{name}/{tool}", names).new
            for name, _, switches in toolsets
            for tool, switch in switches.items()
            if switch
        }
        all_off = all(default is False for _, default, _ in toolsets)
        denied: set[str | None] = set()
        skipped: list[StoredAgentToolRule] = []
        for name, default, switches in toolsets:
            off: list[tuple[str, Name | None]] = []
            for tool, switch in switches.items():
                if switch is not False:
                    continue
                if tool in names.off_to:
                    off.append((tool, Name(names.off_to[tool])))
                elif tool in names.gone:
                    off.append((tool, None))
                else:
                    off.append((tool, successor_for(f"{name}/{tool}", names)))
            if default is False:
                # A tool that no old server switches on is off. One switched on under any of its
                # old names stays on, unless another of them is switched off by name above.
                off.extend(
                    (tool, Name(tool) if all_off else Name(None, _UNSAID))
                    for tool in destination_tools
                    if tool not in on
                )
            for tool, successor in off:
                row = StoredAgentToolRule(
                    tenant_id=tenant_id,
                    space_id=space,
                    agent_id=agent.id,
                    agent_name=agent.name,
                    tool_key=f"{name}/{tool}",
                    channel_id=None,
                    server_url=old[name],
                    rule="deny",
                    scope="chat",
                    revision=0,
                    set_by="toolset",
                    set_at=agent.updated_at,
                )
                if successor is None:
                    skipped.append(row)
                else:
                    found.append((row, successor))
                    denied.add(successor.new)
        if denied.issuperset(destination_tools):
            continue
        for row in skipped:
            detail = names.gone[row.tool_key.partition("/")[2]]
            if not detail.endswith((".", "!", "?")):
                detail += "."
            notes.append(
                f"{_place(row)} {_setting(row)}. "
                f"The switched-off setting does not carry over. {detail} "
                "Switch off by name any tool on the new server that does the same job."
            )
    return tuple(found), tuple(notes)


@dataclass(frozen=True)
class AliasPlan:
    name: str
    url: str | None
    source: bool
    destination: bool
    toolsets: tuple[MCPToolset, ...]
    connection: MCPConnection | None = field(repr=False)
    permissions: tuple[tuple[str, str], ...]
    lines: tuple[str, ...]
    review: bool


@dataclass(frozen=True)
class AgentPlan:
    saved: AgentSnapshot
    agent: BetaManagedAgentsAgent = field(repr=False)
    backend: str
    qualifiers: frozenset[str]
    aliases: tuple[AliasPlan, ...]
    prompts: tuple[Hit, ...]
    replacement: str | None = field(repr=False)
    lines: tuple[str, ...]
    review: bool


@dataclass(frozen=True)
class SwapPlan:
    registration: DoorRegistration
    addresses: tuple[tuple[str, tuple[str, ...]], ...]
    report: SwapReport
    agents: tuple[AgentPlan, ...]
    spaces: SpacePlan
    connections: tuple[ConnectionPlan, ...]
    registration_issues: tuple[str, ...]
    operator_lines: tuple[str, ...]
    moves: tuple[ResolvedMove, ...]
    switched_off_notes: tuple[str, ...]
    stops: tuple[str, ...]
    """Agents that would be held back less, or could not use the receiver at all."""
    review: bool


def _mcp_policy_keys(provider: Provider) -> frozenset[str]:
    """The connection settings the provider's own MCP tool takes, as its profile declares."""
    return frozenset(get_profile(backend_profile(provider)).mcp_policy_keys)


def _provider_permissions(
    provider: Provider, connection: MCPConnection, prefix: str
) -> tuple[list[str], list[tuple[str, str]]]:
    """Describe neutral provider settings without invoking the harness compiler."""
    policy = connection.tool_policy
    lines: list[str] = []
    permissions: list[tuple[str, str]] = []
    name = connection.name
    recognized = _mcp_policy_keys(provider)
    if "required" in recognized and "required" in policy:
        required = policy["required"]
        if isinstance(required, bool):
            lines.append(f"{prefix} required {required}")
        else:
            lines.append(f"{prefix} has an invalid required flag")
    if "allowed_tools" in policy and "allowed_tools" in recognized:
        allowed = policy["allowed_tools"]
        lines.append(f"{prefix} has a tool allowlist")
        if isinstance(allowed, list) and all(isinstance(item, str) and item for item in allowed):
            permissions.append((f"{name}/*", "deny"))
            for item in allowed:
                if isinstance(item, str) and tool_name(item):
                    permissions.append((f"{name}/{item}", "allowed"))
                else:
                    lines.append(f"{prefix} has an unrecognized allowlist entry")
        else:
            lines.append(f"{prefix} has an invalid tool allowlist")
    if set(policy) - recognized:
        lines.append(f"{prefix} has unsupported provider settings")
    return lines, permissions


def _plan_alias(
    *,
    who: str,
    name: str,
    url: str | None,
    source: bool,
    destination: bool,
    tools: tuple[MCPToolset, ...],
    record: Agent | None,
) -> AliasPlan:
    lines: list[str] = []
    permissions: list[tuple[str, str]] = []
    review = False
    if url is None and tools:
        lines.append(f"{who} orphan toolset {name}")
        review = True
    for tool in tools:
        prefix = f"{who} toolset {name}"
        default = tool.default_config
        enabled = default.enabled if default else None
        policy = default.permission_policy if default else None
        permission = policy.type if policy else "unspecified"
        lines.append(f"{prefix} default {enabled} {permission}")
        # On or off becomes a rule (`_switched_off`); left unsaid, nobody can tell which.
        review |= enabled is None
        configs = tool.configs or []
        if len({config.name for config in configs}) != len(configs):
            raise ValueError("Duplicate tool configuration.")
        for config in configs:
            if not config.name.strip():
                raise ValueError("Blank tool configuration.")
            own = config.permission_policy
            permission = own.type if own else "inherit"
            lines.append(f"{prefix}/{config.name} {config.enabled} {permission}")

    connection: MCPConnection | None = None
    implicit = False
    if record is not None:
        spec = record.spec
        connection = next((c for c in spec.mcp_servers or () if c.name == name), None)
        if connection is not None:
            prefix = f"{who} connection {name}"
            if connection.credential_ref is not None:
                lines.append(f"{prefix} has a credential reference")
                review = True
            if connection.transport != "streamable_http":
                lines.append(f"{prefix} transport {connection.transport}")
                review = True
            if spec.model.provider == "selfhosted":
                selected = tuple(
                    item
                    for item in spec.tools or ()
                    if item.kind == "mcp_toolset" and item.name == name
                )
                subset = spec.model_copy(update={"tools": selected, "mcp_servers": (connection,)})
                compiled = agent_tool_policy(subset)
                if not tools and not spec.extensions:
                    default_permission = compiled.get(f"{name}/*", "auto")
                    lines.append(f"{who} implicit toolset {name} default {default_permission}")
                    implicit = True
                    review = True
                if connection.tool_policy:
                    if "allowed_tools" in connection.tool_policy:
                        lines.append(f"{prefix} has a tool allowlist")
                    permissions.extend(
                        (key, value)
                        for key, value in sorted(compiled.items())
                        if key.startswith(f"{name}/")
                    )
            else:
                details, provider_permissions = _provider_permissions(
                    spec.model.provider, connection, prefix
                )
                lines.extend(details)
                permissions.extend(provider_permissions)
            review |= bool(connection.tool_policy)
            for key, value in permissions:
                lines.append(f"{who} connection {key} {value}")

    if url is not None and len(tools) != 1 and not implicit:
        # A provider whose own MCP tool carries the connection's settings compiles the
        # connection as the toolset, so such a record needs no separate toolset.
        native_connection = (
            record is not None
            and bool(_mcp_policy_keys(record.spec.model.provider))
            and connection is not None
            and not tools
        )
        if not native_connection:
            lines.append(f"{who} expected one toolset for {name}")
            review = True

    return AliasPlan(
        name,
        url,
        source,
        destination,
        tools,
        connection,
        tuple(permissions),
        tuple(lines),
        review,
    )


def _plan_agent(
    saved: AgentSnapshot,
    agent: BetaManagedAgentsAgent,
    record: Agent | None,
    report: SwapReport,
    qualifiers: frozenset[str],
    door: DoorServer,
    names: Table,
    public_url: str,
    unscoped: frozenset[str],
) -> AgentPlan:
    who = f"Agent {saved.name} ({saved.id}) v{saved.revision}"
    bindings = {server.name: server.url for server in agent.mcp_servers}

    source = ", ".join(saved.source_names)
    action = f"would move {source} to {door.name}" if source else "no old connection"
    lines = [f"{who} {action}"]
    review = False
    if any(item.agent_id == saved.id for item in report.inventory.attachment_collisions):
        lines.append(f"{who} blocked. {door.name} is at another address")
        review = True
    if source and saved.name not in door.agents:
        lines.append(f"{who} blocked. {door.name} does not list this agent")
        review = True
    if source and record is not None:
        if record.spec.model.provider in DAIMON_RECORD_PROVIDERS:
            lines.append(f"{who} blocked. This command can only move Claude agents")
        else:
            lines.append(f"{who} blocked. {door.name} cannot serve an agent Daimon holds itself")
        review = True
    if source and not saved.destination_names:
        staying = tuple(url for name, url in bindings.items() if name not in saved.source_names)
        blocked = scoped_relay_names(staying, public_url=public_url, unscoped=unscoped)
        if blocked:
            for name in blocked:
                lines.append(
                    f"{who} blocked. Relay {name} keeps {door.name} off this agent. "
                    "Its entry is channel-scoped or missing"
                )
            review = True
        else:
            count = len(identity_relay_urls(staying, public_url=public_url))
            if count:
                lines.append(f"{who} keeps {count} signed relays beside {door.name}")
    for name in saved.destination_names:
        lines.append(f"{who} receiver endpoint already saved as {name}")
        review = True

    declared = dict(door.door.tools)
    matcher = Table(
        servers={key: value for key, value in names.servers.items() if key in qualifiers},
        renames=names.renames,
        gone=names.gone,
        after_server=names.after_server,
        qualifiers=qualifiers,
        qualified_tools=declared,
    )
    original = agent.system or ""
    prompts = tuple(matcher.hits(who, original))
    needs_wording = False
    for hit in prompts:
        if not source:
            lines.append(f"{who} prompt {hit.old} stays. This agent has no old connection")
        elif hit.new is not None and hit.new in declared:
            lines.append(f"{who} prompt {hit.old} would become {hit.new}")
        else:
            why = hit.say or "Undeclared tool."
            lines.append(f"{who} prompt {hit.old} needs review. {why}")
            needs_wording = True
    review |= needs_wording
    replacement = None if needs_wording else matcher.reword(original)

    available: dict[str, list[MCPToolset]] = {}
    for tool in _toolsets(agent, record):
        name = tool.mcp_server_name
        if not name.strip():
            raise ValueError("Blank toolset name.")
        available.setdefault(name, []).append(tool)
    relevant = qualifiers | set(saved.destination_names) | {door.name}
    selected = (set(bindings) | set(available)) & relevant
    selected.update(set(available) - set(bindings))
    aliases: list[AliasPlan] = []
    for name in sorted(selected):
        alias = _plan_alias(
            who=who,
            name=name,
            url=bindings.get(name),
            source=name in saved.source_names,
            destination=name in saved.destination_names or name == door.name,
            tools=tuple(available.get(name, ())),
            record=record,
        )
        aliases.append(alias)
        lines.extend(alias.lines)
        review |= alias.review
    return AgentPlan(
        saved,
        agent,
        # Without a Daimon-held record the agent came from the Managed Agents index.
        MANAGED_AGENTS.provider if record is None else record.spec.model.provider,
        qualifiers,
        tuple(aliases),
        prompts,
        replacement,
        tuple(lines),
        review,
    )


def _unserved(
    agents: Sequence[AgentSnapshot], spaces: SpacePlan, reach: Reach, receiver: str
) -> tuple[str, ...]:
    """Moving agents that would be left with nothing in place of the old server."""
    attached = any(space.receiver_present for space in spaces.named)
    why = (
        f"It could use none of the reads of {receiver}"
        if attached
        else f"No Space attaches {receiver}"
    )
    return tuple(
        f"Agent {agent.name} ({agent.id}) v{agent.revision} blocked. {why}"
        for agent in agents
        if agent.source_names and agent.id in reach.without_reads
    )


def render_plan(plan: SwapPlan, *, dry_run: bool = True) -> tuple[list[str], int]:
    """Print completed decisions without inspecting any additional records."""
    lines = ["Dry run. Nothing was written." if dry_run else "The plan:", "For new threads"]
    lines.extend(plan.operator_lines)
    lines.extend(_move_line(move) for move in plan.moves)
    counts = Counter(item.status for item in plan.report.outcomes)
    for item in plan.report.outcomes:
        if item.status in ("proposed", "already_saved"):
            continue
        row = item.source
        detail = " ".join(filter(None, (item.reason, item.successor.say)))
        lines.append(f"{_place(row)} {_setting(row)} left ({item.status}) {detail}".rstrip())
    lines.extend(plan.switched_off_notes)
    lines.extend(plan.stops)
    lines.extend(plan.registration_issues)
    for agent in plan.agents:
        lines.extend(agent.lines)
    lines.extend(sorted(line for connection in plan.connections for line in connection.lines))
    lines.extend(plan.spaces.lines)
    moved, saved = counts["proposed"], counts["already_saved"]
    total = len(plan.report.outcomes)
    lines.append(
        f"Would move {moved} + already saved {saved} + left {total - moved - saved} "
        f"= {total} source rows"
    )
    return [safe(line) for line in lines], int(plan.review)


async def build_plan(rt: CliRuntime, sources: list[str], target: str, names: Table) -> SwapPlan:
    settings = rt.settings
    root = settings.mcp.public_url
    door = next((d for d in settings.mcp_identity.doors if d.name == target), None)
    if root is None or door is None:
        raise IncompleteSwapRead("Choose a configured signed receiver.")
    registration = DoorRegistration.from_declaration(door, root)
    if (
        registration is None
        or not door.agents
        or registration not in eligible_door_registrations(settings)
    ):
        raise IncompleteSwapRead("Choose an eligible signed receiver.")
    workspaces = tuple(door.workspaces or ())
    if len(workspaces) != 1:
        raise IncompleteSwapRead("Choose a signed receiver that serves one workspace.")
    platform, _, external_id = workspaces[0].partition(":")
    async with read_only_snapshot(rt.sessionmaker) as session:
        tenant = await tenant_by_workspace(session, platform=platform, external_id=external_id)
        if tenant is None:
            raise IncompleteSwapRead("The receiver belongs to another workspace.")
        if tenant.archived_at is not None or tenant.retired_at is not None:
            raise IncompleteSwapRead("The workspace is not active.")

        agents: list[BetaManagedAgentsAgent] = []
        hosted = anthropic_configured(rt.anthropic)
        if hosted:
            agents = await ma_index.list_agents_by_tenant(rt.anthropic, tenant_id=tenant.id)
        records = await list_live_agent_records(session, tenant_id=tenant.id)
        local = {record.ref.id: record for record in records}
        agents.extend(agent_facts(record, tenant_id=str(tenant.id)) for record in records)
        for agent in agents:
            if not agent.name.strip() or agent.version < 1:
                raise ValueError("Invalid agent identity.")
            agent_arrays(agent)
        addresses = _addresses(settings.mcp_identity, str(root), agents, sources)
        request, inventory = prepare_swap(
            tenant_id=tenant.id,
            agents=agents,
            source_urls=tuple(url for known in addresses.values() for url in known),
            destination=door,
            public_url=str(root),
            names=names,
        )
        inventory = replace(inventory, hosted=hosted)
        switched_off, switched_off_notes = await _switched_off(
            session,
            tenant_id=tenant.id,
            agents=agents,
            addresses=addresses,
            door=door,
            names=names,
        )
        report = await read_projection(session, request, inventory, switched_off)
        for row in report.saved_rules:
            bound = addresses.get(row.tool_key.partition("/")[0])
            if bound is not None and not _at(row.server_url, bound):
                raise IncompleteSwapRead("A saved source name has another address.")
        requested = frozenset(sources)
        by_id = {agent.id: agent for agent in agents}
        connections, aliases = await _connections(session, report, registration, addresses, by_id)
        plans = tuple(
            _plan_agent(
                saved,
                by_id[saved.id],
                local.get(saved.id),
                report,
                aliases[saved.id],
                door,
                names,
                str(root),
                settings.mcp_identity.unscoped_names,
            )
            for saved in inventory.agents
        )
        # Space settings use the same per-agent names as prompts and saved connections.
        spaces = await plan_spaces(
            session,
            report,
            door,
            requested,
            aliases,
            rt.deployment_default.agent_name,
        )
        operator_sources = set(requested)
        for plan in plans:
            operator_sources.update(plan.qualifiers)
        for item in report.outcomes:
            operator_sources.add(item.source.tool_key.partition("/")[0])
        for connection in connections:
            if connection.matched and connection.name:
                operator_sources.add(connection.name)
        operator_lines, operator_review = _operator(
            settings.tool_safety, operator_sources, door, names
        )
        counts = Counter(saved.name for saved in inventory.agents)
        registration_issues = tuple(
            f"Registered agent {name} has {counts[name]} active matches"
            for name in sorted(set(door.agents))
            if counts[name] != 1
        )
        if door.channel_scoped:
            registration_issues += (
                f"{door.name} serves no one until its entry sets channel_scoped to false",
            )
        if platform != "discord":
            registration_issues += (f"{door.name} serves no one outside Discord yet",)
        projected = project_rules(report)
        reach = compare_reach(
            report, projected, spaces, door, settings.tool_safety, tenant.platform
        )
        unserved = _unserved(inventory.agents, spaces, reach, door.name)
        moves = tuple(
            _resolve_move(
                report,
                move,
                projected,
                spaces,
                tenant.platform,
                settings.tool_safety,
            )
            for move in report.moves
        )
        review = (
            bool(registration_issues)
            or operator_review
            or spaces.review
            or any(plan.review for plan in plans)
            or any(connection.review for connection in connections)
            or any(move.clash or move.move.reason is not None for move in moves)
            or bool(reach.looser)
            or bool(unserved)
            or any(item.status in {"unmapped", "blocked"} for item in report.outcomes)
        )
        return SwapPlan(
            registration=registration,
            addresses=tuple(sorted(addresses.items())),
            report=report,
            agents=plans,
            spaces=spaces,
            connections=connections,
            registration_issues=registration_issues,
            operator_lines=tuple(operator_lines),
            moves=moves,
            switched_off_notes=switched_off_notes,
            stops=(*reach.looser, *unserved),
            review=review,
        )
