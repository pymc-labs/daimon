"""Plan a server move: what each agent, saved rule and Space becomes, and what stops it."""

from __future__ import annotations

import re
import uuid
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field

from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsMCPToolset
from daimon.adapters.cli.runtime import CliRuntime
from daimon.core.agent_record_facts import agent_facts
from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES
from daimon.core.anthropic_guard import anthropic_configured
from daimon.core.config import DoorServer
from daimon.core.db import read_only_snapshot
from daimon.core.defaults import ma_index
from daimon.core.door_registration import DoorRegistration, eligible_door_registrations
from daimon.core.door_selection import agent_arrays
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_identity import identity_relay_urls
from daimon.core.mcp_server_url import canonical_mcp_url, same_mcp_url, same_receiver_endpoint
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent_version
from daimon.core.observability import redact_text
from daimon.core.stores.agent_mcp_credentials import list_connection_metadata
from daimon.core.stores.agent_tool_rules import StoredAgentToolRule, rule_writer_space
from daimon.core.stores.selfhosted_resources import list_live_agent_records
from daimon.core.stores.tenants import tenant_by_workspace
from daimon.core.tool_safety import (
    ResolvedAgentToolRule,
    ToolSafetyPolicy,
    operator_denied_key,
    stricter_agent_tool_rule,
)
from mux.contracts.ids import Provider
from mux.contracts.resources import Agent, MCPConnection
from mux.drivers.anthropic import AGENT_TOOLS_NAMESPACE, MCPToolset, agent_tools
from mux.drivers.selfhosted import agent_tool_policy
from mux.profiles import MANAGED_AGENTS, backend_profile, get_profile
from sqlalchemy.ext.asyncio import AsyncSession

from .names import Hit, Name, Table, tool_name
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


async def _addresses(
    rt: CliRuntime,
    tenant_id: uuid.UUID,
    agents: Sequence[BetaManagedAgentsAgent],
    sources: list[str],
    registration: DoorRegistration,
) -> dict[str, str]:
    bindings = [entry for agent in agents for entry in agent.mcp_servers]
    absent = set(sources).difference(entry.name for entry in bindings)
    if absent:
        # An earlier run took the server off its last agent: the version before that one
        # still names its address, so its rules can be accounted for again.
        for agent in agents:
            if agent.version > 1 and not agent.id.startswith(DAIMON_ID_PREFIXES):
                earlier = await retrieve_agent_version(
                    rt.anthropic,
                    agent.id,
                    agent.version - 1,
                    scope=resource_scope(tenant_id=str(tenant_id)),
                )
                bindings.extend(entry for entry in earlier.mcp_servers if entry.name in absent)
    addresses: dict[str, str] = {}
    for name in sources:
        matches = {canonical_mcp_url(entry.url) for entry in bindings if entry.name == name}
        if len(matches) != 1:
            raise IncompleteSwapRead(f"Expected one attached address for {name}.")
        (address,) = matches
        if same_receiver_endpoint(address, registration.upstream_url) is not False:
            raise IncompleteSwapRead("Check the old address against the receiver address.")
        if same_receiver_endpoint(address, registration.local_url) is not False:
            raise IncompleteSwapRead("Check the old address against the relay address.")
        addresses[name] = address
    return addresses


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
    addresses: dict[str, str],
    by_id: dict[str, BetaManagedAgentsAgent],
) -> tuple[tuple[ConnectionPlan, ...], dict[str, frozenset[str]]]:
    owners = {
        derive_agent_uuid(tenant_id=report.tenant_id, ma_agent_id=agent.id): agent
        for agent in report.inventory.agents
    }
    records = await list_connection_metadata(session, tenant_id=report.tenant_id)
    matches = {
        url: tuple(sorted(key for key, address in addresses.items() if same_mcp_url(url, address)))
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


def _looser(effective: ResolvedAgentToolRule | None, source: StoredAgentToolRule) -> bool:
    """Whether the receiver would hold back less than the saved rule did."""
    if effective is None:
        # The tool's default: a write asks and a read answers, which an allowance never beat.
        return source.rule != "allow"
    held = ResolvedAgentToolRule.model_validate({"rule": source.rule, "scope": source.scope})
    return stricter_agent_tool_rule(effective, held) != effective


@dataclass(frozen=True)
class ResolvedMove:
    move: RuleMove
    rows: tuple[StoredAgentToolRule, ...]
    rooms: tuple[RoomResult, ...]
    unreached: tuple[RulePlace, ...]
    """Where an agent answers and the rule for its switched-off tool would not hold."""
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
    unreached: tuple[RulePlace, ...] = ()
    denied = None
    if move.reason is None:
        clash = not rooms or any(
            room.place.agent_id is None or any(_looser(room.rule, row) for row in move.sources)
            for room in rooms
        )
        # A saved rule follows its Space and whoever answers there. A tool switched off on an
        # agent is that agent's own, so its rule must hold wherever it answers and bind no other.
        owners = {row.agent_id for row in move.sources if row.revision == 0}
        if owners:
            held = {room.place for room in rooms}
            space = move.sources[0].space_id
            unreached = tuple(
                place
                for place in spaces.placements
                if place.agent_id in owners
                and (
                    place not in held
                    # With no room the workspace's own rules hold too; in a room they do not.
                    or (
                        space is not None
                        and place.space is not None
                        and spaces.routing.named[place.space] != space
                    )
                )
            )
            clash |= bool(unreached) or any(place.agent_id not in owners for place in held)
        server, _, tool = move.tool_key.partition("/")
        denied = operator_denied_key(policy, server_name=server, tool_name=tool)
        if denied is not None:
            clash |= any(row.rule != "deny" for row in move.sources)
    return ResolvedMove(move, rows, rooms, unreached, denied, clash)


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
        for place in decision.unreached:
            result += (
                f", the switched-off tool needs review in {_where(place)} for {place.agent_id}"
            )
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
    addresses: dict[str, str],
    door: DoorServer,
    names: Table,
) -> SwitchedOff:
    """Each tool an old toolset keeps from its agent, as the deny that keeps it there.

    The receiver's own toolset is written for each session, so what the old one switched off
    has to become a rule. A per-tool `always_ask` or `always_allow` holds nothing back: the
    host sets both itself for every session.
    """
    found: list[tuple[StoredAgentToolRule, Name]] = []
    for agent in agents:
        old = {
            server.name: server.url
            for server in agent.mcp_servers
            if any(same_mcp_url(server.url, address) for address in addresses.values())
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
        for name, default, switches in toolsets:
            off = [
                (tool, successor_for(f"{name}/{tool}", names))
                for tool, on in switches.items()
                if on is False
            ]
            for tool, _ in door.door.tools if default is False else ():
                # What this toolset does not switch on is off. A new tool that does the work of
                # several old ones stays on only when each of them is on.
                before = {was for was, new in names.renames.items() if new == tool} or {tool}
                if any(all(on.get(each) for each in before) for _, _, on in toolsets):
                    continue
                unsaid = any(
                    other is not False and not any(on.get(each) is False for each in before)
                    for _, other, on in toolsets
                )
                off.append((tool, Name(None, _UNSAID) if unsaid else Name(tool)))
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
                found.append((row, successor))
    return tuple(found)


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
    addresses: tuple[tuple[str, str], ...]
    report: SwapReport
    agents: tuple[AgentPlan, ...]
    spaces: SpacePlan
    connections: tuple[ConnectionPlan, ...]
    registration_issues: tuple[str, ...]
    operator_lines: tuple[str, ...]
    moves: tuple[ResolvedMove, ...]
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
        lines.append(f"{who} blocked. {door.name} cannot serve an agent Daimon holds itself")
        review = True
    relays = identity_relay_urls(bindings.values(), public_url=public_url)
    if source and not saved.destination_names and relays:
        lines.append(f"{who} blocked. Another saved relay address keeps {door.name} off this agent")
        review = True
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


def render_plan(plan: SwapPlan, *, dry_run: bool = True) -> tuple[list[str], int]:
    """Print completed decisions without inspecting any additional records."""
    lines = ["Dry run. Nothing was written." if dry_run else "The plan:"]
    lines.extend(plan.operator_lines)
    lines.extend(_move_line(move) for move in plan.moves)
    counts = Counter(item.status for item in plan.report.outcomes)
    for item in plan.report.outcomes:
        if item.status in ("proposed", "already_saved"):
            continue
        row = item.source
        detail = " ".join(filter(None, (item.reason, item.successor.say)))
        lines.append(f"{_place(row)} {_setting(row)} left ({item.status}) {detail}".rstrip())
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
    if registration is None or registration not in eligible_door_registrations(settings):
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
        if anthropic_configured(rt.anthropic):
            agents = await ma_index.list_agents_by_tenant(rt.anthropic, tenant_id=tenant.id)
        records = await list_live_agent_records(session, tenant_id=tenant.id)
        local = {record.ref.id: record for record in records}
        agents.extend(agent_facts(record, tenant_id=str(tenant.id)) for record in records)
        for agent in agents:
            if not agent.name.strip() or agent.version < 1:
                raise ValueError("Invalid agent identity.")
            agent_arrays(agent)
        addresses = await _addresses(rt, tenant.id, agents, sources, registration)
        request, inventory = prepare_swap(
            tenant_id=tenant.id,
            agents=agents,
            source_urls=tuple(dict.fromkeys(addresses.values())),
            destination=door,
            public_url=str(root),
            names=names,
        )
        switched_off = await _switched_off(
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
            if bound is not None and canonical_mcp_url(row.server_url) != bound:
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
            review=review,
        )
