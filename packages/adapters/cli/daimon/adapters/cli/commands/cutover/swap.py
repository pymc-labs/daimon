"""Preview a server move without exposing an apply operation."""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field

from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsMCPToolset
from daimon.adapters.cli.runtime import CliRuntime
from daimon.core.agent_record_facts import agent_facts
from daimon.core.anthropic_guard import anthropic_configured
from daimon.core.config import DoorServer
from daimon.core.db import read_only_snapshot
from daimon.core.defaults import ma_index
from daimon.core.door_registration import DoorRegistration, eligible_door_registrations
from daimon.core.door_selection import agent_arrays
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_server_url import canonical_mcp_url, same_mcp_url, same_receiver_endpoint
from daimon.core.observability import redact_text
from daimon.core.stores.agent_mcp_credentials import list_connection_metadata
from daimon.core.stores.agent_tool_rules import StoredAgentToolRule
from daimon.core.stores.selfhosted_resources import list_live_agent_records
from daimon.core.stores.tenants import tenant_by_workspace
from daimon.core.tool_safety import ToolSafetyPolicy, operator_denied_key
from mux.contracts.ids import Provider
from mux.contracts.resources import Agent, MCPConnection
from mux.drivers.anthropic import AGENT_TOOLS_NAMESPACE, MCPToolset, agent_tools
from mux.drivers.selfhosted import agent_tool_policy
from mux.profiles import MANAGED_AGENTS, backend_profile, get_profile
from sqlalchemy.ext.asyncio import AsyncSession

from .names import Hit, Table, tool_name
from .swap_report import (
    AgentSnapshot,
    IncompleteSwapRead,
    ProjectedRules,
    RoomResult,
    RuleMove,
    SwapReport,
    prepare_swap,
    project_rules,
    read_projection,
    resolve_rooms,
    successor_for,
)
from .swap_spaces import SpacePlan, plan_spaces

_URL = re.compile(r"(?i)\b[a-z][a-z0-9+.-]*://\S+")


def _safe(line: str) -> str:
    printable = "".join(char if char.isprintable() else " " for char in line)
    return _URL.sub("[address]", redact_text(printable))


def _addresses(
    agents: Sequence[BetaManagedAgentsAgent], sources: list[str], registration: DoorRegistration
) -> dict[str, str]:
    bindings = [entry for agent in agents for entry in agent.mcp_servers]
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
        if matched:
            lines.append(f"{prefix} for {', '.join(matched)} needs review")
        elif name and name in (addresses if agent is None else aliases[agent.id]):
            lines.append(f"{prefix} uses an old server name at another address")
        plans.append(
            ConnectionPlan(
                agent.id if agent is not None else None,
                kind,
                name,
                matched,
                conflict,
                tuple(lines),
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
    clash = len({(row.rule, row.scope) for row in rows if row.rule is not None}) > 1
    denied = None
    if move.reason is None:
        if not rooms:
            clash = True
        for room in rooms:
            if room.rule is None:
                clash = True
                continue
            effective = room.rule.rule, room.rule.scope
            clash |= any((row.rule, row.scope) != effective for row in move.sources)
        server, _, tool = move.tool_key.partition("/")
        denied = operator_denied_key(policy, server_name=server, tool_name=tool)
        if denied is not None:
            clash |= any(row.rule != "deny" for row in move.sources)
    return ResolvedMove(move, rows, rooms, denied, clash)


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
            where = f"room {place.room}" if place.room is not None else "workspace"
            if place.space is not None:
                space = f"Space {place.space}"
                where = space if place.room is None else f"{where} in {space}"
            winner = room.rule
            if place.agent_id is None:
                result += f", calling agent needs review in {where}"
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
        review |= enabled is not True or permission != "always_allow"
        configs = tool.configs or []
        if len({config.name for config in configs}) != len(configs):
            raise ValueError("Duplicate tool configuration.")
        for config in configs:
            if not config.name.strip():
                raise ValueError("Blank tool configuration.")
            own = config.permission_policy
            permission = own.type if own else "inherit"
            lines.append(f"{prefix}/{config.name} {config.enabled} {permission}")
        review |= bool(configs)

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
        if hit.new is not None and hit.new in declared:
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
        # Without a Daimon-held record the agent came from the Managed Agents index.
        MANAGED_AGENTS.provider if record is None else record.spec.model.provider,
        qualifiers,
        tuple(aliases),
        prompts,
        replacement,
        tuple(lines),
        review,
    )


def render_plan(plan: SwapPlan) -> tuple[list[str], int]:
    """Print completed decisions without inspecting any additional records."""
    lines = ["Dry run. Restrictions only. Nothing was written."]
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
    lines.append(f"Allowances left {counts['allowance_left']}")
    lines.append(
        f"Would move {moved} + already saved {saved} + left {total - moved - saved} "
        f"= {total} source rows"
    )
    return [_safe(line) for line in lines], int(plan.review)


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
        addresses = _addresses(agents, sources, registration)
        request, inventory = prepare_swap(
            tenant_id=tenant.id,
            agents=agents,
            source_urls=tuple(dict.fromkeys(addresses.values())),
            destination=door,
            public_url=str(root),
            names=names,
        )
        report = await read_projection(session, request, inventory)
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
            or any(connection.lines for connection in connections)
            or any(move.clash or move.move.reason is not None for move in moves)
            or any(
                item.status in {"unmapped", "blocked", "allowance_left"} for item in report.outcomes
            )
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


async def run_swap(
    rt: CliRuntime, out: Callable[[str], None], sources: list[str], target: str, names: Table
) -> int:
    try:
        plan = await build_plan(rt, sources, target, names)
        output, code = render_plan(plan)
    except IncompleteSwapRead as exc:
        out(_safe(f"{exc} Nothing was written."))
        return 1
    except Exception:
        out("Could not complete the swap report. Nothing was written.")
        return 1
    for line in output:
        out(line)
    return code
