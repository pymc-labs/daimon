"""Preview a server move without exposing an apply operation."""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Callable, Sequence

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
from mux.contracts.resources import Agent
from mux.drivers.anthropic import AGENT_TOOLS_NAMESPACE, MCPToolset, agent_tools
from mux.drivers.selfhosted import agent_tool_policy
from sqlalchemy.ext.asyncio import AsyncSession

from .names import Table
from .swap_report import (
    IncompleteSwapRead,
    RuleMove,
    SwapReport,
    effective_rules,
    prepare_swap,
    read_projection,
    successor_for,
)
from .swap_spaces import review_spaces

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


async def _connections(
    session: AsyncSession,
    report: SwapReport,
    registration: DoorRegistration,
    addresses: dict[str, str],
    sources: set[str],
) -> tuple[list[str], bool]:
    owners = {
        derive_agent_uuid(tenant_id=report.tenant_id, ma_agent_id=agent.id): (
            f"Agent {agent.name} ({agent.id})"
        )
        for agent in report.inventory.agents
    }
    records = await list_connection_metadata(session, tenant_id=report.tenant_id)
    endpoints = (registration.local_url, registration.upstream_url)
    lines: list[str] = []
    for owner, kind, name, url in records:
        who = owners.get(owner, f"Unknown or inactive agent {owner}")
        prefix = f"{who} saved {kind}"
        matched = sorted(key for key, address in addresses.items() if same_mcp_url(url, address))
        if matched and name:
            sources.add(name)
        if name == registration.name or any(
            same_receiver_endpoint(url, endpoint) is not False for endpoint in endpoints
        ):
            lines.append(f"{prefix} conflicts with {registration.name}")
        if matched:
            lines.append(f"{prefix} for {', '.join(matched)} needs review")
        elif name and name in sources:
            lines.append(f"{prefix} uses an old server name at another address")
    return sorted(lines), bool(lines)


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


def _move(report: SwapReport, move: RuleMove, policy: ToolSafetyPolicy) -> tuple[str, bool]:
    evidence, effective = effective_rules(report, move)
    rows = tuple(dict.fromkeys((*move.sources, *move.existing, *evidence)))
    clash = len({(row.rule, row.scope) for row in rows if row.rule is not None}) > 1
    inputs = ", ".join(f"{_place(row)} {_setting(row)}" for row in rows)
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
        for room, winner in effective.items():
            result += f", effective saved {winner.rule}/{winner.scope} in room {room or 'all'}"
            clash |= any(
                (row.rule, row.scope) != (winner.rule, winner.scope) for row in move.sources
            )
        server, _, tool = move.tool_key.partition("/")
        denied = operator_denied_key(policy, server_name=server, tool_name=tool)
        if denied is not None:
            result += f", operator deny {denied}"
            clash |= any(row.rule != "deny" for row in move.sources)
    label = "Clash" if clash else "Rule"
    return f"{label} {inputs} -> {move.tool_key} {result}", clash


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


def _toolset_lines(
    who: str,
    agent: BetaManagedAgentsAgent,
    record: Agent | None,
    relevant: set[str],
) -> tuple[list[str], bool]:
    lines: list[str] = []
    review = False
    bindings = {server.name for server in agent.mcp_servers}
    seen: Counter[str] = Counter()
    for tool in _toolsets(agent, record):
        name = tool.mcp_server_name
        if not name.strip():
            raise ValueError("Blank toolset name.")
        if name not in bindings:
            lines.append(f"{who} orphan toolset {name}")
            review = True
        if name not in relevant:
            continue
        seen[name] += 1
        prefix = f"{who} toolset {name}"
        default = tool.default_config
        enabled = default.enabled if default else None
        policy = default.permission_policy if default else None
        permission = policy.type if policy else "unspecified"
        lines.append(f"{prefix} default {enabled} {permission}")
        review |= enabled is not True
        review |= permission != "always_allow"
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

    if record is not None:
        spec = record.spec
        connections = tuple(c for c in spec.mcp_servers or () if c.name in relevant)
        tools = tuple(
            tool
            for tool in spec.tools or ()
            if tool.kind == "mcp_toolset" and tool.name in relevant
        )
        for connection in connections:
            name = connection.name
            if spec.model.provider != "selfhosted" and not connection.tool_policy:
                if connection.credential_ref is not None:
                    lines.append(f"{who} connection {name} has a credential reference")
                    review = True
                if connection.transport != "streamable_http":
                    lines.append(f"{who} connection {name} transport {connection.transport}")
                    review = True
                continue
            permissions = spec.model_copy(update={"tools": tools, "mcp_servers": (connection,)})
            policy_map = agent_tool_policy(permissions)
            if not seen[name] and not spec.extensions and spec.model.provider == "selfhosted":
                default_permission = policy_map.get(f"{name}/*", "auto")
                lines.append(f"{who} implicit toolset {name} default {default_permission}")
                seen[name] += 1
                review = True
            if connection.credential_ref is not None:
                lines.append(f"{who} connection {name} has a credential reference")
                review = True
            if connection.transport != "streamable_http":
                lines.append(f"{who} connection {name} transport {connection.transport}")
                review = True
            if connection.tool_policy:
                review = True
                if "allowed_tools" in connection.tool_policy:
                    lines.append(f"{who} connection {name} has a tool allowlist")
                for key, value in sorted(policy_map.items()):
                    if key.startswith(f"{name}/"):
                        lines.append(f"{who} connection {key} {value}")

    for name in sorted(relevant & bindings):
        if seen[name] != 1:
            lines.append(f"{who} expected one toolset for {name}")
            review = True
    return lines, review


def _agents(
    report: SwapReport,
    agents: Sequence[BetaManagedAgentsAgent],
    local: dict[str, Agent],
    door: DoorServer,
    names: Table,
    sources: set[str],
) -> tuple[list[str], bool]:
    lines: list[str] = []
    review = False
    by_id = {agent.id: agent for agent in agents}
    collisions = {item.agent_id for item in report.inventory.attachment_collisions}
    tools = dict(door.door.tools)
    counts = Counter(saved.name for saved in report.inventory.agents)
    for name in sorted(set(door.agents)):
        if counts[name] != 1:
            lines.append(f"Registered agent {name} has {counts[name]} active matches")
            review = True
    for saved in report.inventory.agents:
        agent = by_id[saved.id]
        who = f"Agent {saved.name} ({saved.id}) v{saved.revision}"
        source = ", ".join(saved.source_names)
        action = f"would move {source} to {door.name}" if source else "no old connection"
        lines.append(f"{who} {action}")
        if saved.id in collisions:
            lines.append(f"{who} blocked. {door.name} is at another address")
            review = True
        if source and saved.name not in door.agents:
            lines.append(f"{who} blocked. {door.name} does not list this agent")
            review = True
        for name in saved.destination_names:
            lines.append(f"{who} receiver endpoint already saved as {name}")
            review = True
        other_bindings = {entry.name for entry in agent.mcp_servers} - set(saved.source_names)
        prompt_names = Table(
            servers=names.servers,
            renames=names.renames,
            gone=names.gone,
            after_server=names.after_server,
            qualifiers=sources - other_bindings,
        )
        for hit in prompt_names.hits(who, agent.system or ""):
            if hit.new is not None and hit.new in tools:
                lines.append(f"{who} prompt {hit.old} would become {hit.new}")
            else:
                why = hit.say or "Undeclared tool."
                lines.append(f"{who} prompt {hit.old} needs review. {why}")
                review = True
        relevant = sources | set(saved.source_names) | set(saved.destination_names) | {door.name}
        settings, check = _toolset_lines(who, agent, local.get(saved.id), relevant)
        lines.extend(settings)
        review |= check
    return lines, review


def _preview(
    report: SwapReport,
    agents: Sequence[BetaManagedAgentsAgent],
    local: dict[str, Agent],
    door: DoorServer,
    names: Table,
    sources: set[str],
    spaces: tuple[list[str], bool],
    connections: tuple[list[str], bool],
    policy: ToolSafetyPolicy,
) -> tuple[list[str], int]:
    lines = ["Dry run. Restrictions only. Nothing was written."]
    operator_lines, review = _operator(policy, sources, door, names)
    lines.extend(operator_lines)
    for move in report.moves:
        line, clash = _move(report, move, policy)
        lines.append(line)
        review |= clash
    counts = Counter(item.status for item in report.outcomes)
    for item in report.outcomes:
        if item.status in ("proposed", "already_saved"):
            continue
        row = item.source
        detail = " ".join(filter(None, (item.reason, item.successor.say)))
        lines.append(f"{_place(row)} {_setting(row)} left ({item.status}) {detail}".rstrip())
        review |= item.status in ("unmapped", "blocked", "allowance_left")
    agent_lines, check_agents = _agents(report, agents, local, door, names, sources)
    lines.extend(agent_lines)
    connection_lines, check_connections = connections
    lines.extend(connection_lines)
    review |= check_connections
    space_lines, check_spaces = spaces
    lines.extend(space_lines)
    moved, saved = counts["proposed"], counts["already_saved"]
    total = len(report.outcomes)
    lines.append(f"Allowances left {counts['allowance_left']}")
    lines.append(
        f"Would move {moved} + already saved {saved} + left {total - moved - saved} "
        f"= {total} source rows"
    )
    return lines, int(review or check_agents or check_spaces)


async def _read(
    rt: CliRuntime, sources: list[str], target: str, names: Table
) -> tuple[list[str], int]:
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
        old_names = set(sources)
        for saved in inventory.agents:
            old_names.update(saved.source_names)
        old_names.update(item.source.tool_key.partition("/")[0] for item in report.outcomes)
        connections = await _connections(session, report, registration, addresses, old_names)
        spaces = await review_spaces(
            session, report, door, old_names, rt.deployment_default.agent_name
        )
        return _preview(
            report,
            agents,
            local,
            door,
            names,
            old_names,
            spaces,
            connections,
            settings.tool_safety,
        )


async def run_swap(
    rt: CliRuntime, out: Callable[[str], None], sources: list[str], target: str, names: Table
) -> int:
    try:
        lines, code = await _read(rt, sources, target, names)
        output = [_safe(line) for line in lines]
    except IncompleteSwapRead as exc:
        out(_safe(f"{exc} Nothing was written."))
        return 1
    except Exception:
        out("Could not complete the swap report. Nothing was written.")
        return 1
    for line in output:
        out(line)
    return code
