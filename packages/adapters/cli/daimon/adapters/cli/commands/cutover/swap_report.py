"""Read saved tool rules and their destination keys before a server swap."""

from __future__ import annotations

import uuid
from collections import Counter, defaultdict
from collections.abc import AsyncIterable, Callable, Sequence
from dataclasses import dataclass, replace
from typing import Literal, cast

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES
from daimon.core.agent_view import is_tenant_agent
from daimon.core.authz import Subject
from daimon.core.config import DoorServer
from daimon.core.db import read_only_snapshot
from daimon.core.mcp_identity import relay_url
from daimon.core.mcp_server_url import same_mcp_url, same_receiver_endpoint
from daimon.core.space_access import (
    WORKSPACE_VIEW,
    NoRoom,
    Place,
    Room,
    Spaces,
    Standing,
    current_space_rows,
    current_tool_key,
    resolve_server_matches,
    rule_sources,
    server_matches,
)
from daimon.core.stores.agent_tool_rules import (
    AgentToolRule,
    StoredAgentToolRule,
    current_agent_rows,
    get_rule,
    get_space_rule,
    list_stored_rules,
    resolve_call,
    rule_writer_space,
    validate_rule_edit,
)
from daimon.core.stores.spaces import RuleRow, rule_rows_for_agent
from daimon.core.stores.tenants import get_tenant
from daimon.core.tool_safety import ResolvedAgentToolRule, stricter_agent_tool_rule
from pydantic import HttpUrl, ValidationError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

from .names import Name, Table


class IncompleteSwapRead(RuntimeError):
    """The workspace inventory cannot be used to calculate a swap."""


type RowIdentity = tuple[uuid.UUID, str, str | None, str, int]
type Placement = tuple[str, uuid.UUID | None, str | None, str]
type SwitchedOff = tuple[tuple[StoredAgentToolRule, Name], ...]
"""Tools an old toolset keeps from its agent, each as the deny that keeps it on the new server,
with its successor. None is a saved row yet, so each has revision 0."""
type AliasKey = tuple[uuid.UUID | str, str | None, str]
type Status = Literal[
    "cleared", "superseded", "ownerless", "unmapped", "blocked", "already_saved", "proposed"
]


@dataclass(frozen=True)
class AgentSnapshot:
    id: str
    name: str
    revision: int
    source_names: tuple[str, ...]
    destination_names: tuple[str, ...]


@dataclass(frozen=True)
class AttachmentCollision:
    agent_id: str
    server_name: str
    existing_url: str
    requested_url: str


@dataclass(frozen=True)
class AgentInventory:
    agents: tuple[AgentSnapshot, ...]
    attachment_collisions: tuple[AttachmentCollision, ...]
    hosted: bool = True
    """Whether the provider's agents were listed; without its key only Daimon's own are."""


@dataclass(frozen=True)
class WriteTarget:
    agent_id: str
    agent_name: str
    space_id: uuid.UUID | None
    channel_id: str | None
    tool_key: str
    server_url: str
    rule: ResolvedAgentToolRule
    expected_revision: int


@dataclass(frozen=True)
class RuleMove:
    tool_key: str
    sources: tuple[StoredAgentToolRule, ...]
    existing: tuple[StoredAgentToolRule, ...]
    target: WriteTarget | None = None
    reason: str | None = None


@dataclass(frozen=True)
class RuleOutcome:
    source: StoredAgentToolRule
    status: Status
    successor: Name
    reason: str | None = None


@dataclass(frozen=True)
class SwapReport:
    tenant_id: uuid.UUID
    source_urls: tuple[str, ...]
    destination_url: str
    inventory: AgentInventory
    saved_rules: tuple[StoredAgentToolRule, ...]
    outcomes: tuple[RuleOutcome, ...]
    moves: tuple[RuleMove, ...]


@dataclass(frozen=True)
class Request:
    tenant_id: uuid.UUID
    source_urls: tuple[str, ...]
    destination: DoorServer
    destination_url: str
    names: Table


@dataclass(frozen=True)
class Group:
    placement: Placement
    sources: tuple[StoredAgentToolRule, ...]
    agent_name: str
    server_url: str


@dataclass(frozen=True)
class Holders:
    saved: dict[RowIdentity, StoredAgentToolRule]
    aliases: dict[AliasKey, list[StoredAgentToolRule]]


type Groups = tuple[dict[Placement, list[StoredAgentToolRule]], dict[RowIdentity, RuleOutcome]]


def _identity(row: AgentToolRule) -> RowIdentity:
    return row.tenant_id, row.agent_id, row.channel_id, row.tool_key, row.revision


def _inventory(
    agents: Sequence[BetaManagedAgentsAgent],
    sources: tuple[str, ...],
    destination_url: str,
    destination: DoorServer,
) -> AgentInventory:
    snapshots: list[AgentSnapshot] = []
    collisions: list[AttachmentCollision] = []
    endpoints = (destination_url, destination.url)
    for agent in sorted(agents, key=lambda a: a.id):
        urls = {entry.name: entry.url for entry in agent.mcp_servers}
        if len(urls) != len(agent.mcp_servers) or any(
            not name.strip() or not url for name, url in urls.items()
        ):
            raise IncompleteSwapRead("An agent returned an invalid tool server binding.")
        source = tuple(sorted(n for n in urls if any(same_mcp_url(urls[n], s) for s in sources)))
        dest = tuple(
            sorted(
                name
                for name, url in urls.items()
                if any(same_receiver_endpoint(url, endpoint) is not False for endpoint in endpoints)
            )
        )
        snapshots.append(AgentSnapshot(agent.id, agent.name, agent.version, source, dest))
        held = urls.get(destination.name)
        if held is not None and held != destination_url:
            collisions.append(
                AttachmentCollision(agent.id, destination.name, held, destination_url)
            )
    return AgentInventory(tuple(snapshots), tuple(collisions))


def successor_for(key: str, names: Table) -> Name:
    """Use the same current and historical names for saved rules and operator keys."""
    current = current_tool_key(key).partition("/")[2]
    saved = key.partition("/")[2]
    renamed = names.renamed(current)
    if current != saved and renamed.new == current:
        explicit = names.renamed(saved)
        if explicit.new != saved:
            return explicit
    return renamed


def _groups(
    rows: Sequence[StoredAgentToolRule],
    source_urls: tuple[str, ...],
    destination: DoorServer,
    names: Table,
    switched_off: SwitchedOff,
    gone: Callable[[StoredAgentToolRule], bool],
) -> Groups:
    agent_current = {_identity(row) for row in current_agent_rows(rows)}
    space_current = {_identity(row) for row in current_space_rows(rows)}
    tools = dict(destination.door.tools)
    grouped: dict[Placement, list[StoredAgentToolRule]] = defaultdict(list)
    outcomes: dict[RowIdentity, RuleOutcome] = {}
    saved = [
        (row, successor_for(row.tool_key, names))
        for row in rows
        if any(same_mcp_url(row.server_url, url) for url in source_urls)
    ]
    for row, _ in switched_off:
        agent_current.add(_identity(row))
        space_current.add(_identity(row))
    for row, successor in (*saved, *switched_off):
        key = _identity(row)
        if successor.new not in tools and not successor.say:
            successor = Name(successor.new, "The new server does not declare this tool.")
        status: Status
        reason = None
        if key not in agent_current and key not in space_current:
            status = "superseded"
        elif row.rule is None:
            status = "cleared"
        elif gone(row):
            status, reason = "ownerless", "Its agent is gone, so this rule holds for no one."
        elif (key in agent_current) != (key in space_current):
            status, reason = (
                "blocked",
                "The agent and Space use different saved names for this rule.",
            )
        elif successor.new is None or successor.new not in tools:
            status = "unmapped"
        else:
            placement = (
                row.agent_id,
                row.space_id,
                row.channel_id,
                f"{destination.name}/{successor.new}",
            )
            grouped[placement].append(row)
            status = "proposed"
        outcomes[key] = RuleOutcome(row, status, successor, reason)
    return grouped, outcomes


def _merge(
    sources: Sequence[StoredAgentToolRule],
    held: StoredAgentToolRule | None,
) -> tuple[ResolvedAgentToolRule, int, bool]:
    if not sources or any(r.rule is None for r in sources):
        raise ValueError("Expected saved rules.")
    required = resolve_call(sources)
    existing = resolve_call((held,)) if held and held.rule is not None else None
    winner = stricter_agent_tool_rule(required, existing)
    assert winner is not None
    return winner, held.revision if held else 0, winner == existing


async def _preflight(
    session: AsyncSession, tenant_id: uuid.UUID, group: Group, holders: Holders
) -> RuleMove:
    agent, space, room, key = group.placement
    agent_row = await get_rule(
        session, tenant_id=tenant_id, agent_id=agent, tool_key=key, channel_id=room
    )
    held = holders.saved[_identity(agent_row)] if agent_row is not None else None
    space_row = (
        await get_space_rule(
            session, tenant_id=tenant_id, space_id=space, tool_key=key, channel_id=room
        )
        if space is not None
        else None
    )
    existing = tuple(row for row in (held, space_row) if row is not None)
    tool = key.partition("/")[2]
    agent_aliases = holders.aliases.get((agent, room, tool), ())
    space_aliases = holders.aliases.get((space, room, tool), ()) if space is not None else ()
    evidence = tuple(dict.fromkeys((*existing, *space_aliases, *agent_aliases)))
    reason = None
    if (space_row is not None and space_row != held) or (held and held.space_id != space):
        reason = "A saved rule at that key has a different owner or placement."
    elif held and held.server_url != group.server_url:
        reason = "A saved rule at that key points to a different address."
    if reason:
        return RuleMove(key, group.sources, evidence, reason=reason)

    rule, revision, already = _merge(group.sources, held)
    if already:
        return RuleMove(key, group.sources, evidence)
    if await rule_writer_space(session, tenant_id=tenant_id, agent_id=agent) != space:
        return RuleMove(
            key,
            group.sources,
            evidence,
            reason="The original owner writes to a different placement.",
        )
    try:
        await validate_rule_edit(
            session,
            tenant_id=tenant_id,
            agent_name=group.agent_name,
            server_url=group.server_url,
            rule=rule.rule,
            scope=rule.scope,
            actor=Subject(is_admin=True),
            tool_key=key,
            channel_id=room,
        )
    except (PermissionError, ValueError) as exc:
        return RuleMove(key, group.sources, evidence, reason=str(exc))
    target = WriteTarget(
        agent, group.agent_name, space, room, key, group.server_url, rule, revision
    )
    return RuleMove(key, group.sources, evidence, target)


async def _report(
    session: AsyncSession,
    inventory: AgentInventory,
    rows: tuple[StoredAgentToolRule, ...],
    request: Request,
    switched_off: SwitchedOff,
) -> SwapReport:
    active = {agent.id for agent in inventory.agents}

    def gone(row: StoredAgentToolRule) -> bool:
        """Whether no one is left that this rule could hold for. A rule in a Space holds for
        whoever answers there, and hosted agents that were not listed may still be there."""
        listed = inventory.hosted or row.agent_id.startswith(DAIMON_ID_PREFIXES)
        placed = row.space_id is not None or row.agent_id.startswith("space:")
        return listed and not placed and row.agent_id not in active

    groups, outcomes = _groups(
        rows, request.source_urls, request.destination, request.names, switched_off, gone
    )
    holders = Holders({}, defaultdict(list))
    for row in rows:
        holders.saved[_identity(row)] = row
        if same_mcp_url(row.server_url, request.destination_url):
            tool = current_tool_key(row.tool_key).partition("/")[2]
            holders.aliases[row.space_id or row.agent_id, row.channel_id, tool].append(row)
    by_agent = {agent.id: agent.name for agent in inventory.agents}
    counts = Counter(by_agent.values())
    checked: list[RuleMove] = []
    for placement, sources in groups.items():
        agent = placement[0]
        group = Group(
            placement,
            tuple(sources),
            by_agent.get(agent, sources[0].agent_name),
            request.destination_url,
        )
        move = await _preflight(session, request.tenant_id, group, holders)
        space = placement[1]
        stand_in = space is not None and agent == f"space:{space}"
        owner = by_agent.get(agent)
        if not stand_in and owner is None:
            move = replace(
                move,
                target=None,
                reason="The saved rule owner is not an active workspace agent.",
            )
        elif owner is not None and owner not in request.destination.agents:
            move = replace(
                move,
                target=None,
                reason="The receiver does not list the saved rule owner.",
            )
        elif owner is not None and counts[owner] != 1:
            move = replace(
                move,
                target=None,
                reason="The saved rule owner has an ambiguous registered name.",
            )
        checked.append(move)

    # Each agent writes to one placement in this snapshot. Only the Space key
    # can be shared by groups that passed ownership, merge and writer checks.
    space_keys = Counter(
        (target.space_id, target.channel_id, target.tool_key)
        for move in checked
        if (target := move.target) is not None and target.space_id is not None
    )
    moves: list[RuleMove] = []
    for move in checked:
        if (
            (target := move.target) is not None
            and (space := target.space_id) is not None
            and space_keys[space, target.channel_id, target.tool_key] > 1
        ):
            move = replace(
                move,
                target=None,
                reason="More than one proposed edit needs the same destination key.",
            )
        moves.append(move)
        for row in move.sources:
            outcome = outcomes[_identity(row)]
            status: Status = (
                "blocked" if move.reason else "already_saved" if move.target is None else "proposed"
            )
            outcomes[_identity(row)] = RuleOutcome(row, status, outcome.successor, move.reason)
    return SwapReport(
        request.tenant_id,
        request.source_urls,
        request.destination_url,
        inventory,
        rows,
        tuple(outcomes.values()),
        tuple(moves),
    )


@dataclass(frozen=True)
class RulePlace:
    room: str | None
    space: str | None
    agent_id: str | None


@dataclass(frozen=True)
class RoomResult:
    place: RulePlace
    rule: ResolvedAgentToolRule | None
    evidence: tuple[StoredAgentToolRule, ...]
    proposed: tuple[WriteTarget, ...]


@dataclass(frozen=True)
class ProjectedRules:
    rows: tuple[tuple[str, RuleRow], ...]
    originals: dict[int, StoredAgentToolRule]
    targets: dict[int, WriteTarget]


def project_rules(report: SwapReport) -> ProjectedRules:
    """Replace exact writer keys once, retaining clears and all other aliases."""
    rows: dict[tuple[str, str | None, str], RuleRow] = {}
    originals: dict[int, StoredAgentToolRule] = {}
    targets: dict[int, WriteTarget] = {}
    for saved in report.saved_rules:
        row = RuleRow(
            saved.space_id,
            saved.tool_key,
            saved.server_url,
            saved.channel_id,
            saved.rule,
            saved.scope,
        )
        rows[saved.agent_id, saved.channel_id, saved.tool_key] = row
        originals[id(row)] = saved

    for move in report.moves:
        target = move.target
        if target is None or move.reason is not None:
            continue
        row = RuleRow(
            target.space_id,
            target.tool_key,
            target.server_url,
            target.channel_id,
            target.rule.rule,
            target.rule.scope,
        )
        key = target.agent_id, target.channel_id, target.tool_key
        replaced = rows.get(key)
        if replaced is not None:
            originals.pop(id(replaced))
        rows[key] = row
        targets[id(row)] = target

    return ProjectedRules(
        tuple((owner, row) for (owner, _, _), row in rows.items()),
        originals,
        targets,
    )


def resolve_rooms(
    report: SwapReport,
    move: RuleMove,
    projected: ProjectedRules,
    routing: Spaces,
    platform: str,
    placements: tuple[RulePlace, ...],
) -> tuple[RoomResult, ...]:
    """Project saved rules independently at each applicable placement."""
    if move.reason is not None:
        return ()
    source = move.sources[0]
    tool = current_tool_key(move.tool_key).partition("/")[2]
    results: list[RoomResult] = []
    for placement in placements:
        room = placement.room
        if source.channel_id is not None and room != source.channel_id:
            continue
        standing = WORKSPACE_VIEW
        if placement.space is not None:
            standing = Standing((placement.space,), "stored Space projection")
        place = Place(
            report.tenant_id,
            platform,
            Room.of(room, platform) if room is not None else NoRoom("operator projection"),
            None,
            standing=standing,
            known=True,
        )
        applicable = rule_sources(place, routing)
        if source.space_id is not None and source.space_id not in applicable:
            continue

        # An unclaimed edit belongs only to its own agent. Placed edits follow the caller.
        place_key = placement
        if source.space_id is None:
            place_key = replace(placement, agent_id=source.agent_id)
        if place_key.agent_id is None:
            results.append(RoomResult(place_key, None, (), ()))
            continue
        rows = rule_rows_for_agent(projected.rows, agent=place_key.agent_id, spaces=applicable)
        matches = tuple(
            (key, row)
            for key, row in server_matches(
                place, routing, rules=rows, server_url=report.destination_url
            )
            if key in (tool, "*")
        )
        resolved = resolve_server_matches(matches)
        winner = stricter_agent_tool_rule(resolved.get(tool), resolved.get("*"))
        if winner is None:
            results.append(RoomResult(place_key, None, (), ()))
            continue
        evidence = tuple(
            projected.originals[id(row)] for _, row in matches if id(row) in projected.originals
        )
        proposed = tuple(
            projected.targets[id(row)] for _, row in matches if id(row) in projected.targets
        )
        results.append(RoomResult(place_key, winner, evidence, proposed))
    return tuple(results)


def prepare_swap(
    *,
    tenant_id: uuid.UUID,
    agents: Sequence[BetaManagedAgentsAgent],
    source_urls: tuple[str, ...],
    destination: DoorServer,
    public_url: str,
    names: Table,
) -> tuple[Request, AgentInventory]:
    """Validate the complete inventory before calculating any destination keys."""
    if not isinstance(cast(object, destination), DoorServer):
        raise ValueError("Choose a configured receiver for the new tool server.")
    HttpUrl(public_url)
    destination_url = relay_url(public_url, destination.name)
    if not source_urls:
        raise ValueError("Choose at least one source address.")
    for url in source_urls:
        HttpUrl(url)
        if same_receiver_endpoint(url, destination_url) is not False:
            raise ValueError("Choose two distinct tool server addresses.")
        if same_receiver_endpoint(url, destination.url) is not False:
            raise ValueError("Choose two distinct tool server addresses.")
    if len({agent.id for agent in agents}) != len(agents):
        raise IncompleteSwapRead("The agent list returned the same agent twice.")
    if any(not a.id or not is_tenant_agent(a, tenant_id) for a in agents):
        raise IncompleteSwapRead("The agent list contains an invalid workspace identity.")
    attachments = _inventory(agents, source_urls, destination_url, destination)
    request = Request(tenant_id, source_urls, destination, destination_url, names)
    return request, attachments


async def read_projection(
    session: AsyncSession,
    request: Request,
    inventory: AgentInventory,
    switched_off: SwitchedOff = (),
) -> SwapReport:
    """Calculate all saved-rule groups in the caller's read-only snapshot."""
    tenant_id = request.tenant_id
    tenant = await get_tenant(session, tenant_id)
    if tenant is None or f"{tenant.platform}:{tenant.external_id}" not in (
        request.destination.workspaces or ()
    ):
        raise IncompleteSwapRead("The receiver is not configured for this workspace.")
    if tenant.archived_at is not None or tenant.retired_at is not None:
        raise IncompleteSwapRead("The workspace is not active.")
    rows = tuple(await list_stored_rules(session, tenant_id=tenant_id))
    if any(row.tenant_id != tenant_id for row in rows):
        raise IncompleteSwapRead("The saved rules belong to more than one workspace.")
    return await _report(session, inventory, rows, request, switched_off)


async def read_swap_report(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agents: AsyncIterable[BetaManagedAgentsAgent],
    source_url: str | tuple[str, ...],
    destination: DoorServer,
    public_url: str,
    names: Table,
) -> SwapReport:
    """Read one or several sources from a dedicated read-only snapshot."""
    try:
        inventory = [agent async for agent in agents]
    except Exception as exc:
        raise IncompleteSwapRead(
            "Couldn't read the full agent list. Try the report again."
        ) from exc
    request, attachments = prepare_swap(
        tenant_id=tenant_id,
        agents=inventory,
        source_urls=(source_url,) if isinstance(source_url, str) else source_url,
        destination=destination,
        public_url=public_url,
        names=names,
    )
    bind = session.bind
    reads = async_sessionmaker(bind.engine if isinstance(bind, AsyncConnection) else bind)
    try:
        async with read_only_snapshot(reads) as read_session:
            return await read_projection(read_session, request, attachments)
    except (SQLAlchemyError, ValidationError) as exc:
        raise IncompleteSwapRead("Couldn't read the saved rules. Try the report again.") from exc
