"""Review stored Space attachments and pins, including staged configuration."""

from __future__ import annotations

import uuid
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass

from daimon.core.config import DoorServer
from daimon.core.space_access import Spaces, spaces_from
from daimon.core.spaces import SpaceSpec, carried_added_or_changed, spaces_of
from daimon.core.stores.access_policy import (
    PolicyBase,
    load_access_policy_and_revision,
    spaces_on,
)
from daimon.core.stores.spaces import (
    SpaceBinding,
    agent_pins,
    pin_default,
    space_bindings,
    space_ids,
    status_of,
)
from sqlalchemy.ext.asyncio import AsyncSession

from .swap_report import RulePlace, SwapReport


@dataclass(frozen=True)
class PlannedSpace:
    spec: SpaceSpec
    space_id: uuid.UUID | None
    agent_id: str | None
    old_servers: tuple[str, ...]
    retained_settings: tuple[str, ...]
    carried: tuple[str, ...]
    receiver_present: bool


@dataclass(frozen=True)
class SpacePlan:
    base: PolicyBase
    enabled: bool
    routing: Spaces
    placements: tuple[RulePlace, ...]
    bindings: tuple[SpaceBinding, ...]
    pins: tuple[tuple[str, str], ...]
    named: tuple[PlannedSpace, ...]
    lines: tuple[str, ...]
    review: bool


async def plan_spaces(
    session: AsyncSession,
    report: SwapReport,
    door: DoorServer,
    requested: frozenset[str],
    aliases: Mapping[str, frozenset[str]],
    deployment_default: str | None = None,
) -> SpacePlan:
    tenant_id = report.tenant_id
    policy, base = await load_access_policy_and_revision(session, tenant_id=tenant_id)
    specs = spaces_of({"spaces": policy.spaces, "excluded_room_ids": policy.excluded_room_ids})
    enabled = await spaces_on(session, tenant_id)
    ids = await space_ids(session, tenant_id=tenant_id)
    bindings = await space_bindings(session, tenant_id=tenant_id)
    pins = await agent_pins(session, tenant_id=tenant_id)
    status_record = await status_of(session, tenant_id=tenant_id)
    default_agent = pin_default(status_record, deployment_default)
    state = "on" if enabled else "off or report only"
    lines = [f"Stored Space policy revision {base.rev}. Spaces {state}."]
    review = False
    agents = {agent.id: agent.name for agent in report.inventory.agents}
    names = Counter(agents.values())
    rows = {binding.id: binding for binding in bindings}
    active = {
        name: agent_id
        for agent_id, name in agents.items()
        if names[name] == 1 and name in door.agents
    }
    served = set(active.values())
    default_caller = active.get(default_agent) if default_agent is not None else None
    pinned_callers = {room: active.get(agent) for room, agent in pins.items()}
    named_ids = set(ids.named.values())
    rooms_outside_named = tuple(room for room in pins if ids.pinned.get(room) not in named_ids)
    # Outcomes include every saved rule on the old servers. saved_rules also holds unrelated rules.
    affected_spaces = {outcome.source.space_id for outcome in report.outcomes}
    callers: dict[uuid.UUID, str | None] = {}
    planned: list[PlannedSpace] = []
    if not enabled:
        lines.append("Rule projection uses the stored Space placements for switch day.")

    if ids.workspace is None:
        lines.append("The workspace Space row is missing.")
        review = True
    for binding in bindings:
        if binding.kind == "space":
            callers[binding.id] = default_caller
        elif binding.agent_id is not None:
            callers[binding.id] = binding.agent_id if binding.agent_id in agents else None
        elif binding.pinned_agent is not None:
            callers[binding.id] = active.get(binding.pinned_agent)
        else:
            callers[binding.id] = default_caller
        prefix = f"Space {binding.label}"
        lines.append(f"{prefix} row {binding.id} kind {binding.kind}")
        if binding.kind == "space" and binding.label not in specs:
            lines.append(f"{prefix} retained outside the stored policy")
            review = True
        if binding.pinned_agent is not None:
            pin = binding.pinned_agent
            lines.append(f"{prefix} pinned agent {pin}")
            if names[pin] != 1 or pin not in door.agents:
                lines.append(f"{prefix} pinned agent needs review")
                review |= binding.id in affected_spaces
        if binding.agent_id is not None:
            owner = agents.get(binding.agent_id)
            lines.append(f"{prefix} claimed by {binding.agent_id}")
            if owner is None or owner != binding.agent_name or owner not in door.agents:
                lines.append(f"{prefix} agent claim needs review")
                review |= binding.id in affected_spaces

    for name, spec in sorted(specs.items()):
        prefix = f"Space {name}"
        space_id = ids.named.get(name)
        if space_id is None:
            lines.append(f"{prefix} has no stored row")
            review = True
        carried = carried_added_or_changed(
            {"meetings": [], "drive": {}, "integrations": []},
            {key: value for key, value in spec.carried_settings.items() if value is not None},
        )
        for key in sorted(carried):
            lines.append(f"{prefix} carried setting {key} needs conversion")
            review = True
        owner = default_caller

        sources = set(requested)
        if owner is not None:
            sources.update(aliases.get(owner, ()))
        for room in spec.rooms or rooms_outside_named:
            if (caller := pinned_callers.get(room)) is not None:
                sources.update(aliases.get(caller, ()))
        if space_id is not None:
            sources.update(
                outcome.source.tool_key.partition("/")[0]
                for outcome in report.outcomes
                if outcome.source.space_id == space_id
            )
        old = sorted(sources.intersection(spec.mcp_servers))
        planned.append(
            PlannedSpace(
                spec=spec,
                space_id=space_id,
                agent_id=owner,
                old_servers=tuple(old),
                retained_settings=tuple(
                    sorted(
                        server
                        for server, block in spec.server_settings.items()
                        if block and server in sources
                    )
                ),
                carried=tuple(sorted(carried)),
                receiver_present=door.name in spec.mcp_servers,
            )
        )
        if old:
            lines.append(f"{prefix} old servers {', '.join(old)}")
            review = True
        for server, block in sorted(spec.server_settings.items()):
            if block and server in sources:
                lines.append(f"{prefix} settings retained for {server}")
                review = True
            if block and server == door.name:
                lines.append(f"{prefix} receiver settings already present")
        present = door.name in spec.mcp_servers
        status = "present" if present else "missing"
        lines.append(f"{prefix} receiver {door.name} {status}")
        for room in sorted(spec.rooms):
            lines.append(f"{prefix} room {room}")
            if space_id is None or ids.pinned.get(room) != space_id:
                lines.append(f"Room {room} has a different stored Space")
                review = True

    for room, space_id in sorted(ids.pinned.items()):
        held = rows.get(space_id)
        lines.append(f"Room {room} Space {space_id}")
        if held is None:
            lines.append(f"Room {room} has an unknown Space")
            review = True
        elif held.kind == "space":
            declared = specs.get(held.label)
            if declared is None or room not in declared.rooms:
                lines.append(f"Room {room} is outside the stored Space policy")
                review = True

    for room, agent in sorted(pins.items()):
        line = f"Room {room} agent {agent}"
        if pinned_callers[room] is None:
            line += f" is not served by {door.name}"
        lines.append(line)

    for outcome in report.outcomes:
        row = outcome.source
        if row.space_id is not None and row.space_id not in rows:
            lines.append(f"Rule {row.tool_key} refers to an unknown Space")
            review = True
    routing = spaces_from(ids, policy, on=True)
    workspace_agent = callers.get(routing.workspace) if routing.workspace is not None else None
    placements = [RulePlace(None, None, workspace_agent)]
    for name, space_id in sorted(routing.named.items()):
        placements.append(RulePlace(None, name, callers.get(space_id)))

    # A room rule still needs a served placement in its source room. Broad rules are
    # projected only at rooms the receiver serves.
    rooms = set(routing.pinned) | set(pins)
    rooms.update(row.channel_id for row in report.saved_rules if row.channel_id is not None)
    for room in sorted(rooms):
        space_id = routing.pinned.get(room)
        fallback = callers.get(space_id) if space_id is not None else workspace_agent
        caller = pinned_callers.get(room, fallback)
        if caller in served:
            placements.append(RulePlace(room, None, caller))
        if space_id is not None:
            continue
        for name, space_id in sorted(routing.named.items()):
            if not specs[name].rooms:
                caller = pinned_callers.get(room, callers.get(space_id))
                if caller in served:
                    placements.append(RulePlace(room, name, caller))

    return SpacePlan(
        base=base,
        enabled=enabled,
        routing=routing,
        placements=tuple(placements),
        bindings=tuple(bindings),
        pins=tuple(sorted(pins.items())),
        named=tuple(planned),
        lines=tuple(lines),
        review=review,
    )
