"""Compare what holds each agent back before and after a server move, place by place.

An agent's saved rule on the old server holds wherever that agent runs. The receiver reads the
rules of the Space a call is in, so a rule that another Space holds does not follow the agent
there. Who usually answers in a place is not asked: a routine, a hand-off or a helper can run
any agent in any of them.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass

from daimon.core.config import DoorServer
from daimon.core.door_selection import operator_permits_door_read
from daimon.core.space_access import NoRoom, Place, Room, Standing, rule_sources, server_rules
from daimon.core.spaces import WORKSPACE
from daimon.core.stores.agent_tool_rules import call_matches, resolve_call
from daimon.core.stores.spaces import rule_rows_for_agent
from daimon.core.tool_safety import (
    ResolvedAgentToolRule,
    ToolSafetyPolicy,
    operator_denied_key,
    stricter_agent_tool_rule,
)

from .swap_report import ProjectedRules, SwapReport
from .swap_spaces import SpacePlan

_OTHER_ROOMS = "other rooms"
"""Stands for every room that no pin, Space or saved rule names."""


@dataclass(frozen=True)
class Reach:
    looser: tuple[str, ...]
    """A line for each restriction that would no longer hold somewhere."""
    without_reads: frozenset[str]
    """Agents that could use none of the receiver's reads in any Space that attaches it."""


def _places(spaces: SpacePlan) -> list[tuple[str | None, str]]:
    """Each room, and no room (a private chat), with each Space a call there can be in."""
    routing = spaces.routing
    by_id = {space_id: name for name, space_id in routing.named.items()}
    roomless = [
        space.spec.name
        for space in spaces.named
        if space.spec.name in routing.named and not space.spec.rooms
    ]
    found: list[tuple[str | None, str]] = [
        (None, name) for name in (WORKSPACE, *sorted(routing.named))
    ]
    # A moving agent can run in a pinned room even if its usual caller cannot use the receiver.
    rooms = set(routing.pinned) | {
        place.room for place in spaces.placements if place.room is not None
    }
    for room in (*sorted(rooms), _OTHER_ROOMS):
        if room in routing.pinned:
            # A room set has no name: the room's own Space stands in for the workspace's.
            found.append((room, by_id.get(routing.pinned[room], WORKSPACE)))
        else:
            found.extend((room, name) for name in (WORKSPACE, *roomless))
    return found


def _named(room: str | None, space: str) -> str:
    where = "private chats" if room is None else room if room == _OTHER_ROOMS else f"room {room}"
    return f"{where} in {'the workspace' if space == WORKSPACE else f'Space {space}'}"


def _held(rules: dict[str, ResolvedAgentToolRule], tool: str) -> ResolvedAgentToolRule | None:
    return stricter_agent_tool_rule(rules.get(tool), rules.get("*"))


def compare_reach(
    report: SwapReport,
    projected: ProjectedRules,
    spaces: SpacePlan,
    door: DoorServer,
    policy: ToolSafetyPolicy,
    platform: str,
) -> Reach:
    places = _places(spaces)
    attaching = {space.spec.name for space in spaces.named if space.receiver_present}
    reads = [
        tool
        for tool, kind in door.door.tools
        if kind == "read"
        and operator_permits_door_read(policy, server=door.name, tool=tool, arguments=None)
    ]
    old_rows = (*report.saved_rules, *(item.source for item in report.outcomes))
    looser: list[str] = []
    without_reads: set[str] = set()
    for agent in report.inventory.agents:
        carried = {
            (item.source.tool_key, item.source.server_url, item.successor.new)
            for item in report.outcomes
            if item.source.agent_id == agent.id and item.status in ("proposed", "already_saved")
        }
        lost: dict[tuple[str, str, str], list[str]] = defaultdict(list)
        readable = False
        for room, space in places:
            place = Place(
                report.tenant_id,
                platform,
                NoRoom("operator projection") if room is None else Room.of(room, platform),
                None,
                standing=Standing((space,), "stored Space projection"),
                known=True,
            )
            rows = rule_rows_for_agent(
                projected.rows, agent=agent.id, spaces=rule_sources(place, spaces.routing)
            )
            after = server_rules(
                place, spaces.routing, rules=rows, server_url=report.destination_url
            )

            if space in attaching:
                readable |= any(
                    (rule := _held(after, tool)) is None or rule.rule == "allow" for tool in reads
                )
            for key, url, new in sorted(carried, key=str):
                before = resolve_call(
                    call_matches(
                        old_rows,
                        tenant_id=report.tenant_id,
                        agent_id=agent.id,
                        tool_key=key,
                        server_url=url,
                        channel_id=room,
                    )
                )
                if new is None or before is None or before.rule == "allow":
                    continue
                if operator_denied_key(policy, server_name=door.name, tool_name=new) is not None:
                    continue
                now = _held(after, new)
                if stricter_agent_tool_rule(now, before) != now:
                    result = f"{now.rule}/{now.scope}" if now is not None else "unrestricted"
                    lost[
                        key, f"{before.rule}/{before.scope}", f"{door.name}/{new} would be {result}"
                    ].append(_named(room, space))
        looser.extend(
            f"Agent {agent.name} ({agent.id}) blocked. {key} is {before} today and {result} in "
            + ", ".join(where)
            for (key, before, result), where in lost.items()
        )
        if not readable:
            without_reads.add(agent.id)
    return Reach(tuple(looser), frozenset(without_reads))
