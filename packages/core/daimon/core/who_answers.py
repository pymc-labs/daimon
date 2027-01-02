"""Choose the answering agent from the asker and the place, without I/O."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, Literal, NewType

from daimon.core.agent_names import normalize_agent_name

if TYPE_CHECKING:
    from daimon.core.spaces import SpaceSpec

PlaceKind = Literal["room", "dm", "web", "mcp", "setup", "helper", "routine", "page"]


@dataclass(frozen=True)
class Place:
    kind: PlaceKind
    platform: str
    channel_id: str | None = None
    parent_id: str | None = None


@dataclass(frozen=True)
class Person:
    internal: bool | None
    role_ids: frozenset[str] | None


@dataclass(frozen=True)
class Setup:
    spaces: tuple[SpaceSpec, ...] = ()
    room_agent: str | None = None
    workspace_agent: str | None = None
    dm_agent: str | None = None
    web_agent: str | None = None
    deployment_agent: str | None = None
    bound_agent: str | None = None


@dataclass(frozen=True)
class Answers:
    agent_name: str
    row: int


NoAnswerReason = Literal[
    "not_their_space",
    "no_private_agent",
    "several_agents",
    "outside_private_place",
    "not_known",
    "no_agent",
]


@dataclass(frozen=True)
class NoAnswer:
    reason: NoAnswerReason


def describe_no_answer(answer: NoAnswer) -> str:
    """The reason a person sees when no agent can answer here."""
    return {
        "not_their_space": "This place is outside their Space.",
        "no_private_agent": "No agent is set up to answer this private chat.",
        "several_agents": "More than one agent matches this person's roles.",
        "outside_private_place": "This private place is not available to this person.",
        "not_known": "This person's roles could not be checked.",
        "no_agent": "There is nothing to answer it.",
    }[answer.reason]


def _named(name: str | None, row: int) -> Answers | NoAnswer:
    return Answers(name, row) if name else NoAnswer("no_agent")


def who_answers(place: Place, person: Person | None, setup: Setup) -> Answers | NoAnswer:
    """The first applicable row of the answering rule; access is checked afterward."""
    if place.kind in {"setup", "helper", "routine", "page"}:
        return _named(setup.bound_agent, 0)
    if person is not None and (person.internal is None or person.role_ids is None):
        return NoAnswer("not_known")
    outside = person is not None and person.internal is False
    if outside and place.kind in {"web", "mcp"}:
        return NoAnswer("outside_private_place")
    if outside:
        assert person is not None and person.role_ids is not None
        matches = [
            space
            for space in setup.spaces
            if space.agent
            and person.role_ids.intersection((*space.member_roles, *space.guest_roles))
        ]
        room_id = place.parent_id or place.channel_id if place.kind == "room" else None
        pinned = [space for space in matches if room_id in space.rooms]
        candidates = pinned or matches
        agents: dict[str, str] = {}
        for space in candidates:
            if space.agent is not None:
                key = normalize_agent_name(space.agent)
                agents[key] = min(agents.get(key, space.agent), space.agent)
        if len(agents) == 1:
            return Answers(next(iter(agents.values())), 1)
        if len(agents) > 1:
            return NoAnswer("several_agents")
        if place.kind == "dm":
            return NoAnswer("no_private_agent")
    if place.kind == "room":
        return _named(
            setup.room_agent or setup.workspace_agent or setup.deployment_agent,
            3,
        )
    if place.kind in {"dm", "web", "mcp"}:
        name = (
            setup.dm_agent
            if place.kind == "dm"
            else setup.web_agent
            if place.kind == "web"
            else None
        )
        return _named(name or setup.workspace_agent or setup.deployment_agent, 4)
    return NoAnswer("no_agent")


def starts_over(
    recorded: str | None,
    now: str | None,
    *,
    was_outside: bool | None = None,
    outside: bool | None = None,
) -> bool:
    """A different answer or changed DM standing needs a fresh conversation."""
    return recorded != now or (
        was_outside is not None and outside is not None and was_outside != outside
    )


HoldRecord = NewType("HoldRecord", str)
"""The hold carried work was made under, as it is stored: a hold key or `NO_HOLD`.

"No hold" is a value of its own, so an absent one (None) can only mean "not recorded". The
type is its own, so a snapshot's `mcp_hold`, where None means no hold, cannot stand in for it.
"""

NO_HOLD: Final = HoldRecord("none")
"""Never a hold key: those name a platform, a channel and a person, joined by colons."""


def hold_record(key: str | None) -> HoldRecord:
    """The record of a known hold: its `mcp_hold.hold_key`, None for no hold."""
    return NO_HOLD if key is None else HoldRecord(key)


def read_hold_record(stored: str | None) -> HoldRecord | None:
    """A record read back from where it was stored; None when none was stored."""
    return None if stored is None else HoldRecord(stored)


@dataclass(frozen=True)
class Origin:
    """The responder, Space and credential hold recorded where carried work was made.

    `hold` is None when it was not recorded, which matches no hold, not even `NO_HOLD`.
    A turn's own side is built by `turn.origin_now.origin_now` only.
    """

    agent: str | None
    space: str | None
    hold: HoldRecord | None
    outside: bool | None = None


def same_hold(source: Origin | None, now: Origin) -> bool:
    """Whether earlier work is known to be made under the hold this turn runs under."""
    return source is not None and source.hold is not None and source.hold == now.hold


def may_carry(source: Origin | None, now: Origin) -> bool:
    """Read earlier work only when its recorded origin still answers here."""
    from daimon.core.session_compat import space_binding_changed

    return (
        source is not None
        and source.agent is not None
        and same_hold(source, now)
        and not starts_over(
            source.agent, now.agent, was_outside=source.outside, outside=now.outside
        )
        and not space_binding_changed(source.space, now.space)
    )
