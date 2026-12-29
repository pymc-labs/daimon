"""Choose the answering agent from the asker and the place, without I/O."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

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


@dataclass(frozen=True)
class NoAnswer:
    reason: Literal[
        "not_their_space",
        "no_private_agent",
        "several_agents",
        "outside_private_place",
        "not_known",
        "no_agent",
    ]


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
        agents = {space.agent for space in candidates if space.agent is not None}
        if len(agents) == 1:
            return Answers(next(iter(agents)), 1)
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


@dataclass(frozen=True)
class Origin:
    """The responder and Space recorded where carried work was made."""

    agent: str | None
    space: str | None
    outside: bool | None = None


def may_carry(source: Origin | None, now: Origin) -> bool:
    """Read earlier work only when its recorded origin still answers here."""
    from daimon.core.session_compat import space_binding_changed

    return (
        source is not None
        and source.agent is not None
        and not starts_over(
            source.agent, now.agent, was_outside=source.outside, outside=now.outside
        )
        and not space_binding_changed(source.space, now.space)
    )


def answering_agent_changed(native_refs: Mapping[str, str], now: str) -> bool:
    """Reuse only when the binding proves who answered its previous turn.

    Provider-native agent refs identify a runtime resource, not necessarily the
    person-facing responder. An old binding without an answer record starts clean.
    """
    return starts_over(native_refs.get("answers"), now)
