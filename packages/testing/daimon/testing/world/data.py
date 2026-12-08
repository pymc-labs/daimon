"""The made-up test world as data: one Discord server's people, roles and rooms, one Slack room,
and the workspace's file.

The world is one workspace, the Discord server "Example Co" (guild `100`), with web chat over it
("Example Web"). The Slack team `TA` ("Example Slack") is another workspace; only its one
public room is here. People are named by their login, here the same word as their display
name. Ids are made up, and so is every name: each comes from the made-up set in
`daimon.testing.world.names`, and `packages/testing/tests/test_world_names.py` fails on any
other.

Nothing here touches a database. `WORLD` is the one value; `world_file` writes the
workspace's file at any revision, so a test can apply a next one.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from types import MappingProxyType
from typing import Literal

from daimon.core.ids import IdentityRef, RoomKey, discord_room, person_identity, slack_room

type Origin = Literal["home", "unknown"]
"""Where a person comes from: a member of the server, or not known. The directory that
publishes people converts it to its own origin type."""
type Population = Literal["anyone", "workspace_full_members"]
"""Who may read a room without being listed as its reader."""
type JsonValue = str | int | float | bool | None | Sequence[JsonValue] | Mapping[str, JsonValue]
"""A plain value as the workspace's file holds it: read-only lists and mappings of plain values."""


@dataclass(frozen=True, slots=True)
class Person:
    """One account in the server: its Discord user id, its origin and its Discord role ids."""

    login: str
    discord_id: str
    origin: Origin
    role_ids: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Room:
    """One Discord room: its key, its name, the logins that read it, its parent room when it
    is a thread, and where the history of a reader who joined late starts (by login)."""

    key: RoomKey
    name: str
    readers: tuple[str, ...]
    parent: RoomKey | None
    history_from: Mapping[str, datetime] = MappingProxyType({})


@dataclass(frozen=True, slots=True)
class Group:
    """One group of the workspace's file: the Discord roles (by name) and the logins it holds."""

    roles: tuple[str, ...] = ()
    people: tuple[str, ...] = ()


_GUILD = "100"
_SLACK = "TA"
_ROLE_CREW, _ROLE_FELLOW, _ROLE_LIAISON, _ROLE_CONTRACT = "901", "902", "903", "905"
_ROLE_NAMES = {
    _ROLE_CREW: "Crew",
    _ROLE_FELLOW: "Fellow",
    _ROLE_LIAISON: "Liaison",
    _ROLE_CONTRACT: "Contractor",
}

# login: (Discord user id, origin, Discord role ids)
_PEOPLE: dict[str, tuple[str, Origin, tuple[str, ...]]] = {
    "alice": ("1001", "home", (_ROLE_CREW,)),
    "bob": ("1002", "home", (_ROLE_CREW,)),
    "mara": ("1003", "home", (_ROLE_FELLOW,)),
    "carol": ("1004", "home", (_ROLE_CONTRACT,)),
    "dave": ("1005", "home", ()),
    "erin": ("1006", "unknown", ()),
    "fiona": ("1007", "home", (_ROLE_LIAISON,)),
    "gus": ("1008", "home", (_ROLE_CREW,)),
    "pat": ("1009", "home", (_ROLE_CONTRACT,)),
    "sam": ("1010", "home", ()),
    "ted": ("1011", "home", (_ROLE_CREW,)),
    "desk": ("1012", "home", ()),
}
# `desk` is a shared account: it has no person.
_WITH_PERSON = tuple(login for login in _PEOPLE if login != "desk")

_TEAM, _T1 = discord_room(_GUILD, "201"), discord_room(_GUILD, "201", "301")
_GENERAL, _BUILD = discord_room(_GUILD, "202"), discord_room(_GUILD, "203")
_FINANCE, _ACME = discord_room(_GUILD, "204"), discord_room(_GUILD, "205")
_ANNOUNCE, _STAFFONLY = discord_room(_GUILD, "206"), discord_room(_GUILD, "207")
_TAILSPIN, _INBOUND = discord_room(_GUILD, "208"), discord_room(_GUILD, "209")
_LOBBY, _OUTSIDE = discord_room(_GUILD, "210"), discord_room(_GUILD, "211")
_NOHIST = discord_room(_GUILD, "212")

# key: (name, readers, parent)
_ROOMS: dict[RoomKey, tuple[str, tuple[str, ...], RoomKey | None]] = {
    _TEAM: ("team", ("alice", "bob", "mara"), None),
    _T1: ("plan-thread", ("alice", "bob", "mara"), _TEAM),
    _GENERAL: ("general", ("alice", "bob", "mara", "carol", "fiona", "gus"), None),
    _BUILD: ("build", ("alice", "carol"), None),
    _FINANCE: ("finance", ("bob", "fiona"), None),
    _ACME: ("acme-client", ("alice", "dave"), None),
    _ANNOUNCE: ("announce", ("alice", "bob"), None),
    _STAFFONLY: ("staffonly", ("alice", "bob", "gus"), None),
    _TAILSPIN: ("tailspin-supplier", ("alice", "bob", "sam"), None),
    _INBOUND: ("intake", ("alice", "bob"), None),
    _LOBBY: ("lobby", ("ted",), None),
    _OUTSIDE: ("partners-chat", ("alice", "bob", "sam"), None),
    _NOHIST: ("late-joiners", ("alice", "bob", "carol"), None),
}
# carol joined late-joiners on 6 December: her history of the room starts then, so she reads
# none of its stored history, though she reads what is said there from then on.
_HISTORY_FROM: dict[RoomKey, dict[str, datetime]] = {
    _NOHIST: {"carol": datetime(2026, 12, 6, tzinfo=UTC)},
}
_UNLISTED: dict[RoomKey, Population] = {
    _ANNOUNCE: "anyone",
    _LOBBY: "workspace_full_members",
}
_GROUPS = {
    "staff": Group(roles=("Crew", "Fellow", "Liaison")),
    "finance": Group(people=("bob", "fiona")),
    "contractors": Group(roles=("Contractor",)),
    "managers": Group(people=("mara",)),
    "client-acme": Group(people=("alice", "dave")),
    "team-x": Group(people=("alice", "mara")),
}


@dataclass(frozen=True, slots=True)
class WorldData:
    """The test world: its people, roles, rooms, unlisted populations, groups and file.

    The room fields are the keys of the rooms tests name most; `rooms` holds them all.
    """

    guild: str
    slack_team: str
    key: str
    discord_name: str
    slack_name: str
    web_name: str
    people: Mapping[str, Person]
    with_person: tuple[str, ...]
    role_crew: str
    role_fellow: str
    role_liaison: str
    role_contract: str
    role_names: Mapping[str, str]
    rooms: Mapping[RoomKey, Room]
    team: RoomKey
    t1: RoomKey
    general: RoomKey
    build: RoomKey
    finance: RoomKey
    acme: RoomKey
    announce: RoomKey
    staffonly: RoomKey
    tailspin: RoomKey
    inbound: RoomKey
    lobby: RoomKey
    outside: RoomKey
    nohist: RoomKey
    slack_public: RoomKey
    unlisted: Mapping[RoomKey, Population]
    groups: Mapping[str, Group]
    file: Mapping[str, JsonValue]

    def did(self, login: str) -> IdentityRef:
        """A person's Discord identity, as `person_identity` makes it in the world's server."""
        return person_identity("discord", self.guild, self.people[login].discord_id)

    def room(self, channel: str, thread: str | None = None) -> RoomKey:
        """The key of a channel, or of a thread in it, in the world's server."""
        return discord_room(self.guild, channel, thread)

    def name_of(self, key: RoomKey) -> str:
        """A room's name, as the workspace's file writes it."""
        return self.rooms[key].name


def _frozen(value: JsonValue) -> JsonValue:
    if isinstance(value, str | int | float | bool) or value is None:
        return value
    if isinstance(value, Mapping):
        return _frozen_mapping(value)
    return tuple(_frozen(item) for item in value)


def _frozen_mapping(mapping: Mapping[str, JsonValue]) -> Mapping[str, JsonValue]:
    return MappingProxyType({k: _frozen(v) for k, v in mapping.items()})


def _group_line(group: Group) -> dict[str, JsonValue]:
    line: dict[str, JsonValue] = {}
    if group.roles:
        line["roles"] = list(group.roles)
    if group.people:
        line["people"] = list(group.people)
    return line


def world_file(
    revision: int = 1, parent: int | None = None, **over: JsonValue
) -> Mapping[str, JsonValue]:
    """The workspace's file as a person writes it: roles and rooms by name, people by login.

    It declares Discord and one made-up source and family. `parent` names the revision it
    follows, and each keyword in `over` replaces that top-level line. The result is read-only.
    """
    lines: dict[str, JsonValue] = {
        "workspace": f"discord:{_GUILD}",
        "revision": revision,
        "staff": "staff",
        "groups": {name: _group_line(group) for name, group in _GROUPS.items()},
        "team_rooms": [
            {
                "room": _ROOMS[_TAILSPIN][0],
                "why": "supplier digests keep their meeting notes",
                "by": "alice",
            }
        ],
        "sealed_rooms": {"inside": [_ROOMS[_INBOUND][0]]},
        "closed_rooms": {"name_contains": ["client"]},
        "sources": [
            {"kind": "discord", "connection": "discord-main"},
            {"kind": "demo", "connection": "demo-records"},
        ],
        "tool_families": [{"key": "notes", "connection": "notes-demo", "users": "staff"}],
        "shared_accounts": [
            {"account": "desk", "used_by": ["alice", "bob"], "why": "the sales desk laptop"}
        ],
        "domains": ["example.com"],
    }
    if parent is not None:
        lines["parent"] = parent
    lines.update(over)
    return _frozen_mapping(lines)


WORLD = WorldData(
    guild=_GUILD,
    slack_team=_SLACK,
    key=f"discord:{_GUILD}",
    discord_name="Example Co",
    slack_name="Example Slack",
    web_name="Example Web",
    people=MappingProxyType({login: Person(login, *facts) for login, facts in _PEOPLE.items()}),
    with_person=_WITH_PERSON,
    role_crew=_ROLE_CREW,
    role_fellow=_ROLE_FELLOW,
    role_liaison=_ROLE_LIAISON,
    role_contract=_ROLE_CONTRACT,
    role_names=MappingProxyType(_ROLE_NAMES),
    rooms=MappingProxyType(
        {
            key: Room(key, name, readers, parent, MappingProxyType(_HISTORY_FROM.get(key, {})))
            for key, (name, readers, parent) in _ROOMS.items()
        }
    ),
    team=_TEAM,
    t1=_T1,
    general=_GENERAL,
    build=_BUILD,
    finance=_FINANCE,
    acme=_ACME,
    announce=_ANNOUNCE,
    staffonly=_STAFFONLY,
    tailspin=_TAILSPIN,
    inbound=_INBOUND,
    lobby=_LOBBY,
    outside=_OUTSIDE,
    nohist=_NOHIST,
    slack_public=slack_room(_SLACK, "CPUB"),
    unlisted=MappingProxyType(_UNLISTED),
    groups=MappingProxyType(_GROUPS),
    file=world_file(),
)
"""The one test world."""
