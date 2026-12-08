"""The made-up test world's data: its counts, its accessors and its workspace file."""

from dataclasses import fields
from types import MappingProxyType

from daimon.core.ids import person_identity, room_platform
from daimon.testing.world import WORLD, WorldData, world_file


def test_the_world_matches_the_model_counts() -> None:
    rooms = list(WORLD.rooms.values())
    assert len(WORLD.people) == 12
    assert len(WORLD.with_person) == 11
    assert set(WORLD.people) - set(WORLD.with_person) == {"desk"}
    assert len(WORLD.role_names) == 4
    assert len(rooms) == 13
    assert {room_platform(room.key) for room in rooms} == {"discord"}
    assert [room.key for room in rooms if room.parent is not None] == [WORLD.t1]
    assert room_platform(WORLD.slack_public) == "slack"
    assert sum(len(room.readers) for room in rooms) == 35
    late = {(room.key, login) for room in rooms for login in room.history_from}
    assert late == {(WORLD.nohist, "carol")}, "one late joiner, in late-joiners"
    assert set(WORLD.rooms[WORLD.nohist].history_from) <= set(WORLD.rooms[WORLD.nohist].readers)
    assert dict(WORLD.unlisted) == {
        WORLD.announce: "anyone",
        WORLD.lobby: "workspace_full_members",
    }
    assert len(WORLD.groups) == 6
    assert "records" not in {field.name for field in fields(WorldData)}


def test_the_accessors_read_the_world() -> None:
    assert WORLD.did("alice") == person_identity("discord", WORLD.guild, "1001")
    assert WORLD.room("201", "301") == WORLD.t1
    assert WORLD.rooms[WORLD.t1].parent == WORLD.team == WORLD.room("201")
    assert WORLD.name_of(WORLD.inbound) == "intake"
    readers = {login for room in WORLD.rooms.values() for login in room.readers}
    assert readers <= set(WORLD.people)
    roles = {role for person in WORLD.people.values() for role in person.role_ids}
    assert roles == set(WORLD.role_names)


def test_the_world_file_is_read_only_and_writes_a_next_revision() -> None:
    first = WORLD.file
    assert first == world_file()
    assert (first["workspace"], first["revision"], "parent" in first) == (WORLD.key, 1, False)
    assert first["sources"] == (
        {"kind": "discord", "connection": "discord-main"},
        {"kind": "demo", "connection": "demo-records"},
    )
    assert first["tool_families"] == (
        {"key": "notes", "connection": "notes-demo", "users": "staff"},
    )
    assert "source_exceptions" not in first
    assert isinstance(first, MappingProxyType)
    assert isinstance(first["groups"], MappingProxyType)
    assert first["domains"] == ("example.com",)
    second = world_file(revision=2, parent=1, team_rooms=[])
    assert (second["revision"], second["parent"], second["team_rooms"]) == (2, 1, ())
    assert first["team_rooms"] != ()
