"""The made-up names the test world may write, in one set.

Every role, group, room, organisation, person, source and domain that `daimon.testing.world`
names is one of these, and `packages/testing/tests/test_world_names.py` fails on any other.
Role and room names are often ordinary words, so a list of names to refuse cannot find a real
one; this is a list of names to allow instead. Adding a name here is a reviewed edit: write
a made-up name, never one taken from a real person, company or server.
"""

from __future__ import annotations

#: The workspace, the Slack team and the web chat, by their display names.
_ORGS = frozenset({"Example Co", "Example Slack", "Example Web"})
#: Discord roles, by name.
_ROLES = frozenset({"Crew", "Fellow", "Liaison", "Contractor"})
#: People and shared accounts, by login; `otto` is the demo's outsider, in no room.
_PEOPLE = frozenset(
    {
        *("alice", "bob", "mara", "carol", "dave", "erin", "fiona", "gus", "pat", "sam", "ted"),
        *("desk", "otto"),
    }
)
#: Rooms, groups and the word a closed room's name contains.
_WORDS = frozenset(
    {
        "team",
        "plan-thread",
        "general",
        "build",
        "planning",
        "finance",
        "acme-client",
        "announce",
        "staffonly",
        "tailspin-supplier",
        "intake",
        "lobby",
        "partners-chat",
        "late-joiners",
        "staff",
        "contractors",
        "managers",
        "client-acme",
        "team-x",
        "client",
    }
)
#: Source kinds, connections, tool families and their labels the workspace's file declares.
_SOURCES = frozenset(
    {"discord", "discord-main", "demo", "demo-records", "notes", "notes-demo", "deals"}
)
#: The workspace's email domains.
_DOMAINS = frozenset({"example.com"})

MADE_UP: frozenset[str] = _ORGS | _ROLES | _PEOPLE | _WORDS | _SOURCES | _DOMAINS
"""Every name the test world may write."""
