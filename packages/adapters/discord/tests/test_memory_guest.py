"""A Space guest has no chat command for reading an agent's stored notes."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

import pytest
from daimon.adapters.discord.commands.memory import MemoryCog
from daimon.core import spaces
from daimon.core.channel_visibility import DISCORD_READ_HISTORY, DISCORD_VIEW_CHANNEL
from daimon.core.memory_view import parse_memory_args
from daimon.core.spaces import Call, decide

GUILD = "700000000000000001"
MEMBER_ROLE = "710000000000000001"
GUEST_ROLE = "710000000000000004"
ROOM = "720000000000000001"
THREAD = "730000000000000001"
VIEW = DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY


@pytest.mark.parametrize("place", [ROOM, THREAD], ids=["room", "thread"])
def test_a_guest_with_a_spaces_role_in_a_room_and_in_a_thread_has_no_command_or_view_that_shows_the_room_agents_stored_memory(
    place: str,
) -> None:
    now = datetime(2026, 12, 30, tzinfo=UTC)
    policy = spaces.from_yaml_spaces(
        {"team": {"member_roles": [MEMBER_ROLE], "guest_roles": [GUEST_ROLE], "rooms": [ROOM]}}
    )
    facts = {
        "now": now.isoformat(),
        "state": {"complete": True, "fresh_until": (now + timedelta(hours=1)).isoformat()},
        "guild": {"id": GUILD, "owner": "nobody"},
        "roles": {GUILD: VIEW, MEMBER_ROLE: 0, GUEST_ROLE: 0},
        "rooms": [
            {
                "id": ROOM,
                "type": 0,
                "parent": None,
                "overwrites": [[0, GUILD, 0, VIEW], [1, "member", VIEW, 0], [1, "guest", VIEW, 0]],
            },
            {"id": THREAD, "type": 11, "parent": ROOM, "overwrites": []},
        ],
        "members": [
            {"id": "member", "roles": [MEMBER_ROLE], "bot": False, "timed_out_until": None},
            {"id": "guest", "roles": [GUEST_ROLE], "bot": False, "timed_out_until": None},
        ],
        "asker": {"account": "guest-account"},
        "audience_hold": "off",
        "room_facts": {},
        "policy": policy,
    }
    audience = decide(facts, Call(("turn", "discord", "channel"), "guest", place))
    assert audience.spaces == (), "the guest cannot inherit the Space's member access"
    commands = MemoryCog(MagicMock()).memory.commands
    assert [command.name for command in commands] == ["forget-mine"]
    assert parse_memory_args(None).kind == "invalid"
    assert parse_memory_args("/room-agent-secret.md").kind == "invalid"
