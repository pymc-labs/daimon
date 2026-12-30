"""A Space guest has no chat command for reading an agent's stored notes."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock

import discord
import pytest
from daimon.adapters.discord.commands.memory import VIEWS_GONE, MemoryCog
from daimon.core import spaces
from daimon.core.channel_visibility import DISCORD_READ_HISTORY, DISCORD_VIEW_CHANNEL
from daimon.core.discord_card import component_text
from daimon.core.spaces import Call, decide

from .test_memory_command import GUILD_ID, _interaction, _setup

GUILD = str(GUILD_ID)
MEMBER_ROLE = "710000000000000001"
GUEST_ROLE = "710000000000000004"
GUEST_USER = 777
ROOM = "720000000000000001"
THREAD = "730000000000000001"
VIEW = DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY


@pytest.mark.parametrize("place", [ROOM, THREAD], ids=["room", "thread"])
async def test_a_guest_with_a_spaces_role_in_a_room_and_in_a_thread_has_no_command_or_view_that_shows_the_room_agents_stored_memory(
    db_session,
    db_session_factory,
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
            {"id": str(GUEST_USER), "roles": [GUEST_ROLE], "bot": False, "timed_out_until": None},
        ],
        "asker": {"account": "guest-account"},
        "audience_hold": "off",
        "room_facts": {},
        "policy": policy,
    }
    audience = decide(facts, Call(("turn", "discord", "channel"), str(GUEST_USER), place))
    assert audience.spaces == (), "the guest cannot inherit the Space's member access"
    opened: list[str] = []
    runtime = await _setup(
        db_session,
        db_session_factory,
        seed={"/room-agent-secret.md": "room agent secret"},
        opened=opened,
    )
    cog = MemoryCog(MagicMock())
    interaction = _interaction(runtime)
    interaction.channel_id = int(place)
    interaction.user = MagicMock(spec=discord.Member)
    interaction.user.id = GUEST_USER
    interaction.user.roles = [SimpleNamespace(id=int(GUEST_ROLE), is_default=lambda: False)]
    interaction.channel = (
        MagicMock(spec=discord.Thread, parent_id=int(ROOM)) if place == THREAD else MagicMock()
    )
    for request in (None, "/room-agent-secret.md", "forget-mine"):
        await cog.memory.callback(cog, interaction, path=request)
        text = "\n".join(
            component_text(interaction.followup.send.call_args.kwargs["view"].to_components())
        )
        assert "/room-agent-secret.md" not in text and "room agent secret" not in text
        if request != "forget-mine":
            assert text == VIEWS_GONE
    assert opened == [], "no room agent store is opened for a guest command"
