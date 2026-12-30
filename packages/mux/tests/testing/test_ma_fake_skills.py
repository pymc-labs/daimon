"""The shared provider stand-in applies the observed skills/read rule at agent edits."""

from __future__ import annotations

import pytest
from anthropic import BadRequestError
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler


async def test_skilled_agent_create_and_update_require_read() -> None:
    client = build_fake_anthropic(make_fake_ma_handler(FakeMAState()))
    skill = {"type": "anthropic", "skill_id": "xlsx", "version": "latest"}
    with pytest.raises(BadRequestError, match="skills require the read tool"):
        await client.beta.agents.create(
            name="without-read", model="claude-sonnet-4-5", skills=[skill]
        )

    agent = await client.beta.agents.create(name="plain", model="claude-sonnet-4-5")
    with pytest.raises(BadRequestError, match="skills require the read tool"):
        await client.beta.agents.update(agent.id, version=agent.version, skills=[skill])

    read_tools = [
        {
            "type": "agent_toolset_20260401",
            "configs": [],
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
        }
    ]
    skilled = await client.beta.agents.create(
        name="created-with-read", model="claude-sonnet-4-5", skills=[skill], tools=read_tools
    )
    assert [attached.skill_id for attached in skilled.skills] == ["xlsx"]
    readable = await client.beta.agents.create(
        name="with-read",
        model="claude-sonnet-4-5",
        tools=read_tools,
    )
    updated = await client.beta.agents.update(readable.id, version=readable.version, skills=[skill])
    assert [attached.skill_id for attached in updated.skills] == ["xlsx"]
