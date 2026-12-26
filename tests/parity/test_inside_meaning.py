"""One wording for `readers: inside`, and no platform that promises more than it does."""

from __future__ import annotations

import inspect

import pytest
from daimon.adapters.discord.agent_setup.permissions_view import EXPLAINER as DISCORD_NOTE
from daimon.adapters.mcp.tools import channel_rules as rule_tool
from daimon.adapters.mcp.tools._channel_policy import (
    _inside_msg,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.slack.agent_setup.panel_views import PERMISSIONS_NOTE as SLACK_NOTE
from daimon.adapters.teams.channel_settings_card import PERMISSIONS_NOTE as TEAMS_NOTE
from daimon.core.access_policy import ChannelRule
from daimon.core.channel_rules import describe_rule
from daimon.core.platform_words import inside_meaning

PRIVATE_CHAT = "in a private chat to a person who can open it"


@pytest.mark.parametrize(
    ("platform", "opens"),
    [("discord", True), ("slack", False), ("teams", False), ("web", True), (None, True)],
)
def test_only_discord_promises_the_private_chat(platform: str | None, opens: bool) -> None:
    said = inside_meaning(platform)
    assert said.startswith("Daimon repeats this channel only inside it")
    assert (PRIVATE_CHAT in said) is opens
    if platform in ("web", None):
        assert "on Discord also" in said, "says which platform does it"


@pytest.mark.parametrize(
    ("note", "platform"), [(DISCORD_NOTE, "discord"), (SLACK_NOTE, "slack"), (TEAMS_NOTE, "teams")]
)
def test_each_panel_says_what_its_platform_does(note: str, platform: str) -> None:
    assert inside_meaning(platform) in note
    assert (
        describe_rule(ChannelRule(readers="inside"), platform)
        == f"Private: {inside_meaning(platform)}."
    )


def test_the_tool_text_the_model_repeats_says_the_same_without_naming_a_platform() -> None:
    source = " ".join(inspect.getsource(rule_tool).split()).replace("``", "")
    assert "Daimon repeats this channel only inside it, and where the platform has them" in source


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
def test_a_refused_read_says_what_its_platform_does(platform: str) -> None:
    assert inside_meaning(platform) in _inside_msg(platform)
    assert "Do not retry" in _inside_msg(platform)
