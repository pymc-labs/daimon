"""Executable record: every view that lists a channel's skills copes with the most it can hold.

A channel under Dynamic can hold `LOADABLE_SKILL_CAP` skills (50 attached otherwise). Each
platform lists what its own limits allow and counts the rest, and its remove list is a
shorter window onto them, so a long channel never errors.
"""

from __future__ import annotations

import datetime as dt
import json
import uuid

import discord
from daimon.adapters.discord.agent_setup.channel_skills_view import (
    MAX_LIST_CHARS,
    MAX_REMOVE_OPTIONS,
    build_channel_skills_container,
)
from daimon.adapters.slack.agent_setup.panel_views import (
    CHANNEL_SKILLS_REMOVE_INPUT_ID,
    build_channel_skills_form,
)
from daimon.adapters.slack.agent_setup.state import PanelMetadata
from daimon.adapters.teams.channel_settings_card import ChannelSettings, channel_settings_form
from daimon.core.constants import LOADABLE_SKILL_CAP
from daimon.core.stores.domain import ChannelSkillRow

_ROWS = [
    ChannelSkillRow(
        tenant_id=uuid.uuid4(),
        platform="slack",
        channel_id="C1",
        skill_id=f"skill_{i}",
        version="1" * 20,
        name=f"{i:03}" + "n" * 60,
        owner_agent_name=None,
        added_by_account_id=None,
        added_at=dt.datetime(2026, 10, 10, tzinfo=dt.UTC),
    )
    for i in range(LOADABLE_SKILL_CAP)
]


def test_discord_lists_what_fits_and_counts_the_rest() -> None:
    container = build_channel_skills_container(_ROWS, channel_name="growth")
    listing = next(
        i
        for i in container.children
        if isinstance(i, discord.ui.TextDisplay) and i.content.startswith("`")
    )
    assert len(listing.content) <= MAX_LIST_CHARS + 100, "within Discord's 4,000 characters"
    assert listing.content.endswith("more"), "the rest are counted"
    assert MAX_REMOVE_OPTIONS <= 25, "a select shows at most 25 options"


def test_slack_offers_a_window_of_checkboxes_and_says_so() -> None:
    meta = PanelMetadata(team_id="T1", channel_id="C1", view="channel_skills", root_view_id="V1")
    modal = build_channel_skills_form(meta=meta, rows=_ROWS)
    (remove,) = (b for b in modal["blocks"] if b.get("block_id") == CHANNEL_SKILLS_REMOVE_INPUT_ID)
    assert len(remove["element"]["options"]) <= 10, "Slack takes at most 10 checkboxes"
    assert "remove some" in remove["label"]["text"], "the label points at the rest"
    assert len(modal["blocks"]) <= 100, "a modal takes at most 100 blocks"


def test_teams_lists_a_window_and_counts_the_rest() -> None:
    settings = ChannelSettings(
        channel_id="c", label="growth", picker=None, rule=None, skills=tuple(_ROWS)
    )
    card = json.dumps(channel_settings_form(settings), default=lambda o: o.__dict__)
    assert f"and {LOADABLE_SKILL_CAP - 20} more" in card, "the rest are counted"
    assert len(card) < 28 * 1024, "a card is at most 28 KB"
