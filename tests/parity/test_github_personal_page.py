"""GitHub page controls for each platform and each kind of viewer."""

from __future__ import annotations

import uuid
from types import SimpleNamespace

import discord
import pytest
from daimon.adapters.discord.agent_setup.github_home import GitHubHomeView
from daimon.adapters.discord.agent_setup.state import PanelState
from daimon.adapters.slack.agent_setup.panel_views import build_github_home_view
from daimon.adapters.slack.agent_setup.state import PanelMetadata
from daimon.core.roster import RosterAgent


@pytest.mark.parametrize("platform", ["discord", "slack"])
@pytest.mark.parametrize("offered", [False, True])
@pytest.mark.parametrize("role", ["platform_admin", "setup_admin", "owner", "member"])
@pytest.mark.parametrize("linked", [False, True])
def test_github_page_buttons_follow_the_same_offer_table(
    platform: str, offered: bool, role: str, linked: bool
) -> None:
    platform_admin = role == "platform_admin"
    linked_login = "alice" if linked else None
    if platform == "discord":
        agent = RosterAgent(
            name="helper", ma_agent_id="ag_helper", model_id="model", is_built_in=False
        )
        state = PanelState(
            roster=[],
            selected=None,
            account_id=uuid.uuid4(),
            guild_id=123,
            is_admin=role in {"platform_admin", "setup_admin"},
            github_link_offered=offered,
            owned_agent_ids={agent.ma_agent_id} if role == "owner" else set(),
        )
        view = GitHubHomeView(
            state,
            runtime=SimpleNamespace(),  # type: ignore[arg-type]
            allowed_user_id=7,
            agent_counts=((agent, 1),),
            platform_admin=platform_admin,
            linked_login=linked_login,
        )
        labels = [
            child.label for child in view.walk_children() if isinstance(child, discord.ui.Button)
        ]
    else:
        view = build_github_home_view(
            PanelMetadata(team_id="T", channel_id="C", view="github_home"),
            agent_counts=(("helper", 1),),
            is_platform_admin=platform_admin,
            github_link_offered=offered,
            linked_login=linked_login,
        )
        labels = [
            element["text"]["text"]
            for block in view["blocks"]
            if block["type"] == "actions"
            for element in block["elements"]
        ]
        assert ("helper: 1 repo" in str(view["blocks"])) is platform_admin

    if offered:
        assert ("Use another GitHub account" if linked else "Link GitHub") in labels
        assert ("Connect repos" in labels) is platform_admin
        assert "Connect GitHub" not in labels
    else:
        assert "Link GitHub" not in labels
        assert "Connect repos" not in labels
        assert "Connect GitHub" in labels
