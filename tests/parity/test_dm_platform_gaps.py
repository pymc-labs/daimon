"""Executable record of where DM access differs by platform, and why.

A grant's groups are each platform's own: Discord roles come with the member,
Slack user groups need the `usergroups:read` scope (an existing install must be
reinstalled), and Teams groups are teams the app is installed in, read with the
team roster permission; Entra groups would need tenant-wide consent. A Teams
personal chat routes by the same grants and follows the same DM settings. Only Discord
runs a watch's fire in a DM, so a callback watch made in a Slack DM is refused.
A Discord DM can reach several servers, so a card there names the one answering and
offers another; a Slack or Teams DM belongs to one workspace, so it has no such card.
A reminder outlives the conversation it was set in: Discord runs it as a fresh private
turn, and Slack, which has no such turn, says what it was for.
No database -- this is a scope check.
"""

from __future__ import annotations

import inspect
import uuid
from pathlib import Path

import pytest
import yaml
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.door_routine import decide_private_read
from daimon.core.features.registry import FEATURES
from daimon.core.slack_oauth import SLACK_BOT_SCOPES
from daimon.core.stores.watches import require_delivery

REPO_ROOT = Path(__file__).resolve().parents[2]

# Claude's proven private DM job may read personal Google data. Hosted DM jobs refuse
# that path until their private-job proof is implemented; the real-row refusal is in
# packages/core/tests/test_door_routine_hosted.py.
HOSTED_DM_PERSONAL_GOOGLE_GAP = "hosted DM jobs refuse personal Google reads"


def test_hosted_dm_personal_google_difference_is_explicit() -> None:
    source = inspect.getsource(decide_private_read)
    assert HOSTED_DM_PERSONAL_GOOGLE_GAP
    assert "credential.provider != MANAGED_AGENTS.provider" in source
    assert "REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE" in source


def test_slack_dm_groups_when_listed_then_need_the_user_groups_scope() -> None:
    manifest = yaml.safe_load((REPO_ROOT / "docs/slack-app-manifest.yaml").read_text())
    assert "usergroups:read" in manifest["oauth_config"]["scopes"]["bot"], "the manifest asks"
    assert "usergroups:read" in SLACK_BOT_SCOPES, "the install link asks, so a reinstall adds it"


def test_teams_dm_groups_when_listed_then_are_installed_teams_only() -> None:
    manifest = yaml.safe_load((REPO_ROOT / "docs/teams-app-manifest.yaml").read_text())
    granted = [p["name"] for p in manifest["authorization"]["permissions"]["resourceSpecific"]]
    assert "TeamMember.Read.Group" in granted, "a team's roster is read per installed team"
    assert "GroupMember.Read.All" not in str(manifest), "no tenant-wide group consent"


def test_teams_personal_chats_when_routed_then_follow_the_dm_settings() -> None:
    """Applied in `TeamsApp._answer_burst`, `teams.app._history_depth` and admission."""
    assert FEATURES["direct_messages"].on_platform("teams"), "Teams DMs follow the grants"
    for key in ("dm_debounce_seconds", "dm_history_depth", "dm_memory_read_only"):
        assert FEATURES[key].on_platform("teams"), f"{key} applies to a personal chat"


def _platforms_with(name: str) -> set[str]:
    adapters = REPO_ROOT / "packages/adapters"
    return {
        path.relative_to(adapters).parts[0]
        for path in adapters.glob("*/daimon/**/*.py")
        if name in path.read_text()
    }


def test_the_who_is_answering_card_when_a_dm_can_reach_several_servers_then_discord_only() -> None:
    assert _platforms_with("reminder_due") == {"discord"}


def test_a_reminder_of_a_replaced_conversation_when_due_then_runs_or_is_told() -> None:
    assert _platforms_with("run_dm_timer") == {"discord"}
    assert _platforms_with("tell_lapsed_reminders") == {"slack"}


def test_watches_when_made_in_a_dm_then_report_there_on_discord_only() -> None:
    """A Discord DM watch's fires run as fresh private turns there (`_run_watch_report`);
    Slack has no such path, so it refuses rather than never report."""

    def made_in_dm(platform: str) -> ContinuationRequest:
        return ContinuationRequest(
            tenant_id=uuid.uuid4(), platform=platform, parent_channel_id="D1",
            thread_id="dm:scope", requester_account_id=uuid.uuid4(),
            requester_external_user_id="U1", target_ma_agent_id="agent", target_name="agent",
            requested_work=None, reason="watch_fired", idempotency_key=uuid.uuid4(),
        )  # fmt: skip

    assert require_delivery(made_in_dm("discord"), "thread") == "dm", "Discord DMs the owner"
    with pytest.raises(ValueError, match="made in a DM here"):
        require_delivery(made_in_dm("slack"), "thread")
