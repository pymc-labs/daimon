"""The same plain words on Discord, Slack and Teams, a blank line between lines.

Each adapter keeps its own copy of these refusals (none may import another),
so this is the guard that they stay word for word the same.
"""

from __future__ import annotations

from daimon.adapters.discord.agent_setup import add_skill as discord_add_skill
from daimon.adapters.discord.agent_setup import authz as discord_authz
from daimon.adapters.discord.agent_setup.mcp_access import CODING_TOOLS_REFUSAL
from daimon.adapters.discord.errors import error_lines as discord_error_lines
from daimon.adapters.slack import agent_policy as slack_policy
from daimon.adapters.slack.agent_setup.coding_tools import NEEDS_ADMIN_MESSAGE
from daimon.adapters.slack.errors import render_error_text as slack_error_text
from daimon.adapters.teams import add_skill as teams_add_skill
from daimon.adapters.teams import credential_requests as teams_requests
from daimon.adapters.teams import setup_panel as teams_setup
from daimon.adapters.teams.app import failure_notice as teams_failure_notice
from daimon.adapters.web.refusals import refusal_for as web_refusal_for
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.notices import PUBLISHING_HOLD_LINES

STARTING = (
    "You can't change a starting agent.\n\n"
    "Ask me to make you a new agent, or ask an admin to copy this one."
)
SHARED = (
    "Changing this agent's keys or connections needs its owner or an admin, "
    "and connecting a repo needs an admin.\n\n"
    "Ask me to draft a request for an admin, or to make you a new agent."
)
SHARED_SKILLS = (
    "Adding skills from a repo needs an admin.\n\n"
    "Ask me to draft a request for an admin, or to make you a new agent."
)
CODING_TOOLS = (
    "Only an admin or this agent's owner can make a coding key.\n\n"
    'Ask one of them to open this agent\'s Details and press "Use from your coding tools".'
)
#: Teams has no owner coding keys yet, so its panel names only an admin.
TEAMS_CODING_TOOLS = (
    "Only an admin can make a coding key here.\n\n"
    'Ask an admin to open this agent\'s Details and press "Use from your coding tools".'
)


def test_starting_agent_refusal_is_the_same_everywhere() -> None:
    assert {
        slack_policy.MANAGED_AGENT_MESSAGE,
        discord_authz._SYSTEM_AGENT_MESSAGE,  # pyright: ignore[reportPrivateUsage]
        discord_add_skill.BUILT_IN_MESSAGE,
        teams_add_skill.BUILT_IN,
    } == {STARTING}


def test_shared_agent_refusals_are_the_same_everywhere() -> None:
    assert {
        slack_policy.SHARED_AGENT_MESSAGE,
        discord_authz._SHARED_AGENT_MESSAGE,  # pyright: ignore[reportPrivateUsage]
        teams_requests._SHARED_AGENT,  # pyright: ignore[reportPrivateUsage]
    } == {SHARED}
    assert {
        slack_policy.SHARED_AGENT_SKILLS_MESSAGE,
        teams_requests._SHARED_AGENT_SKILLS,  # pyright: ignore[reportPrivateUsage]
    } == {SHARED_SKILLS}


def test_coding_tools_refusal_is_the_same_everywhere() -> None:
    assert {CODING_TOOLS_REFUSAL, NEEDS_ADMIN_MESSAGE} == {CODING_TOOLS}
    assert teams_setup.NEEDS_ADMIN == TEAMS_CODING_TOOLS


def test_unavailable_publishing_hold_has_a_plain_end_on_each_platform() -> None:
    refused = AdmissionDenied(reason="backend_unsupported", cause="publishing_hold_unavailable")
    expected = "\n\n".join(PUBLISHING_HOLD_LINES)
    web = web_refusal_for(refused)
    assert discord_error_lines(refused) == PUBLISHING_HOLD_LINES
    assert slack_error_text(refused, request_id="") == expected
    assert teams_failure_notice(refused) == expected
    assert (web.title, web.help) == PUBLISHING_HOLD_LINES
