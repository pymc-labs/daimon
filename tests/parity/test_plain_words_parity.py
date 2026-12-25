"""The same plain words on Discord, Slack and Teams, a blank line between lines.

Each adapter keeps its own copy of most of these refusals (none may import
another), so this is the guard that they stay word for word the same.
"""

from __future__ import annotations

import anthropic
import httpx
import pytest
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
from daimon.adapters.web.refusals import failed as web_failed
from daimon.adapters.web.refusals import refusal_for as web_refusal_for
from daimon.core.errors import TurnError
from daimon.core.turn import TerminationReason, render_termination_notice
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.notices import PUBLISHING_HOLD_LINES
from mux.contracts.errors import ProviderErrorCategory
from mux.errors import ProviderError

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


def _anthropic_error(status: int) -> anthropic.APIStatusError:
    request = httpx.Request("POST", "https://api.anthropic.com/v1/sessions")
    return anthropic.APIStatusError(
        "busy", response=httpx.Response(status, request=request), body=None
    )


@pytest.mark.parametrize(
    "busy",
    [
        ProviderError("rate_limited", retryable=True),
        ProviderError("overloaded", retryable=True),
        _anthropic_error(429),
        _anthropic_error(529),
    ],
    ids=["rate limited", "overloaded", "Claude 429", "Claude 529"],
)
@pytest.mark.parametrize("wrapped", [False, True], ids=["preparing", "answering"])
def test_a_busy_ai_service_reads_as_a_rate_limited_answer_everywhere(
    busy: Exception, wrapped: bool
) -> None:
    error = TurnError(kind="upstream", cause=busy) if wrapped else busy
    limited = render_termination_notice(TerminationReason.RATE_LIMITED)
    assert limited is not None
    lines = (limited.title, limited.next_step)
    web = web_failed(error)
    assert discord_error_lines(error) == lines
    assert slack_error_text(error, request_id="") == "\n\n".join(lines)
    assert teams_failure_notice(error) == "\n\n".join(lines)
    assert (web.title, web.help) == lines


@pytest.mark.parametrize("category", ["auth", "permission", "invalid_request"])
def test_a_refusing_ai_service_never_reads_as_busy(category: ProviderErrorCategory) -> None:
    refused = ProviderError(category, retryable=False)
    limited = render_termination_notice(TerminationReason.RATE_LIMITED)
    assert limited is not None
    for shown in (
        discord_error_lines(refused)[0],
        slack_error_text(refused, request_id=""),
        teams_failure_notice(refused),
        web_failed(refused).title,
    ):
        assert limited.title not in shown
