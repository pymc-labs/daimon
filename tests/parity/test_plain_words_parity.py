"""The same plain words on Discord, Slack and Teams, a blank line between lines.

Each adapter keeps its own copy of most of these refusals (none may import
another), so this is the guard that they stay word for word the same.
"""

from __future__ import annotations

import uuid

import anthropic
import httpx
import pytest
from daimon.adapters.discord import credential_repo_bind as discord_repo_bind
from daimon.adapters.discord.agent_setup import add_skill as discord_add_skill
from daimon.adapters.discord.agent_setup.mcp_access import CODING_TOOLS_REFUSAL
from daimon.adapters.discord.errors import error_lines as discord_error_lines
from daimon.adapters.mcp.tools.github_request_delivery import (
    _discord_card,
    _discord_person_denial_card,
    _slack_blocks,
    person_denial_card,
)
from daimon.adapters.mcp.tools.github_requests import person_wait_card
from daimon.adapters.slack import agent_policy as slack_policy
from daimon.adapters.slack.agent_setup.coding_tools import NEEDS_ADMIN_MESSAGE
from daimon.adapters.slack.errors import render_error_text as slack_error_text
from daimon.adapters.teams import add_skill as teams_add_skill
from daimon.adapters.teams import credential_requests as teams_requests
from daimon.adapters.teams import setup_panel as teams_setup
from daimon.adapters.teams.app import failure_notice as teams_failure_notice
from daimon.adapters.web.refusals import failed as web_failed
from daimon.adapters.web.refusals import refusal_for as web_refusal_for
from daimon.core.discord_card import component_text
from daimon.core.errors import TurnError
from daimon.core.turn import TerminationReason, render_termination_notice
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.hosted_io import root_failed
from daimon.core.turn.notices import PUBLISHING_HOLD_LINES, ai_failure_copy
from daimon.core.turn.state import TurnState
from daimon.testing.turn_fakes import data_retention_refusal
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


@pytest.mark.parametrize("state", ("no_tie", "broken_sign_in", "waiting"))
def test_personal_github_request_words_match_discord_and_slack(state: str) -> None:
    card = person_wait_card(state)  # type: ignore[arg-type]
    request_id = uuid.uuid4()
    view = _discord_card(card, request_id=request_id, link_url="https://example.test/link")
    discord_words = "\n".join(component_text(view.to_components()))
    slack_words = str(
        _slack_blocks(card, request_id=request_id, link_url="https://example.test/link")
    )
    assert card.text in discord_words
    assert card.text in slack_words


def test_known_github_denial_words_match_discord_and_slack() -> None:
    card = person_denial_card()
    discord_words = str(_discord_person_denial_card(account_id=uuid.uuid4()).to_components())
    slack_words = str(
        _slack_blocks(card, request_id=uuid.UUID(int=0), link_url="https://example.test/link")
    )
    for words in (discord_words, slack_words):
        assert card.text in words
        assert card.primary in words
        assert "repo" not in words.lower()


def test_starting_agent_refusal_is_the_same_everywhere() -> None:
    assert {
        slack_policy.MANAGED_AGENT_MESSAGE,
        discord_add_skill.BUILT_IN_MESSAGE,
        teams_add_skill.BUILT_IN,
    } == {STARTING}


def test_shared_agent_refusals_are_the_same_everywhere() -> None:
    assert {
        slack_policy.SHARED_AGENT_MESSAGE,
        teams_requests._SHARED_AGENT,  # pyright: ignore[reportPrivateUsage]
    } == {SHARED}
    assert {
        slack_policy.SHARED_AGENT_SKILLS_MESSAGE,
        discord_repo_bind._SHARED_AGENT_SKILLS_MESSAGE,  # pyright: ignore[reportPrivateUsage]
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


def _spent_anthropic_limit() -> anthropic.APIStatusError:
    request = httpx.Request("POST", "https://api.anthropic.com/v1/sessions")
    body = {
        "type": "error",
        "error": {
            "type": "invalid_request_error",
            "message": "You have reached your specified API usage limits. Try next month.",
        },
    }
    return anthropic.APIStatusError(
        "limit", response=httpx.Response(400, json=body, request=request), body=body
    )


_BUSY = ("Daimon's AI service is busy.", "Try again in a minute.")
_LIMIT = ("Daimon has reached its usage limit.", "Ask the team running it to check the limit.")
_NO_CREDIT = (
    "Daimon's account with its AI provider is out of credit.",
    "Ask whoever runs Daimon to top it up.",
)
_BLOCKED = (
    "Daimon's Anthropic account can't use this model.",
    "Pick another model, like Opus 5.5.",
)
_SERVER_BUSY = (
    "Daimon's agent server is busy with other conversations.",
    "Try again in a minute.",
)


@pytest.mark.parametrize(
    ("refusal", "lines"),
    [
        (ProviderError("rate_limited", retryable=True), _BUSY),
        (ProviderError("overloaded", retryable=True), _BUSY),
        (_anthropic_error(429), _BUSY),
        (_anthropic_error(529), _BUSY),
        (
            ProviderError("rate_limited", retryable=True, native_error_code="insufficient_quota"),
            _NO_CREDIT,
        ),
        (ProviderError("upstream", retryable=False, native_code="model_no_credit"), _NO_CREDIT),
        (ProviderError("rate_limited", retryable=False, native_code="model_rate_limited"), _BUSY),
        (root_failed("model_overloaded"), _BUSY),
        (
            ProviderError("rate_limited", retryable=True, native_error_code="pool_full"),
            _SERVER_BUSY,
        ),
        (_spent_anthropic_limit(), _LIMIT),
        (data_retention_refusal(), _BLOCKED),
    ],
    ids=[
        "rate limited",
        "overloaded",
        "Claude 429",
        "Claude 529",
        "no credit",
        "self-hosted no credit",
        "self-hosted busy",
        "self-hosted overloaded",
        "agent server full",
        "Claude limit",
        "Claude model needs data retention",
    ],
)
def test_a_busy_or_spent_ai_service_reads_the_same_everywhere(
    refusal: Exception, lines: tuple[str, str]
) -> None:
    """Before the reply each app words the error itself; during it the chat apps show the
    turn's termination notice and the web chat words the turn's error."""
    text = "\n\n".join(lines)
    assert discord_error_lines(refusal) == lines
    assert slack_error_text(refusal, request_id="") == text
    assert teams_failure_notice(refusal) == text
    web = web_failed(refusal)
    assert (web.title, web.help) == lines

    error = TurnError(kind="upstream", cause=refusal)
    for reason in (TerminationReason.UPSTREAM, TerminationReason.RATE_LIMITED):
        for in_dm in (False, True):
            notice = render_termination_notice(
                reason, state=TurnState(error=error, termination=reason), error=error, in_dm=in_dm
            )
            assert notice is not None
            assert (notice.reason, notice.title, notice.next_step) == (reason, *lines)
    web = web_failed(error)
    assert (web.title, web.help) == lines


_UNREACHABLE = ("Daimon couldn't reach its AI service.", "Try again in a minute.")
_REFUSED = ("Daimon's AI service couldn't accept the request.", "Ask an admin to check it.")


def test_a_self_hosted_model_refusing_the_request_reads_the_same_everywhere() -> None:
    refused = root_failed("model_forbidden")
    assert discord_error_lines(refused) == _REFUSED
    assert slack_error_text(refused, request_id="") == "\n\n".join(_REFUSED)
    assert teams_failure_notice(refused) == "\n\n".join(_REFUSED)
    web = web_failed(refused)
    assert (web.title, web.help) == _REFUSED
    error = TurnError(kind="upstream", cause=refused)
    notice = render_termination_notice(
        TerminationReason.UPSTREAM,
        state=TurnState(error=error, termination=TerminationReason.UPSTREAM),
        error=error,
    )
    assert notice is not None and (notice.title, notice.next_step) == _REFUSED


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


@pytest.mark.parametrize(
    ("error", "lines"),
    [
        (ProviderError("transient_network", retryable=True), _UNREACHABLE),
        (ProviderError("upstream", retryable=True), _UNREACHABLE),
        (ProviderError("upstream", retryable=False), _REFUSED),
        (ProviderError("auth", retryable=False), _REFUSED),
        (ProviderError("invalid_request", retryable=False), _REFUSED),
    ],
    ids=["network", "outage", "upstream", "auth", "invalid"],
)
def test_slack_and_discord_word_a_provider_failure_alike(
    error: ProviderError, lines: tuple[str, str]
) -> None:
    assert discord_error_lines(error) == lines
    assert slack_error_text(error, request_id="") == "\n\n".join(lines)
    for raised in (error, TurnError(kind="upstream", cause=error)):
        assert ai_failure_copy(raised) == lines
