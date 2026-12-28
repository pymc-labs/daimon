"""/dm-me renders an admission refusal as copy, not as its reason code."""

from __future__ import annotations

from typing import get_args
from unittest.mock import MagicMock

import pytest
from daimon.adapters.slack.direct_messages import (
    _error_message,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.turn.errors import AdmissionDenialReason, AdmissionDenied


def _denial_text(reason: AdmissionDenialReason) -> str:
    settings = MagicMock()
    settings.slack.bot_display_name = "daimon"
    return _error_message(AdmissionDenied(reason=reason), settings=settings, team_id="T1")


@pytest.mark.parametrize("reason", get_args(AdmissionDenialReason))
def test_every_admission_refusal_has_person_facing_copy(reason: AdmissionDenialReason) -> None:
    message = _denial_text(reason)
    assert reason not in message and message.endswith("."), message


def test_an_agent_with_a_rule_says_why_it_cannot_move_to_a_dm() -> None:
    message = _denial_text("runs_elsewhere")
    assert message == "This agent only works in other channels.\n\nAsk it there."


def test_a_channel_kept_to_its_own_agents_says_why_it_cannot_move_to_a_dm() -> None:
    message = _denial_text("own_agents_only")
    assert message == "This channel only uses its own agents.\n\nAsk in that channel."


def test_a_dm_refusal_uses_the_workspace_nouns() -> None:
    message = _denial_text("invoker_not_allowed")
    assert message == "Daimon can't accept your request here.\n\nAsk an admin to add you."


def test_a_dm_provider_refusal_names_its_cause_and_fix() -> None:
    settings = MagicMock()
    settings.slack.bot_display_name = "daimon"
    text = _error_message(
        AdmissionDenied(
            reason="backend_unsupported", cause="provider_not_configured", provider="gemini"
        ),
        settings=settings,
        team_id="T1",
    )
    assert text.startswith("Gemini isn't set up on this Daimon install yet.")
    assert "channel" not in text
