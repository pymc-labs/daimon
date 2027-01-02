"""The web refusal cards for a thread the provider no longer holds."""

from __future__ import annotations

import pytest
from daimon.adapters.web.refusals import failed, refusal_for
from daimon.core.errors import TurnError
from daimon.core.turn.errors import AdmissionDenialReason, AdmissionDenied
from daimon.core.turn.notices import RefusalNouns, admission_refusal_lines
from mux.errors import ProviderError


def test_a_lost_conversation_card_says_to_start_a_new_thread() -> None:
    card = refusal_for(AdmissionDenied(reason="backend_unsupported", cause="session_lost"))
    assert "new thread" in card.help, "the card tells the person what to do"


def test_a_model_that_left_the_list_card_says_to_pick_another() -> None:
    card = refusal_for(AdmissionDenied(reason="backend_unsupported", cause="model_unavailable"))
    assert "Pick another model" in card.help, "the card tells the person what to do"


@pytest.mark.parametrize(
    ("reason", "help"),
    [
        ("membership_unavailable", "Try again in a minute."),
        ("private_job_unconfirmed", "Run it again."),
    ],
)
def test_a_check_that_could_not_be_made_asks_the_person_to_retry(
    reason: AdmissionDenialReason, help: str
) -> None:
    assert refusal_for(AdmissionDenied(reason=reason)).help == help


@pytest.mark.parametrize(
    ("reason", "provider"),
    [("provider_daily_ceiling_reached", "openai"), ("provider_daily_cap_reached", "gpt-6-astra")],
)
def test_a_spent_daily_budget_card_says_what_chat_says(
    reason: AdmissionDenialReason, provider: str
) -> None:
    card = refusal_for(AdmissionDenied(reason=reason, provider=provider))
    title, help = admission_refusal_lines(reason, RefusalNouns.for_caller("web"), provider=provider)
    assert (card.title, card.help) == (title, help), "the web words are the shared notice's words"
    assert "midnight UTC" in card.help, "the card says when it resets"


def test_a_team_without_self_hosted_setup_card_says_what_to_connect() -> None:
    card = refusal_for(
        AdmissionDenied(
            reason="backend_unsupported", cause="provider_not_configured", provider="selfhosted"
        )
    )
    assert card.title == "Self-hosted models aren't set up on this Daimon install yet."
    assert "harness" in card.help, "the card names what the operator connects"


def test_a_busy_or_missing_agent_server_card_reads_the_same_in_a_new_and_an_old_chat() -> None:
    for cause, code in (
        ("provider_busy", "pool_full"),
        ("harness_unreachable", "harness_unreachable"),
        ("certificate_unverified", "certificate_unverified"),
    ):
        old = refusal_for(
            AdmissionDenied(reason="backend_unsupported", cause=cause, provider="selfhosted")
        )
        new = failed(ProviderError("upstream", retryable=True, native_code=code))
        assert (old.title, old.help) == (new.title, new.help), "one notice for both"
        assert "went wrong" not in new.title


def test_a_reply_that_lost_its_working_files_card_says_the_next_message_starts_fresh() -> None:
    cause = ProviderError("upstream", retryable=False, native_code="sandbox_lost")
    card = failed(TurnError(kind="upstream", message="lost", cause=cause))
    assert (card.title, card.help) == (
        "This reply couldn't continue: its working files are gone.",
        "Your next message starts a fresh reply.",
    )
    stale = ProviderError("conflict", retryable=False, native_code="action_not_pending")
    card = failed(TurnError(kind="upstream", message="stale", cause=stale))
    assert (card.title, card.help) == (
        "This approval is no longer waiting.",
        "Send your request again to carry on.",
    ), "a stale card is not lost files"
    assert failed().title == "Something went wrong."
