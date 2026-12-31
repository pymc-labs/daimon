"""A wake card names only the event saved when the continuation was queued."""

import uuid

import pytest
from daimon.core.github_request_cards import continuation_card_text
from daimon.core.stores.github_access_requests import AccessRequest


@pytest.mark.parametrize(
    ("reason", "approved", "sentence"),
    [
        ("github_person_continuing", True, "✓ An admin added this repo. Helper is continuing."),
        ("github_person_continuing", False, "✓ Helper is continuing."),
        ("github_access_ready", True, "✓ GitHub access is ready. Helper is continuing."),
        ("github_access_ready", False, "✓ Helper is continuing."),
    ],
)
def test_wake_card_uses_the_saved_event_and_approval(
    reason: str, approved: bool, sentence: str
) -> None:
    request = AccessRequest.model_construct(
        agent_name="Helper",
        waits_for=None,
        approved_by_account_id=uuid.uuid4() if approved else None,
    )
    assert continuation_card_text(request, reason=reason) == sentence
