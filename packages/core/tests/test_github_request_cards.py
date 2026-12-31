"""A wake card names only the event saved when the continuation was queued."""

import uuid
from datetime import UTC, datetime, timedelta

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
    now = datetime.now(UTC)
    request = AccessRequest(
        id=uuid.uuid4(),
        tenant_id=uuid.uuid4(),
        requester_account_id=uuid.uuid4(),
        requester_platform_user_id="123456789012345678",
        platform="discord",
        parent_channel_id="234567890123456789",
        thread_id="345678901234567890",
        agent_id=uuid.uuid4(),
        ma_agent_id="ag_helper",
        agent_name="Helper",
        repo_names=["example/repo"],
        required_ability="write",
        waits_for=None,
        approved_by_account_id=uuid.uuid4() if approved else None,
        requested_work="Update the repository.",
        status="ready",
        created_at=now,
        updated_at=now,
        expires_at=now + timedelta(days=7),
        admin_notified_at=None,
        resumed_at=now,
    )
    assert continuation_card_text(request, reason=reason) == sentence
