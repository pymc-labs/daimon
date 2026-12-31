"""A wake card names only the event saved when the continuation was queued."""

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core.github_request_cards import continuation_card_text
from daimon.core.stores.github_access_requests import AccessRequest


@pytest.mark.parametrize(
    ("approved", "admin_at_approval", "sentence"),
    [
        (True, True, "✓ An admin added this repo. Helper is continuing."),
        (True, False, "✓ This repo was added. Helper is continuing."),
        (True, None, "✓ GitHub access is ready. Helper is continuing."),
        (False, None, "✓ Helper is continuing."),
    ],
)
def test_wake_card_uses_the_saved_event_and_approval(
    approved: bool, admin_at_approval: bool | None, sentence: str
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
        approval_was_by_admin=admin_at_approval,
        requested_work="Update the repository.",
        status="ready",
        created_at=now,
        updated_at=now,
        expires_at=now + timedelta(days=7),
        admin_notified_at=None,
        resumed_at=now,
    )
    assert continuation_card_text(request) == sentence
