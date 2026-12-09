"""One maker identity for the mint and every Undo, on every path where a person calls."""

from __future__ import annotations

import uuid

import pytest
from daimon.core.ids import (
    AccountId,
    ChatPlatform,
    IdentityRef,
    Platform,
    TenantId,
    person_identity,
)
from daimon.core.notebooks.maker import maker_identity

TENANT = TenantId(uuid.uuid4())
ACCOUNT = AccountId(uuid.uuid4())


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
def test_a_chat_person_is_the_one_key_their_platform_gives(platform: ChatPlatform) -> None:
    made = maker_identity(
        platform=platform, tenant_id=TENANT, account_id=ACCOUNT, workspace="W1",
        platform_user_id="U1",
    )  # fmt: skip
    assert made == person_identity(platform, "W1", "U1")


@pytest.mark.parametrize("platform", ["web", "cli"])
def test_a_web_or_cli_person_is_their_account_in_this_install(platform: Platform) -> None:
    made = maker_identity(
        platform=platform, tenant_id=TENANT, account_id=ACCOUNT, workspace=None,
        platform_user_id=None,
    )  # fmt: skip
    assert made == IdentityRef(platform, str(TENANT), str(ACCOUNT))
    other = maker_identity(
        platform=platform, tenant_id=TenantId(uuid.uuid4()), account_id=ACCOUNT, workspace=None,
        platform_user_id=None,
    )  # fmt: skip
    assert other != made, "one install's person is not another's"


@pytest.mark.parametrize(
    ("platform", "workspace", "user"),
    [("slack", None, "U1"), ("teams", "T1", None), ("discord", None, None)],
)
def test_no_identity_is_made_from_too_little(
    platform: Platform, workspace: str | None, user: str | None
) -> None:
    assert (
        maker_identity(
            platform=platform, tenant_id=TENANT, account_id=ACCOUNT, workspace=workspace,
            platform_user_id=user,
        )
        is None
    )  # fmt: skip
