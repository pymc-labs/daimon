"""A model list change is bound to the preview the admin confirmed."""

from __future__ import annotations

import uuid

import pytest
from daimon.core.agent_configuration import ConfigurationReference, selfhosted_models_digest
from daimon.core.stores.domain import TenantBackendPolicy
from pydantic import ValidationError

POLICY = TenantBackendPolicy(tenant_id=uuid.uuid4(), revision="r1")
DIGEST = "a" * 64


def test_the_digest_follows_the_model_list_and_the_policy() -> None:
    lists = (("gw/*",), ("gw/a",), "all")
    digests = {selfhosted_models_digest(POLICY, models) for models in lists}
    moved = POLICY.model_copy(update={"revision": "r2"})
    assert len(digests | {selfhosted_models_digest(moved, "all")}) == 4


def test_only_a_model_list_change_names_self_hosted_models() -> None:
    base = {"expected_revision": "r1", "preview_digest": DIGEST}
    ok = ConfigurationReference.model_validate(
        {"operation": "selfhosted_models", "selfhosted_models": "all", **base}
    )
    assert ok.selfhosted_models == "all"
    with pytest.raises(ValidationError):
        ConfigurationReference.model_validate(
            {
                "operation": "channel_pin_clear",
                "selfhosted_models": ["x"],
                "expected_revision": 1,
                "preview_digest": DIGEST,
            }
        )
