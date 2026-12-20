"""A provider change binds its self-hosted model list to the preview the admin confirmed."""

from __future__ import annotations

import uuid

import pytest
from daimon.core.agent_configuration import ConfigurationReference, provider_preview_digest
from daimon.core.stores.domain import TenantBackendPolicy
from pydantic import ValidationError

POLICY = TenantBackendPolicy(tenant_id=uuid.uuid4(), revision="r1", enabled_backends=("anthropic",))
DIGEST = "a" * 64


def test_the_digest_follows_the_model_list() -> None:
    kept = provider_preview_digest(POLICY, ("anthropic",))
    assert provider_preview_digest(POLICY, ("anthropic",), None) == kept, "no list: unchanged"
    listed = provider_preview_digest(POLICY, ("anthropic",), ("gw/*",))
    every = provider_preview_digest(POLICY, ("anthropic",), "all")
    assert (
        len({kept, listed, every, provider_preview_digest(POLICY, ("anthropic",), ("gw/a",))}) == 4
    )


def test_only_a_provider_change_names_self_hosted_models() -> None:
    base = {"expected_revision": "r1", "preview_digest": DIGEST}
    ok = ConfigurationReference.model_validate(
        {
            "operation": "provider_allowlist",
            "providers": ["anthropic"],
            "selfhosted_models": "all",
            **base,
        }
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
