"""Executable record: a profile with no native session spend control gets the host cap.

A row's `spend_limit_usd_cents` is a per-turn limit. Anthropic enforces it natively;
OpenAI answers `spend_control` with HTTP 400, so the host stops the turn
(`daimon.core.turn.host_spend_cap`), as it does a Gemini reply past its row's limit and a
self-hosted reply past its setup's per-reply limit (the harness gets no reply limit). A profile
that does none of these must be listed here with the control that bounds it instead, so a new
profile cannot ship without an answer.
"""

from __future__ import annotations

import inspect

import daimon.core.turn.gemini_deployment as gemini_deployment
import daimon.core.turn.openai_deployment as openai_deployment
import daimon.core.turn.selfhosted_deployment as selfhosted_deployment
import pytest
from mux.profiles import PROFILES

_HOST_CAPPED = {
    "gemini": gemini_deployment,
    "openai": openai_deployment,
    "selfhosted": selfhosted_deployment,
}
# Without a per-turn cap: the daily model cap (checked as each turn starts) still holds.
_DAILY_CAP_ONLY: set[str] = set()


@pytest.mark.parametrize("profile_id", sorted(PROFILES))
def test_every_profile_has_a_per_turn_cap_or_a_named_reason(profile_id: str) -> None:
    profile = PROFILES[profile_id]
    if profile.support_for("session_spend_control") == "native":
        return
    if profile.provider in _HOST_CAPPED:
        source = inspect.getsource(_HOST_CAPPED[profile.provider])
        assert "SpendGuard(" in source
        return
    assert profile.provider in _DAILY_CAP_ONLY


@pytest.mark.parametrize("profile_id", sorted(PROFILES))
def test_every_profile_without_a_native_limit_has_a_daily_model_cap_and_ceiling(
    profile_id: str,
) -> None:
    """Each such provider has its own daily cap per tenant and model, and the deployment's
    daily ceiling; `packages/core/tests/test_daily_model_cap.py` drives each check."""
    from daimon.core.config import BillingSettings, ProviderDailyCeilingSettings

    profile = PROFILES[profile_id]
    if profile.support_for("session_spend_control") == "native":
        return
    assert f"{profile.provider}_daily_model_cap_usd" in BillingSettings.model_fields
    assert profile.provider in ProviderDailyCeilingSettings.model_fields
