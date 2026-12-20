"""Platform skills are the one feature narrowed by backend, and self-hosted agents keep them; the
context provider and the connected-server briefing are narrowed for none."""

from __future__ import annotations

from daimon.core.features.registry import BACKEND_NAMES, FEATURES
from mux.profiles import DAIMON_RECORD_PROVIDERS, MANAGED_AGENTS
from mux.profiles.selfhosted import LOOP

OTHER_BACKENDS = {*DAIMON_RECORD_PROVIDERS, LOOP.provider}


def test_every_backend_has_a_name_a_person_reads() -> None:
    assert {MANAGED_AGENTS.provider, *OTHER_BACKENDS} <= set(BACKEND_NAMES)


def test_only_platform_skills_are_narrowed_and_not_for_self_hosted_agents() -> None:
    narrowed = {key: spec for key, spec in FEATURES.items() if spec.backend_tiers}
    assert set(narrowed) == {"platform_skills"}
    spec = narrowed["platform_skills"]
    assert spec.tiers_on("openai") == spec.tiers_on("gemini") == ()
    for backend in (MANAGED_AGENTS.provider, LOOP.provider):
        assert spec.tiers_on(backend) == spec.tiers, backend


def test_the_context_provider_and_the_briefing_are_on_for_every_backend() -> None:
    for key in ("context_provider", "mcp_briefing"):
        spec = FEATURES[key]
        assert not spec.backend_tiers, key
        for backend in (MANAGED_AGENTS.provider, *OTHER_BACKENDS):
            assert spec.tiers_on(backend) == spec.tiers, f"{key} on {backend}"
