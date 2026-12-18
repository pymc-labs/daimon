"""Features only Claude has are narrowed for every other backend, self-hosted included."""

from __future__ import annotations

from daimon.core.features.registry import BACKEND_NAMES, FEATURES
from mux.profiles import DAIMON_RECORD_PROVIDERS, MANAGED_AGENTS
from mux.profiles.selfhosted import LOOP

OTHER_BACKENDS = {*DAIMON_RECORD_PROVIDERS, LOOP.provider}


def test_every_backend_has_a_name_a_person_reads() -> None:
    assert {MANAGED_AGENTS.provider, *OTHER_BACKENDS} <= set(BACKEND_NAMES)


def test_a_feature_narrowed_for_one_other_backend_is_narrowed_for_all() -> None:
    narrowed = {key: spec for key, spec in FEATURES.items() if spec.backend_tiers}
    assert narrowed, "Claude-only features exist"
    for key, spec in narrowed.items():
        assert set(spec.backend_tiers) >= OTHER_BACKENDS, f"{key} leaves a backend out"
        assert spec.tiers_on(LOOP.provider) == spec.tiers_on("openai") == (), key
        assert spec.tiers_on(MANAGED_AGENTS.provider) == spec.tiers, key
