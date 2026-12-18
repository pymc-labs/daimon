"""Self-hosted profile selection and unwaivable metering."""

import pytest
from mux.contracts.admission import admit
from mux.contracts.config import BackendConfig, ConfigRevision, ResolvedBackend, resolve_default
from mux.contracts.ids import PROVIDERS, ChannelRef
from mux.errors import InvalidConfig, UnsupportedCapability
from mux.profiles import (
    backend_profile,
    backend_selection,
    fixed_default_model,
    get_profile,
    open_models,
    runnable_selection,
    selectable_models,
    shared_threads_available,
)


def test_selfhosted_is_open_with_no_default_model() -> None:
    """Self-hosted runs any well-formed model id and names no model of its own."""
    assert "selfhosted" in PROVIDERS
    assert open_models("selfhosted") and not open_models("openai")
    assert backend_profile("selfhosted") == "selfhosted.loop"
    assert selectable_models("selfhosted") == (), "the host offer lists self-hosted models"
    with pytest.raises(InvalidConfig, match="model_required"):
        backend_selection("selfhosted")
    assert backend_selection("selfhosted", "gateway/m").model == "gateway/m"
    assert fixed_default_model("selfhosted") is None
    assert fixed_default_model("openai") == backend_selection("openai").model is not None
    with pytest.raises(InvalidConfig, match="model_required"):
        resolve_default(BackendConfig(backend="selfhosted", profile="selfhosted.loop"))
    with pytest.raises(InvalidConfig, match="no default profile"):
        resolve_default(BackendConfig(backend="selfhosted", model="gpt-6-luna"))
    selected = _selection("openrouter/vendor/model")
    assert runnable_selection(selected)
    assert runnable_selection(_selection("gpt-6-luna")), "a bare id keeps its meaning"
    assert not runnable_selection(_selection("Bad Provider/model")), "a malformed id never runs"
    assert not runnable_selection(_selection("x" * 201)), "an overlong id never runs"
    assert shared_threads_available("selfhosted")
    assert runnable_selection(selected.model_copy(update={"thread_mode": "shared"}))


def _selection(model: str) -> ResolvedBackend:
    return resolve_default(
        BackendConfig(backend="selfhosted", profile="selfhosted.loop", model=model)
    )


def test_selfhosted_refuses_profiles_without_usage() -> None:
    profile = get_profile("selfhosted.loop")
    assert profile.core
    for capability in (
        "multiagent",
        "vaults",
        "memory_stores",
        "skills_versions",
    ):
        assert profile.support[capability] == "unsupported"
    assert profile.support["workspace_export_import"] == "native", "on a harness listing it"
    config = ConfigRevision.create(
        ChannelRef(tenant_id="tenant", platform="test", channel_id="channel"),
        1,
        _selection("gpt-6-luna"),
    )
    with pytest.raises(UnsupportedCapability, match="usage_observations"):
        admit(
            config,
            profile.model_copy(
                update={"support": {**profile.support, "usage_observations": "unsupported"}}
            ),
        )
