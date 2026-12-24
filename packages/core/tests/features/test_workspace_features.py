"""A feature limited to some workspaces (`in_workspace`) does not exist anywhere else."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest
from daimon.core.channel_skills import feature_skill_refs
from daimon.core.config import (
    AnthropicSettings,
    ArtifactPagesSettings,
    DatabaseSettings,
    Settings,
)
from daimon.core.defaults._reconcile import (
    _workspace_skills,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.defaults.loader import load_agent_specs
from daimon.core.features import deployment
from daimon.core.features.registry import FEATURES, WORKSPACE_SKILLS
from daimon.core.features.service import FeatureView, TierSetting, feature_refusal
from daimon.core.features.snapshot import (
    FeaturePlace,
    FeatureSnapshot,
    resolve_one,
    unavailable_reason,
)
from daimon.core.features.surface import listed, present
from daimon.core.features.tool_gate import hides_tools
from daimon.core.stores.domain import FeatureValueRow
from pydantic import PostgresDsn, SecretStr

LISTED, OTHER = uuid.UUID(int=1), uuid.UUID(int=2)
SETTINGS = Settings.model_validate(
    {
        "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
        "anthropic": AnthropicSettings(api_key=SecretStr("test")),
        "artifact_pages": ArtifactPagesSettings(workspaces=(LISTED,)),
    }
)
SPEC = FEATURES["artifacts"]


def _agent_on(tenant_id: uuid.UUID) -> FeatureValueRow:
    """`artifacts` On saved at the agent tier of `agent_a`."""
    return FeatureValueRow(
        tenant_id=tenant_id,
        tier="agent",
        agent_id="agent_a",
        channel_id="",
        thread_key="",
        key="artifacts",
        value="on",
        locked=False,
        set_by=None,
        surface="web",
        set_at=datetime.now(UTC),
        revision=1,
    )


def _saved(tenant_id: uuid.UUID) -> FeatureView:
    """`artifacts` at an agent with its own On saved, as a listing reads it."""
    place = FeaturePlace(tenant_id, "slack", agent_id="agent_a")
    resolved = resolve_one(SPEC, SETTINGS, place, [_agent_on(tenant_id)])
    return FeatureView(SPEC, (TierSetting("agent", "on"),), resolved)


def test_outside_the_list_artifacts_do_not_exist_even_with_a_saved_value() -> None:
    """No listing shows the row, no change takes the key and its tools are hidden."""
    inside, outside = _saved(LISTED), _saved(OTHER)
    assert outside.resolved.unavailable == "workspace", "the workspace lacks the feature"
    assert not outside.resolved.on and hides_tools(outside.resolved), "its tools are gone"
    place = FeaturePlace(OTHER, "slack")
    assert listed([inside, outside], SETTINGS, place) == (inside,), "the chat listing drops it"
    assert present([inside, outside]) == (inside,), "the web and CLI listings drop it"
    refusal = feature_refusal(
        "artifacts", "agent", "off", locked=False, place=place, settings=SETTINGS
    )
    assert refusal is not None and refusal.reason == "unknown_key", "a change names no setting"
    assert inside.resolved.unavailable != "workspace", "a listed workspace keeps it"


def test_without_settings_the_process_env_answers(monkeypatch: pytest.MonkeyPatch) -> None:
    """A reader handed no `Settings` (an agent edit, the defaults pipeline) reads the env."""
    monkeypatch.setenv("DAIMON_ARTIFACT_PAGES__WORKSPACES", str(LISTED))
    deployment._env_artifact_pages.cache_clear()  # pyright: ignore[reportPrivateUsage]
    try:
        assert unavailable_reason(SPEC, None, FeaturePlace(OTHER, "web")) == "workspace"
        assert unavailable_reason(SPEC, None, FeaturePlace(LISTED, "web")) is None
    finally:
        deployment._env_artifact_pages.cache_clear()  # pyright: ignore[reportPrivateUsage]


def test_an_unlisted_workspace_is_seeded_without_the_artifacts_skill(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The skill reaches only the library of a workspace with artifacts."""
    monkeypatch.setenv("DAIMON_ARTIFACT_PAGES__WORKSPACES", str(LISTED))
    deployment._env_artifact_pages.cache_clear()  # pyright: ignore[reportPrivateUsage]
    dirs = [tmp_path / "artifacts", tmp_path / "file-handling"]
    try:
        kept, whole = _workspace_skills(dirs, OTHER), _workspace_skills(dirs, LISTED)
    finally:
        deployment._env_artifact_pages.cache_clear()  # pyright: ignore[reportPrivateUsage]
    assert [d.name for d in kept] == ["file-handling"], "the skill is not seeded"
    assert whole == dirs, "a listed workspace gets it"


@pytest.mark.parametrize(
    ("pages", "saved", "on"),
    [
        pytest.param((LISTED,), False, False, id="listed-nothing-set"),
        pytest.param((LISTED,), True, True, id="listed-agent-on"),
        pytest.param((), True, False, id="empty-list-agent-on"),
    ],
)
def test_artifacts_are_off_for_an_agent_until_turned_on_for_it(
    pages: tuple[uuid.UUID, ...], saved: bool, on: bool
) -> None:
    """Any agent, not just `default`, gets the page tools and skill with its own On; none unlisted."""
    settings = SETTINGS.model_copy(
        update={"artifact_pages": ArtifactPagesSettings(workspaces=pages), "features": {}}
    )
    place = FeaturePlace(LISTED, "slack", agent_id="agent_a")
    rows = [_agent_on(LISTED)] if saved else []
    resolved = resolve_one(SPEC, settings, place, rows, server_setup=False)
    skills = feature_skill_refs(FeatureSnapshot(place, 1, {SPEC.key: resolved}))
    assert resolved.on is on, f"artifacts should be {'on' if on else 'off'}"
    assert hides_tools(resolved) is not on, "the page tools follow the agent's value"
    assert [r.skill_id for r in skills] == (["artifacts"] if on else []), "so does the skill"


def test_no_seeded_agent_carries_a_capability_skill() -> None:
    """Not even `default`: the skill reaches whichever agent has the capability On, per session."""
    root = Path(__file__).resolve().parents[4] / "defaults" / "agents"
    held = {ref.skill_id for spec in load_agent_specs(root) for ref in spec.skills}
    assert not held & set(WORKSPACE_SKILLS)


@pytest.mark.parametrize("harness", ["on", "off"])
def test_memory_named_for_no_agent_on_a_keyless_install_needs_self_hosted_agents(
    harness: str,
) -> None:
    """Without the Anthropic key only self-hosted agents keep memory: harness off, none does."""
    settings = SETTINGS.model_copy(
        update={"anthropic": AnthropicSettings(), "features": {"selfhosted_harness": harness}}
    )
    reason = unavailable_reason(FEATURES["memory_personal"], settings, FeaturePlace(LISTED, "web"))
    assert reason == (None if harness == "on" else "requires")
