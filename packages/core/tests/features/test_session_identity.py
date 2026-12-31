"""Session-identity features: what a new session is built with, and what a stored one reads as."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime
from itertools import product

import pytest
from anthropic.types.beta import BetaManagedAgentsAnthropicSkill, BetaManagedAgentsCustomSkill
from daimon.core.channel_skills import fit_skills
from daimon.core.constants import AGENT_SKILL_CAP
from daimon.core.features.registry import DYNAMIC, FEATURES, SKILL_FEATURES
from daimon.core.features.resolver import ResolvedFeature
from daimon.core.features.service import feature_refusal
from daimon.core.features.session_identity import (
    DEFAULT_IDENTITY,
    IDENTITY_KEYS,
    SessionIdentity,
)
from daimon.core.features.snapshot import FeaturePlace, FeatureSnapshot, resolve_one
from daimon.core.session_snapshot import SessionSnapshot, session_skills
from daimon.core.stores.domain import FeatureValueRow
from daimon.testing.ma_models import ma_agent

_PLATFORM = BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_platform", version="1")
_CHANNEL = BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_channel", version="1")


def _snapshot(**values: str) -> FeatureSnapshot:
    place = FeaturePlace(uuid.uuid4(), "discord", "c1", agent_id="a")
    resolved = {key: ResolvedFeature(key, value, "channel") for key, value in values.items()}
    return FeatureSnapshot(place, 1, resolved)


def test_a_session_recorded_before_the_features_reads_as_everything_on() -> None:
    """No stored values means every identity feature on, as those sessions ran."""
    old = SessionIdentity.frozen(())
    assert all(old.on(key) for key in IDENTITY_KEYS), "every key reads on"
    assert SessionIdentity.of(None) == DEFAULT_IDENTITY, "a hand-built admission is the default"


def test_only_values_off_their_default_are_stored() -> None:
    """An all-default identity stores nothing, so its snapshot JSON is unchanged."""
    identity = SessionIdentity.of(_snapshot(platform_prompt="on", memory_shared="off"))
    assert identity.stored() == (("memory_shared", "off"),), "only the change is stored"
    assert SessionIdentity.frozen(identity.stored()) == SessionIdentity({"memory_shared": "off"}), (
        "a stored identity reads back the same"
    )
    dumped = SessionSnapshot.model_fields.get("identity_features")
    assert dumped is not None and dumped.default == (), "absent from old snapshots"


def test_skill_features_pick_platform_channel_and_agent_skills() -> None:
    """Platform and channel skills follow their own feature; agent skills leave the agent's."""
    extra = (_PLATFORM, _CHANNEL)
    ids = frozenset({"skill_platform"})
    no_platform = SessionIdentity.of(_snapshot(platform_skills="off"))
    no_channel = SessionIdentity.of(_snapshot(channel_skills="off"))
    assert no_platform.extra_skills(extra, ids) == (_CHANNEL,), "platform skills off"
    assert no_channel.extra_skills(extra, ids) == (_PLATFORM,), "channel skills off"
    agent = ma_agent(id="a", skills=[{"type": "custom", "skill_id": "skill_own", "version": "1"}])
    own = session_skills(agent, (), identity=SessionIdentity())
    assert [skill.skill_id for skill in own] == ["skill_own"], "the agent's own by default"
    off = SessionIdentity({"agent_skills": "off"})
    assert session_skills(agent, (), identity=off) == [], "agent skills off"


def test_platform_prompt_off_sends_the_agents_own_prompt() -> None:
    """Off sends no platform variant, so the session runs the agent's own system prompt."""
    off = SessionIdentity.of(_snapshot(platform_prompt="off"))
    assert off.system("Be helpful.", "discord") is None, "no override when off"


def test_memory_features_narrow_each_store() -> None:
    """Each memory feature turns its own store off and leaves the others."""
    identity = SessionIdentity.of(_snapshot(memory_personal="off", memory_channel="off"))
    assert not identity.personal_memory and not identity.channel_memory, "both off"
    assert identity.shared_memory, "shared memory stays on"


@pytest.mark.parametrize("backend", ["openai", "gemini"])
def test_hosted_shared_memory_can_be_disabled(backend: str) -> None:
    place = FeaturePlace(uuid.uuid4(), "discord", "c1", agent_id="a", backend=backend)
    spec = FEATURES["memory_shared"]
    row = FeatureValueRow(
        tenant_id=place.tenant_id,
        tier="workspace",
        agent_id="",
        channel_id="",
        thread_key="",
        key=spec.key,
        value="off",
        locked=True,
        set_by=None,
        surface="cli",
        set_at=datetime.now(UTC),
        revision=1,
    )
    found = resolve_one(spec, None, place, [row])
    assert (found.value, found.tier, found.locked, found.unavailable) == (
        "off",
        "workspace",
        True,
        None,
    )
    assert (
        feature_refusal(spec.key, "agent", "off", locked=False, place=place, settings=None) is None
    )


_BUILT_IN = BetaManagedAgentsAnthropicSkill(type="anthropic", skill_id="pdf", version="1")
_FEATURE = BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_artifacts", version="1")


def test_dynamic_leaves_custom_skills_to_the_loader_and_never_drops_one() -> None:
    """Every skill On would attach is attached or loadable, never neither, never both;
    built-ins always attach, and a session that can't reach the loader attaches as On. A
    guide skill (`GUIDE_SKILLS`) leaves whichever list brings it: the agent's own here, or
    the platform's."""
    agent = ma_agent(
        id="a",
        skills=[
            {"type": "custom", "skill_id": "skill_own", "version": "1"},
            {"type": "custom", "skill_id": "skill_guide", "version": "1"},
            {"type": "anthropic", "skill_id": "xlsx", "version": "1"},
        ],
    )
    extra = (_PLATFORM, _FEATURE, _BUILT_IN, _CHANNEL)
    ids = frozenset({"skill_platform", "skill_artifacts", "pdf"})
    for values in product(("on", DYNAMIC, "off"), repeat=5):
        *skills, artifacts, guides = values
        identity = SessionIdentity.of(_snapshot(**dict(zip(SKILL_FEATURES, skills, strict=True))))
        dynamic = frozenset(
            ({"skill_artifacts"} if artifacts == DYNAMIC else set[str]())
            | ({"skill_guide", "skill_platform"} if guides == DYNAMIC else set[str]())
        )
        on = replace(
            identity, values={k: v.replace(DYNAMIC, "on") for k, v in identity.values.items()}
        )
        served = replace(identity, loads_skills=True, dynamic_skills=dynamic)
        want = {s.skill_id for s in session_skills(agent, on.extra_skills(extra, ids), identity=on)}
        native = [
            s.skill_id
            for s in session_skills(agent, served.extra_skills(extra, ids), identity=served)
        ]
        loadable = [s.skill_id for s in served.loadable_skills(agent.skills, extra, ids)]
        assert set(native) | set(loadable) == want, f"never neither: {values}"
        assert not set(native) & set(loadable), f"never both: {values}"
        assert {"pdf", "xlsx"} & want <= set(native), f"built-ins attach: {values}"
        guided = {"skill_guide", "skill_platform"} & want if guides == DYNAMIC else set[str]()
        assert guided <= set(loadable), f"a Dynamic guide loads from either list: {values}"
        unserved = replace(identity, dynamic_skills=dynamic)
        assert not unserved.loadable_skills(agent.skills, extra, ids), "no loader, nothing loads"
        assert unserved.extra_skills(extra, ids) == on.extra_skills(extra, ids), f"as On: {values}"
        assert unserved.own_skills(agent.skills) == on.own_skills(agent.skills), f"own: {values}"


def test_with_nothing_dynamic_a_session_is_built_as_before() -> None:
    """Inert: no Dynamic value leaves the attached skills and the snapshot JSON unchanged."""
    agent = ma_agent(id="a", skills=[{"type": "custom", "skill_id": "skill_own", "version": "1"}])
    extra = (_PLATFORM, _CHANNEL)
    ids = frozenset({"skill_platform"})
    held = [(s, "agent_skills") for s in agent.skills]
    many = [_CHANNEL.model_copy(update={"skill_id": f"skill_{i}"}) for i in range(AGENT_SKILL_CAP)]
    for values in product(("on", "off"), repeat=3):
        before = SessionIdentity.of(_snapshot(**dict(zip(SKILL_FEATURES, values, strict=True))))
        after = replace(before, loads_skills=True)
        assert after.extra_skills(extra, ids) == tuple(
            s
            for s in extra
            if before.on("platform_skills" if s in (_PLATFORM,) else "channel_skills")
        ), values
        own = after.own_skills(agent.skills)
        assert own == (None if before.on("agent_skills") else []), f"own as before: {values}"
        assert after.loadable_skills(agent.skills, extra, ids) == (), values
        for key in ("platform_skills", "channel_skills"):
            fit = fit_skills(held, many, key, after.leaves)
            assert fit == fit_skills(held, many, key), f"same trim: {values}"
    dumped = SessionSnapshot.model_fields.get("loadable_skills")
    assert dumped is not None and dumped.default == (), "absent from every older snapshot"


def test_frozen_identity_drops_unknown_keys_and_keeps_registered_values() -> None:
    identity = SessionIdentity.frozen((("memory_shared", "off"), ("no_such_feature", "x")))
    assert identity.stored() == (("memory_shared", "off"),)
    assert identity.values == {"memory_shared": "off"}
