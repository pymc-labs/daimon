"""Executable record: which backends load Dynamic skills, and why each other runs them as On.

A backend loads when its chat conversation records its loadable skills where the loader reads
them (`SessionSnapshot.loadable_skills`) and its model can call the loader. Every other
backend resolves Dynamic as On (`registry.loads_skills_on`, `fallback="backend"`), so its own
attach path never sees Dynamic and no skill is left out. On a loading backend a session with
no loader (a routine, agent chat, the CLI, a shared thread, an agent whose Daimon tools are
picked one by one or ruled) attaches the skills as On too.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import cast

from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsCustomSkill
from daimon.core.agent_skill_files import MAX_EDIT_BYTES
from daimon.core.config import McpSettings
from daimon.core.features.model_input import SessionToolset
from daimon.core.features.registry import (
    BACKEND_NAMES,
    DYNAMIC,
    DYNAMIC_KEYS,
    FEATURES,
    loads_skills_on,
)
from daimon.core.features.session_identity import SessionIdentity
from daimon.core.features.snapshot import FeaturePlace, FeatureSnapshot, resolve_one
from daimon.core.skill_loading import loader_reaches, session_identity
from daimon.core.stores.domain import FeatureValueRow
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.core.turn.admission import Admission
from daimon.testing.ma_models import ma_agent
from mux.profiles import PROFILES
from pydantic import HttpUrl, SecretStr

_ACCOUNT, _TOOLSET = uuid.uuid4(), SessionToolset()
_MCP = McpSettings(public_url=HttpUrl("https://daimon.example"), jwt_secret=SecretStr("s"))
_SERVER = {"type": "url", "name": DAIMON_SERVER_NAME, "url": "https://daimon.example"}
_CHANNEL = BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_x", version="1")

LOADS = frozenset({"anthropic"})
"""Backends whose chat session records its loadable skills and mounts the loader."""
_TEMPLATE = (
    "the agent's copy there allows only the Daimon tools its capture listed, with a credential "
    "that names no conversation, so the loader never reaches its model without a provider "
    "agent per set of loadable skills; and its conversation is a provider binding, not the "
    "thread session the loader reads"
)
NO_LOADER: Mapping[str, str] = {
    "gemini": _TEMPLATE,
    "openai": _TEMPLATE,
    "selfhosted": (
        "its conversation is a provider binding with no recorded loadable skills, and its "
        "chat credential's tool list leaves the loader out (it is found by tool search only)"
    ),
}
"""Backends where Dynamic runs as On, and why (`registry.loads_skills_on`)."""


def _backends() -> set[str]:
    """Every backend a feature resolves under: the named ones and each profile's provider."""
    return {*BACKEND_NAMES, *(profile.provider for profile in PROFILES.values())}


def _found(key: str, backend: str, value: str) -> FeatureSnapshot:
    """`key` set to `value` for the workspace, resolved on `backend`."""
    place = FeaturePlace(uuid.uuid4(), "discord", "c1", agent_id="a", backend=backend)
    row = FeatureValueRow(
        tenant_id=place.tenant_id,
        tier="workspace",
        agent_id="",
        channel_id="",
        thread_key="",
        key=key,
        value=value,
        locked=False,
        set_by=None,
        surface="web",
        set_at=datetime.now(UTC),
        revision=1,
    )
    return FeatureSnapshot(place, 1, {key: resolve_one(FEATURES[key], None, place, [row])})


def _resolved(key: str, backend: str, value: str) -> tuple[str, str | None]:
    found = _found(key, backend, value).get(key)
    return found.value, found.fallback


def test_every_backend_loads_dynamic_skills_or_is_recorded_with_why() -> None:
    """Every backend, through the resolver: a loading one keeps Dynamic; the rest run it as
    On and say why (`fallback`), so a new backend must be added here, one way or the other."""
    assert _backends() == LOADS | set(NO_LOADER), "every backend is recorded"
    assert not LOADS & set(NO_LOADER), "never both"
    assert all(why for why in NO_LOADER.values()), "each with its reason"
    for backend in _backends():
        assert loads_skills_on(backend) == (backend in LOADS), backend
        for key in DYNAMIC_KEYS:
            got = _resolved(key, backend, DYNAMIC)
            on, fallback = _resolved(key, backend, "on")
            assert fallback is None, f"{key} on {backend}: On is no fallback"
            # A backend that fixes the value, or keeps the feature off, overrides any choice.
            fixed = on != "on" or backend in FEATURES[key].backend_fixed
            reason = None if fixed else "backend"
            want = (DYNAMIC, None) if backend in LOADS else (on, reason)
            assert got == want, f"{key} on {backend}: {got}"


def test_each_skill_is_attached_or_loadable_on_every_backend() -> None:
    """Every channel-skills value on every backend, through the resolver and
    `session_identity`: a loading backend leaves the skill to the loader, another attaches
    it as On, and Off neither; never neither where On attaches it, never both."""
    agent = ma_agent(id="a", mcp_servers=[_SERVER])
    for backend in _backends():
        for value in ("on", DYNAMIC, "off"):
            admission = cast(
                Admission,
                SimpleNamespace(
                    identity=SessionIdentity.of(_found("channel_skills", backend, value)),
                    shared_owner=None,
                    account_id=_ACCOUNT,
                    agent=agent,
                    toolset=_TOOLSET,
                    daimon_rule_tools=frozenset[str](),
                ),
            )
            identity = session_identity(admission, _MCP)
            attached = identity.extra_skills((_CHANNEL,), frozenset())
            loadable = identity.loadable_skills((), (_CHANNEL,), frozenset())
            loads = value == DYNAMIC and backend in LOADS
            want = ((), ()) if value == "off" else ((), (_CHANNEL,)) if loads else ((_CHANNEL,), ())
            assert (attached, loadable) == want, f"{value} on {backend}"


def test_a_session_without_the_loader_attaches_dynamic_skills_as_on() -> None:
    """Each thing that keeps the loader out makes the session attach its skills as On."""
    agent = ma_agent(id="a", mcp_servers=[_SERVER])

    def reaches(
        found: BetaManagedAgentsAgent = agent,
        settings: McpSettings | None = _MCP,
        account: uuid.UUID | None = _ACCOUNT,
        toolset: SessionToolset = _TOOLSET,
        rules: frozenset[str] = frozenset(),
    ) -> bool:
        return loader_reaches(
            found, settings, account_id=account, toolset=toolset, rule_tools=rules
        )

    assert reaches(), "a chat session with Daimon's tools loads"
    without = {
        "no MCP server": reaches(settings=None),
        "a shared thread": reaches(account=None),
        "an isolated agent": reaches(toolset=SessionToolset(daimon_tools=False)),
        "no Daimon server": reaches(found=ma_agent(id="a")),
        "a rule on a Daimon tool": reaches(rules=frozenset({"load_skill"})),
    }
    assert not any(without.values()), without
    values = {key: DYNAMIC for key in DYNAMIC_KEYS if key.endswith("_skills")}
    # `skill_guide`: a guide skill (`GUIDE_SKILLS`) on the agent's own list, Dynamic here.
    identity = SessionIdentity(values, dynamic_skills=frozenset({"skill_x", "skill_guide"}))
    own = ma_agent(
        id="a",
        skills=[
            {"type": "custom", "skill_id": "skill_own", "version": "1"},
            {"type": "custom", "skill_id": "skill_guide", "version": "1"},
        ],
    )
    assert identity.own_skills(own.skills) is None, "no loader: the agent's own attach, guide too"
    assert identity.extra_skills((_CHANNEL,), frozenset()) == (_CHANNEL,), "the channel's too"
    assert not identity.loadable_skills(own.skills, (_CHANNEL,), frozenset()), "none loadable"
    served = replace(identity, loads_skills=True)
    assert len(served.loadable_skills(own.skills, (_CHANNEL,), frozenset())) == 3, "vs a loader"


def test_the_docs_state_what_the_loader_can_load() -> None:
    docs = (Path(__file__).parents[2] / "docs/how-daimon-works.md").read_text()
    assert f"{MAX_EDIT_BYTES:,} bytes" in docs, "the docs state the loader's size limit"
