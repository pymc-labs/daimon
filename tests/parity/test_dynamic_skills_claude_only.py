"""Executable record: Dynamic skills load only in a Claude agent's chat session.

The skill loader reads the calling session's own record (`SessionSnapshot.loadable_skills`),
which only a chat turn's Managed Agents session keeps, under a Daimon credential that names
it. Gemini and OpenAI resolve Dynamic as On, and a session with no loader (a routine, agent
chat, the CLI, a shared thread, an agent whose Daimon tools are picked one by one or ruled)
attaches the skills as On, so no skill is ever left out.
"""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsCustomSkill
from daimon.core.agent_skill_files import MAX_EDIT_BYTES
from daimon.core.config import McpSettings
from daimon.core.features.model_input import SessionToolset
from daimon.core.features.registry import BACKEND_NAMES, DYNAMIC, DYNAMIC_KEYS, FEATURES
from daimon.core.features.session_identity import SessionIdentity
from daimon.core.features.snapshot import FeaturePlace, resolve_one
from daimon.core.skill_loading import loader_reaches
from daimon.core.stores.domain import FeatureValueRow
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.testing.ma_models import ma_agent
from pydantic import HttpUrl, SecretStr

_ACCOUNT, _TOOLSET = uuid.uuid4(), SessionToolset()
NO_LOADER_BACKENDS = ("gemini", "openai")
"""Backends where Dynamic runs as On (`registry.loads_skills_on`)."""


def _resolved(key: str, backend: str, value: str) -> tuple[str, str | None]:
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
    found = resolve_one(FEATURES[key], None, place, [row])
    return found.value, found.fallback


def test_dynamic_is_kept_only_on_the_backend_with_the_loader() -> None:
    """Every backend, through the resolver: only Claude keeps Dynamic; the rest run it as On
    and say why (`fallback`)."""
    assert set(NO_LOADER_BACKENDS) < set(BACKEND_NAMES), "every listed backend exists"
    for backend in BACKEND_NAMES:
        for key in DYNAMIC_KEYS:
            got = _resolved(key, backend, DYNAMIC)
            on, fallback = _resolved(key, backend, "on")
            assert fallback is None, f"{key} on {backend}: On is no fallback"
            # A backend that fixes the value, or keeps the feature off, overrides any choice.
            fixed = on != "on" or backend in FEATURES[key].backend_fixed
            reason = None if fixed else "backend"
            want = (on, reason) if backend in NO_LOADER_BACKENDS else (DYNAMIC, None)
            assert got == want, f"{key} on {backend}: {got}"


def test_a_session_without_the_loader_attaches_dynamic_skills_as_on() -> None:
    """Each thing that keeps the loader out makes the session attach its skills as On."""
    mcp = McpSettings(public_url=HttpUrl("https://daimon.example"), jwt_secret=SecretStr("s"))
    server = {"type": "url", "name": DAIMON_SERVER_NAME, "url": "https://daimon.example"}
    agent = ma_agent(id="a", mcp_servers=[server])

    def reaches(
        found: BetaManagedAgentsAgent = agent,
        settings: McpSettings | None = mcp,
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
    channel = BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_x", version="1")
    assert identity.own_skills(own.skills) is None, "no loader: the agent's own attach, guide too"
    assert identity.extra_skills((channel,), frozenset()) == (channel,), "the channel's too"
    assert not identity.loadable_skills(own.skills, (channel,), frozenset()), "none loadable"
    served = replace(identity, loads_skills=True)
    assert len(served.loadable_skills(own.skills, (channel,), frozenset())) == 3, "vs a loader"


def test_the_docs_state_what_the_loader_can_load() -> None:
    docs = (Path(__file__).parents[2] / "docs/how-daimon-works.md").read_text()
    assert f"{MAX_EDIT_BYTES:,} bytes" in docs, "the docs state the loader's size limit"
