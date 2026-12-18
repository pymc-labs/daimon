"""Admission finds a guide skill's id only where its capability is Dynamic and loads."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from daimon.core.channel_skills import PlatformSkillMemory
from daimon.core.config import McpSettings
from daimon.core.defaults.metadata import tenant_scoped_display_title
from daimon.core.features.registry import DYNAMIC, GUIDE_SKILLS, WORKSPACE_SKILLS
from daimon.core.features.resolver import ResolvedFeature
from daimon.core.features.snapshot import FeaturePlace, FeatureSnapshot
from daimon.core.scope import ResolvedConfig
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.core.turn import admission as admission_module
from daimon.core.turn.admission import Admission
from daimon.core.turn.deps import TurnDeps
from daimon.testing.ma_models import ma_agent, ma_environment
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from pydantic import HttpUrl, SecretStr

_TENANT = uuid.uuid4()
_with_guide_skills = admission_module._with_guide_skills  # pyright: ignore[reportPrivateUsage]
_with_feature_skills = admission_module._with_feature_skills  # pyright: ignore[reportPrivateUsage]
_MCP = McpSettings(public_url=HttpUrl("https://daimon.example"), jwt_secret=SecretStr("s"))
_SERVER = {"type": "url", "name": DAIMON_SERVER_NAME, "url": "https://daimon.example"}


def _admission(value: str, artifacts: str = "off") -> Admission:
    place = FeaturePlace(_TENANT, "discord", "c1", agent_id="a")
    features = {
        "notebooks": ResolvedFeature("notebooks", value, "channel"),
        "artifacts": ResolvedFeature("artifacts", artifacts, "channel"),
    }
    return Admission(
        account_id=uuid.uuid4(),
        agent=ma_agent(id="a", mcp_servers=[_SERVER]),
        environment=ma_environment(id="env_1", tenant_id=_TENANT),
        config=ResolvedConfig(agent_name="daimon", environment_name="default"),
        features=FeatureSnapshot(place, 1, features),
    )


def _row(skill_id: str, name: str) -> dict[str, str]:
    return {
        "id": skill_id,
        "created_at": "2026-01-01T00:00:00Z",
        "display_title": tenant_scoped_display_title(tenant_id=_TENANT, name=name),
        "latest_version": "1",
        "source": "custom",
        "type": "skill",
        "updated_at": "2026-01-01T00:00:00Z",
    }


_NOTEBOOKS = next(name for name, key in GUIDE_SKILLS.items() if key == "notebooks")
_ROWS = [_row("skill_marimo", _NOTEBOOKS), _row("skill_artifacts", next(iter(WORKSPACE_SKILLS)))]


async def test_a_guide_id_is_read_only_where_its_capability_is_dynamic_and_loads() -> None:
    """Inert: On, Off, or Dynamic without the loader reads no skills list and changes nothing;
    Dynamic with the loader finds the seeded skill's id by its seeded title."""
    reads: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        reads.append(request.url.path)
        return httpx.Response(200, json={"data": _ROWS, "next_page": None})

    def deps(mcp: McpSettings | None) -> TurnDeps:
        fields = {
            "anthropic": build_fake_anthropic(handler),
            "mcp": mcp,
            "platform_skill_memory": PlatformSkillMemory(),
            "resolver_cache": None,
        }
        return cast(TurnDeps, SimpleNamespace(**fields))

    for value, mcp in (("on", _MCP), ("off", _MCP), (DYNAMIC, None)):
        admission = _admission(value)
        got = await _with_guide_skills(deps(mcp), admission, tenant_id=_TENANT)
        assert got is admission, f"{value}, loader {mcp is not None}: unchanged"
    assert not reads, "no skills list read"
    got = await _with_guide_skills(deps(_MCP), _admission(DYNAMIC), tenant_id=_TENANT)
    assert got.dynamic_skill_ids == {"skill_marimo"}, "the guide leaves to the loader"
    assert reads == ["/v1/skills"], "one list read"


@pytest.mark.parametrize(
    ("profile", "carries"),
    [
        (None, True),
        ("anthropic.managed_agents", True),
        ("gemini.inline_reuse", True),
        ("openai.persistent_workspace", True),
        ("selfhosted.loop", False),
    ],
)
async def test_every_backend_but_self_hosted_gets_the_capabilities_skills(
    profile: str | None, carries: bool
) -> None:
    """A capability's skill joins the turn's platform skills, and its Dynamic guide goes to
    the loader, on Claude, Gemini and OpenAI alike; self-hosted adds its own elsewhere."""
    fields = {
        "anthropic": build_fake_anthropic(
            lambda _r: httpx.Response(200, json={"data": _ROWS, "next_page": None})
        ),
        "mcp": _MCP,
        "platform_skill_memory": PlatformSkillMemory(),
        "resolver_cache": None,
    }
    deps = cast(TurnDeps, SimpleNamespace(**fields))
    revision = None if profile is None else cast(Any, SimpleNamespace(profile=profile))
    admission = replace(
        _admission(DYNAMIC, artifacts="on"),
        backend_revision=revision,
        backend_revision_origin="agent",
    )
    now = datetime.now(UTC)
    got = await _with_feature_skills(
        deps, admission, tenant_id=_TENANT, platform="discord", now=now
    )
    got = await _with_guide_skills(deps, got, tenant_id=_TENANT)
    if not carries:
        assert got is admission, "unchanged"
        return
    assert [s.skill_id for s in got.channel_skills] == ["skill_artifacts"], "the artifacts skill"
    assert got.platform_skill_ids == {"skill_artifacts"}, "as a platform skill"
    assert got.dynamic_skill_ids == {"skill_marimo"}, "the notebooks guide to the loader"


async def test_a_capability_skill_past_the_cap_is_marked_as_the_platforms() -> None:
    """Left out past the attached cap, it is still marked (`platform_skill_ids`), so a
    conversation that goes without the platform's skills is never told it missed it."""
    from anthropic.types.beta import BetaManagedAgentsCustomSkill
    from daimon.core.channel_skills import AGENT_SKILL_CAP

    fields = {
        "anthropic": build_fake_anthropic(
            lambda _r: httpx.Response(200, json={"data": _ROWS, "next_page": None})
        ),
        "mcp": _MCP,
        "platform_skill_memory": PlatformSkillMemory(),
        "resolver_cache": None,
    }
    deps = cast(TurnDeps, SimpleNamespace(**fields))
    own = [
        {"type": "custom", "skill_id": f"skill_{i}", "version": "1"}
        for i in range(AGENT_SKILL_CAP - 1)
    ]
    channel = BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_c", version="1")
    admission = replace(
        _admission("on", artifacts="on"),
        agent=ma_agent(id="a", mcp_servers=[_SERVER], skills=own),
        channel_skills=(channel,),
    )
    got = await _with_feature_skills(
        deps, admission, tenant_id=_TENANT, platform="discord", now=datetime.now(UTC)
    )
    assert [s.skill_id for s in got.skills_left_out] == ["skill_artifacts"], "past the cap"
    assert got.platform_skill_ids == {"skill_artifacts"}, "and marked"
