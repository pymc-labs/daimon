"""Admission finds a guide skill's id only where its capability is Dynamic and loads."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import cast

import httpx
from daimon.core.channel_skills import PlatformSkillMemory
from daimon.core.config import McpSettings
from daimon.core.defaults.metadata import tenant_scoped_display_title
from daimon.core.features.registry import DYNAMIC, GUIDE_SKILLS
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
_MCP = McpSettings(public_url=HttpUrl("https://daimon.example"), jwt_secret=SecretStr("s"))
_SERVER = {"type": "url", "name": DAIMON_SERVER_NAME, "url": "https://daimon.example"}


def _admission(value: str) -> Admission:
    place = FeaturePlace(_TENANT, "discord", "c1", agent_id="a")
    features = {"notebooks": ResolvedFeature("notebooks", value, "channel")}
    return Admission(
        account_id=uuid.uuid4(),
        agent=ma_agent(id="a", mcp_servers=[_SERVER]),
        environment=ma_environment(id="env_1", tenant_id=_TENANT),
        config=ResolvedConfig(agent_name="daimon", environment_name="default"),
        features=FeatureSnapshot(place, 1, features),
    )


async def test_a_guide_id_is_read_only_where_its_capability_is_dynamic_and_loads() -> None:
    """Inert: On, Off, or Dynamic without the loader reads no skills list and changes nothing;
    Dynamic with the loader finds the seeded skill's id by its seeded title."""
    reads: list[str] = []
    name = next(name for name, key in GUIDE_SKILLS.items() if key == "notebooks")
    title = tenant_scoped_display_title(tenant_id=_TENANT, name=name)
    row = {
        "id": "skill_marimo",
        "created_at": "2026-01-01T00:00:00Z",
        "display_title": title,
        "latest_version": "1",
        "source": "custom",
        "type": "skill",
        "updated_at": "2026-01-01T00:00:00Z",
    }

    def handler(request: httpx.Request) -> httpx.Response:
        reads.append(request.url.path)
        return httpx.Response(200, json={"data": [row], "next_page": None})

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
