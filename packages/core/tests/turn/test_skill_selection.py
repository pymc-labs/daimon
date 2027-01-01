"""The skills a new session takes, selected once for every route (`select_skills`), on real rows."""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
from daimon.core.channel_skills import PlatformSkillMemory, new_session_skills
from daimon.core.config import McpSettings, Settings
from daimon.core.defaults.loader import load_platform_skills
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_MANAGED,
    tenant_scoped_display_title,
)
from daimon.core.features.registry import DYNAMIC
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.ma_resolver import ResolverCache
from daimon.core.skill_loading import session_identity
from daimon.core.specs import SkillRef
from daimon.core.stores.channel_skills import add_channel_skill
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.seeded_skills import record_seeded_skill
from daimon.core.turn.admission import (
    Admission,
    SkillPlace,
    gather_skills,
    place_features,
    select_skills,
)
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.private_job_grid import daimon_tools, own_skills
from daimon.testing.settings_mock import bare_settings
from mux.testing.drivers.anthropic.ma import build_fake_anthropic, list_response, skill_response
from pydantic import HttpUrl, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_DEFAULTS = Path(__file__).resolve().parents[4] / "defaults"
_MCP = McpSettings(public_url=HttpUrl("https://daimon.example"), jwt_secret=SecretStr("s" * 32))
_SERVER = {"type": "url", "name": "daimon-mcp", "url": "https://daimon.example"}
GUIDE, ARTIFACTS = "skill_workflow-authoring", "skill_artifacts"
ROOM_SKILL = "skill_room"


@dataclass(frozen=True)
class _ByProvider:
    """What a chat turn reads them from."""

    anthropic: Any
    sessionmaker: async_sessionmaker[AsyncSession]
    settings: Settings
    platform_skills: Mapping[str, Any]
    platform_skill_memory: PlatformSkillMemory
    mcp: McpSettings | None = field(default_factory=lambda: _MCP)
    resolver_cache: ResolverCache | None = None


_NAMES_TOOLS = daimon_tools(now=True)
# The agent's own skills | the values set for its workspace | its tools | attached | loaded |
# left out past the attached limit. In every case the room has a skill of its own, and one
# that another agent keeps there.
_CASES: dict[str, tuple[int, dict[str, str], dict[str, Any], set[str], set[str], set[str]]] = {
    "all-on": (1, {}, daimon_tools(True), {"skill_01", GUIDE, ARTIFACTS, ROOM_SKILL}, set(), set()),
    "no-artifacts": (
        1, {"artifacts": "off"}, daimon_tools(True), {"skill_01", GUIDE, ROOM_SKILL}, set(), set(),
    ),
    "no-platform-skills": (
        1, {"platform_skills": "off"}, daimon_tools(True), {"skill_01", ROOM_SKILL}, set(), set(),
    ),
    "no-agent-skills": (
        1, {"agent_skills": "off"}, daimon_tools(True), {GUIDE, ARTIFACTS, ROOM_SKILL}, set(), set(),
    ),
    "no-channel-skills": (
        1, {"channel_skills": "off"}, daimon_tools(True), {"skill_01", GUIDE, ARTIFACTS}, set(), set(),
    ),
    # The guide is picked first, then the room's, then the capability's.
    "one-place-short": (
        48, {}, daimon_tools(True), {*own_skills(48), GUIDE, ROOM_SKILL}, set(), {ARTIFACTS},
    ),
    # With the agent's own at the limit the capability's is left out too, and not named.
    "full": (50, {}, daimon_tools(True), {*own_skills(50)}, set(), {GUIDE, ROOM_SKILL}),
    "full-and-loaded": (
        50, {"agent_skills": DYNAMIC}, daimon_tools(True), {GUIDE, ROOM_SKILL, ARTIFACTS},
        {*own_skills(50)}, set(),
    ),
    "the-room-loaded": (
        49, {"channel_skills": DYNAMIC}, daimon_tools(True), {*own_skills(49), GUIDE}, {ROOM_SKILL},
        {ARTIFACTS},
    ),
    "dynamic-without-the-loader": (
        50, {"agent_skills": DYNAMIC}, _NAMES_TOOLS, {*own_skills(50)}, set(),
        {GUIDE, ROOM_SKILL},
    ),
    # Nothing is asked: the guide's id is remembered, and no id is known for the capability's.
    "no-provider-client": (1, {}, daimon_tools(True), {"skill_01", GUIDE, ROOM_SKILL}, set(), set()),
}  # fmt: skip


@pytest.mark.parametrize("case", _CASES)
async def test_a_session_takes_its_skills_from_one_selection(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], case: str
) -> None:
    own, values, tools, attached, loaded, left_out = _CASES[case]
    tenant = await make_tenant(db_session, platform="discord")
    for name in ("workflow-authoring", "artifacts"):
        await record_seeded_skill(
            db_session, tenant_id=tenant.id, name=name, content_hash="1",
            anthropic_id=f"skill_{name}",
        )  # fmt: skip
    for skill, name, owner in ((ROOM_SKILL, "room", None), ("skill_others", "others", "other")):
        await add_channel_skill(
            db_session, tenant_id=tenant.id, platform="discord", channel_id="C1", skill_id=skill,
            version="1", name=name, owner_agent_name=owner, actor_account_id=None,
        )  # fmt: skip
    for key, value in {"artifacts": "on", **values}.items():
        await set_feature_value(
            db_session, tenant_id=tenant.id, target=FeatureTarget("workspace"), key=key,
            value=value, set_by=None, surface="chat",
        )  # fmt: skip
    await db_session.commit()
    agent = ma_agent(
        id="ag_1", name="default", tenant_id=tenant.id, metadata={MA_METADATA_KEY_MANAGED: "true"},
        tools=[tools], mcp_servers=[_SERVER],
        skills=[{"type": "custom", "skill_id": skill, "version": "1"} for skill in own_skills(own)],
    )  # fmt: skip

    def listed(request: httpx.Request) -> httpx.Response:
        """The workspace's skills list, all this selection asks for.

        Synthetic rows on the SDK's own model (`skill_response`), in the shared last-page
        shape, which was observed for other lists and not for this one."""
        assert (request.method, request.url.path) == ("GET", "/v1/skills")
        return list_response(
            [
                skill_response(
                    f"skill_{name}", tenant_scoped_display_title(tenant_id=tenant.id, name=name)
                )
                for name in ("workflow-authoring", "artifacts")
            ]
        )

    settings = bare_settings().model_copy(update={"mcp": _MCP})
    added: Mapping[str, list[SkillRef]] = {
        name: [ref for ref in refs if ref.skill_id == "workflow-authoring"]
        for name, refs in load_platform_skills(_DEFAULTS).items()
    }
    account, now = uuid.uuid4(), datetime.now(UTC)
    asks = case != "no-provider-client"
    memory = PlatformSkillMemory({} if asks else {(tenant.id, "workflow-authoring"): GUIDE})
    client = build_fake_anthropic(listed) if asks else None
    deps = _ByProvider(client, db_session_factory, settings, added, memory)
    where = FeaturePlace.of(tenant.id, "discord", "C1", agent_id=agent.id, backend="anthropic")
    place = SkillPlace(tenant.id, "discord", "C1", ("default",))
    turn = Admission(
        account, agent, ma_environment(id="env", name="default", tenant_id=tenant.id),
        cast(Any, None), features=await place_features(deps, where, agent),
    )  # fmt: skip
    gathered = await gather_skills(deps, agent, place, now=now)
    turn = await select_skills(deps, turn, place, now=now, gathered=gathered)
    found = new_session_skills(session_identity(turn, _MCP), turn)
    got = [{s.skill_id for s in part} for part in (found.attached, found.loadable, found.left_out)]
    assert got == [attached, loaded, left_out]
