"""Executable record: a self-hosted agent honours the three skill switches and gets the office skills.

Platform skills, agent skills and channel skills are switches of a place, as they are for a Claude
agent. A self-hosted reply leaves out each group whose switch is Off. Anthropic's built-in Word,
PowerPoint, Excel and PDF skills reach it as Daimon's open copies, from the local seeded files,
with no key and no notice. No database.
"""

from __future__ import annotations

import datetime as dt
import uuid
from pathlib import Path

import pytest
from daimon.core.features.registry import FEATURES
from daimon.core.features.session_identity import DEFAULT_IDENTITY, SessionIdentity
from daimon.core.skills.ingest import bundle_from_files
from daimon.core.stores.domain import ChannelSkillRow
from daimon.core.turn import selfhosted_deployment
from daimon.core.turn.selfhosted_tools import (
    TurnTools,
    build_turn_tools,
    load_seeded_turn_skill_bundles,
    switched_skills,
)
from mux.contracts.ids import SkillRef
from mux.profiles.selfhosted import LOOP

ROOT = Path(__file__).resolve().parents[2]
TENANT = uuid.UUID("00000000-0000-0000-0000-000000000009")
CHANNEL_BUNDLE = bundle_from_files(
    {"SKILL.md": b"---\nname: channel-note\ndescription: Notes.\n---\nTake notes."}
)
CHANNEL_ROW = ChannelSkillRow(
    tenant_id=TENANT,
    platform="teams",
    channel_id="C1",
    skill_id="channel-note",
    version="v1",
    name="channel-note",
    owner_agent_name=None,
    added_by_account_id=None,
    added_at=dt.datetime(2026, 10, 20, tzinfo=dt.UTC),
)
OWN = (SkillRef(id="marimo_notebooks"), SkillRef(id="pdf"))
PLATFORM = (SkillRef(id="docx", source="anthropic"), SkillRef(id="pptx", source="anthropic"))


def reply_skills(identity: SessionIdentity) -> TurnTools:
    own, platform, channel = switched_skills(
        identity, agent=OWN, platform=PLATFORM, channel=[CHANNEL_ROW]
    )
    bundles = load_seeded_turn_skill_bundles(ROOT / "defaults" / "skills", (*own, *platform))
    return build_turn_tools(
        daimon_mcp_url="https://mcp.example/mcp",
        tenant_id=TENANT,
        platform="teams",
        channel_id="C1",
        agent_names=("daimon",),
        skill_bundles={**bundles, ("channel-note", "v1"): CHANNEL_BUNDLE},
        agent_skills=own,
        platform_skills=platform,
        channel_skills=channel,
    )


def test_the_platform_skills_switch_can_be_set_on_a_self_hosted_agent() -> None:
    spec = FEATURES["platform_skills"]
    assert spec.tiers_on(LOOP.provider) == spec.tiers


def test_the_self_hosted_plan_applies_the_switches() -> None:
    assert "switched_skills(" in Path(selfhosted_deployment.__file__).read_text()


def test_office_skills_are_the_open_copies_with_no_notice() -> None:
    tools = reply_skills(DEFAULT_IDENTITY)
    assert tools.skipped == ()
    assert {skill.name for skill in tools.skills} == {
        "marimo_notebooks",
        "open-pdf",
        "open-docx",
        "open-pptx",
        "channel-note",
    }


@pytest.mark.parametrize(
    ("switch", "left_out"),
    [
        ("agent_skills", {"marimo_notebooks", "open-pdf"}),
        ("platform_skills", {"open-docx", "open-pptx"}),
        ("channel_skills", {"channel-note"}),
    ],
)
def test_each_switch_leaves_out_its_own_skills(switch: str, left_out: set[str]) -> None:
    everything = {skill.name for skill in reply_skills(DEFAULT_IDENTITY).skills}
    kept = {skill.name for skill in reply_skills(SessionIdentity({switch: "off"})).skills}
    assert kept == everything - left_out
