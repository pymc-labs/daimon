"""Channel skills: which skill a channel may add, and which a turn there runs with."""

from __future__ import annotations

import itertools
import json
import uuid
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import httpx
import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta import (
    BetaManagedAgentsAgent,
    BetaManagedAgentsAnthropicSkill,
    BetaManagedAgentsCustomSkill,
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import build_subject
from daimon.core.channel_backend import channel_ref, clear_channel_backend, set_channel_backend
from daimon.core.channel_skills import (
    PLATFORM_SKILL_RETRY_AFTER,
    REFUSALS,
    ChannelSkillChoice,
    PlatformSkillMemory,
    applicable_skills,
    channel_pin_applies,
    channel_skill_leaves,
    choose_channel_skill,
    fit_attached,
    fit_skills,
    may_set_channel_skills,
    platform_skill_refs,
    skill_refusal,
    skill_room,
    turn_channel_skills,
    turn_platform_skills,
)
from daimon.core.config import McpSettings, Settings
from daimon.core.constants import AGENT_SKILL_CAP, LOADABLE_SKILL_CAP
from daimon.core.defaults.loader import load_platform_skills
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_ISOLATED,
    MA_METADATA_KEY_MANAGED,
    tenant_scoped_display_title,
)
from daimon.core.features.model_input import agent_toolset
from daimon.core.features.registry import DYNAMIC
from daimon.core.features.session_identity import IDENTITY_RESOLVE_KEYS, SessionIdentity
from daimon.core.features.snapshot import FeaturePlace, FeatureSnapshot, resolve_features
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import ResolverCache
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.session_snapshot import MaSkill
from daimon.core.specs import SkillRef
from daimon.core.stores import agent_backends
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.channel_changes import list_changes
from daimon.core.stores.channel_skills import (
    add_channel_skill,
    list_channel_skills,
    remove_channel_skill,
)
from daimon.core.stores.domain import ChannelSkillRow, FeatureTarget, TenantRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.turn.runtime_defaults import capture_template_rows
from daimon.core.turn.runtimes import hosted_profiles
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.settings_mock import bare_settings
from mux.contracts.config import BackendConfig, ConfigRevision, ResolvedBackend
from mux.contracts.ids import PROVIDERS, Provider
from mux.profiles import backend_selection, get_profile, open_models
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from pydantic import HttpUrl, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

if TYPE_CHECKING:
    from daimon.core.features.snapshot import Sessions
    from daimon.core.turn.admission import Admission

_choose_channel_skill = partial(
    choose_channel_skill, channel_id="C1", current=(), platform="slack", settings=None
)


_NOW = datetime(2026, 9, 13, 12, 0, tzinfo=UTC)
#: A deployment that serves Daimon's tools with a signed credential (`place_reaches_loader`).
_SERVED = bare_settings().model_copy(
    update={
        "mcp": McpSettings(
            public_url=HttpUrl("https://mcp.example/mcp"), jwt_secret=SecretStr("s" * 32)
        )
    }
)
_DEFAULTS = Path(__file__).resolve().parents[3] / "defaults"


def _skill(skill_id: str, title: str, *, version: str | None = "v2") -> dict[str, object]:
    return {
        "id": skill_id,
        "created_at": _NOW.isoformat(),
        "display_title": title,
        "latest_version": version,
        "source": "custom",
        "type": "skill",
        "updated_at": _NOW.isoformat(),
    }


def _client(skills: Sequence[dict[str, object]]) -> AsyncAnthropic:
    def handler(request: httpx.Request) -> httpx.Response:
        assert (request.method, request.url.path) == ("GET", "/v1/skills")
        return httpx.Response(200, json={"data": list(skills), "next_page": None})

    return build_fake_anthropic(handler)


def _row(
    skill_id: str, name: str, *, owner: str | None = None, version: str = "v1"
) -> ChannelSkillRow:
    return ChannelSkillRow(
        tenant_id=uuid.uuid4(),
        platform="slack",
        channel_id="C1",
        skill_id=skill_id,
        version=version,
        name=name,
        owner_agent_name=owner,
        added_by_account_id=None,
        added_at=_NOW,
    )


async def test_a_library_skill_is_chosen_by_name_at_its_latest_version(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    title = tenant_scoped_display_title(tenant_id=tenant.id, name="pdf-tools")
    client = _client([_skill("skill_lib", title)])

    choice = await _choose_channel_skill(
        db_session,
        client,
        tenant_id=tenant.id,
        skill="pdf-tools",
        agent=ma_agent(name="shared"),
        platform_skills={},
    )

    assert not isinstance(choice, str)
    assert (choice.skill_id, choice.version, choice.name, choice.owner_agent_name) == (
        "skill_lib",
        "v2",
        "pdf-tools",
        None,
    )


async def test_another_agents_upload_and_another_tenants_skill_are_refused(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    other_agent = tenant_scoped_display_title(tenant_id=tenant.id, name="x", agent_name="other")
    foreign = tenant_scoped_display_title(tenant_id=uuid.uuid4(), name="y")
    client = _client([_skill("skill_other", other_agent), _skill("skill_foreign", foreign)])

    async def choose(skill: str) -> ChannelSkillChoice | str:
        return await _choose_channel_skill(
            db_session,
            client,
            tenant_id=tenant.id,
            skill=skill,
            agent=ma_agent(name="shared"),
            platform_skills={},
        )

    assert await choose("skill_other") == "not_usable"
    assert await choose("other/x") == "not_usable"
    assert await choose("skill_foreign") == "not_found"
    assert await choose("missing") == "not_found"


async def test_the_answering_agents_own_upload_is_usable_unless_isolated_elsewhere(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    title = tenant_scoped_display_title(tenant_id=tenant.id, name="x", agent_name="rx")
    client = _client([_skill("skill_rx", title)])
    agent = ma_agent(name="rx")

    async def choose() -> ChannelSkillChoice | str:
        return await _choose_channel_skill(
            db_session, client, tenant_id=tenant.id, skill="rx/x", agent=agent, platform_skills={}
        )

    usable = await choose()
    assert not isinstance(usable, str) and usable.owner_agent_name == "rx"

    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(
            sealed_channel_ids=("C2",),
            isolated_channel_ids=("C2",),
            agent_channel_pins={"rx": ("C2",)},
        ),
    )
    assert await choose() == "not_usable", "an isolated channel's agent keeps its skills there"


async def test_a_clashing_mount_and_a_full_agent_are_refused(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    lib = tenant_scoped_display_title(tenant_id=tenant.id, name="report")
    own = tenant_scoped_display_title(tenant_id=tenant.id, name="report", agent_name="shared")
    client = _client([_skill("skill_lib", lib), _skill("skill_own", own)])

    clash = await _choose_channel_skill(
        db_session,
        client,
        tenant_id=tenant.id,
        skill="report",
        agent=ma_agent(
            name="shared", skills=[{"type": "custom", "skill_id": "skill_own", "version": "1"}]
        ),
        platform_skills={},
    )
    assert clash == "mount_clash"

    full = ma_agent(
        name="shared",
        skills=[
            {"type": "custom", "skill_id": f"skill_{i}", "version": "1"}
            for i in range(AGENT_SKILL_CAP)
        ],
    )
    too_many = await _choose_channel_skill(
        db_session, client, tenant_id=tenant.id, skill="report", agent=full, platform_skills={}
    )
    assert too_many == "too_many"


def test_a_turn_adds_only_skills_the_agent_lacks_and_may_run() -> None:
    agent = ma_agent(
        name="shared", skills=[{"type": "custom", "skill_id": "skill_held", "version": "1"}]
    )
    rows = [
        _row("skill_held", "held"),
        _row("skill_lib", "lib"),
        _row("skill_other", "other", owner="other"),
        _row("skill_own", "own", owner="shared"),
        _row("skill_dup", "lib"),
    ]

    picked = applicable_skills(rows, agent=agent, agent_names=("shared",), bodies=None)

    assert [(s.skill_id, s.version) for s in picked] == [("skill_lib", "v1"), ("skill_own", "v1")]


def test_live_channel_selection_uses_the_same_owner_filter() -> None:
    rows = [_row("skill_own", "own", owner="shared"), _row("skill_other", "other", owner="other")]
    agent = ma_agent(name="shared", skills=[])
    picked = applicable_skills(rows, agent=agent, agent_names=("shared",), bodies=None)
    assert [skill.skill_id for skill in picked] == [
        row.skill_id for row in rows if channel_pin_applies(row, agent_names=("shared",))
    ]


def test_skills_left_to_the_loader_take_no_attached_slot() -> None:
    """Dynamic channel skills fill their own room under `LOADABLE_SKILL_CAP`; without the
    loader they attach as On, under `AGENT_SKILL_CAP` as before."""

    def custom(prefix: str, count: int) -> list[BetaManagedAgentsCustomSkill]:
        return [
            BetaManagedAgentsCustomSkill(type="custom", skill_id=f"{prefix}{i}", version="1")
            for i in range(count)
        ]

    held = [(s, "agent_skills") for s in custom("own", AGENT_SKILL_CAP - 1)]
    wanted = custom("channel", LOADABLE_SKILL_CAP + 10)
    identity = SessionIdentity({"channel_skills": DYNAMIC}, loads_skills=True)
    fit = fit_skills(held, wanted, "channel_skills", identity.leaves)
    assert fit.kept == tuple(wanted[:LOADABLE_SKILL_CAP]) and not fit.over
    assert fit.over_loadable == tuple(wanted[LOADABLE_SKILL_CAP:])
    unserved = SessionIdentity({"channel_skills": DYNAMIC}).leaves
    as_on = fit_skills(held, wanted, "channel_skills", unserved)
    assert as_on == fit_skills(held, wanted, "channel_skills"), "as On"
    assert as_on.kept == tuple(wanted[:1]), "one attached slot left"
    own = ma_agent(id="a").model_copy(update={"skills": [s for s, _ in held]})
    capability = replace(identity, dynamic_skills=frozenset({own.skills[0].skill_id}))
    assert capability.leaves(own.skills[0], "agent_skills"), "a guide on the agent's own list"


def test_a_session_built_without_the_loader_attaches_within_the_cap() -> None:
    """Admission left 60 Dynamic channel skills to the loader; the session, built as a shared
    thread, can't reach it and attaches them as On: 40 fit beside the agent's 10."""
    skills = [
        BetaManagedAgentsCustomSkill(type="custom", skill_id=f"skill_{i}", version="1")
        for i in range(70)
    ]
    agent = ma_agent(id="a").model_copy(update={"skills": skills[:10]})
    fields = {
        "agent": agent,
        "channel_skills": tuple(skills[10:]),
        "platform_skill_ids": (),
        "skills_left_out": (),
    }
    admission = cast("Admission", SimpleNamespace(**fields))
    built = SessionIdentity({"channel_skills": DYNAMIC})
    fit = fit_attached(built, admission)
    assert fit.kept == tuple(skills[10:AGENT_SKILL_CAP])
    assert fit.over == tuple(skills[AGENT_SKILL_CAP:]), "the rest go to the notice"
    loads = fit_attached(replace(built, loads_skills=True), admission)
    assert loads.kept == tuple(skills[10:]) and not loads.over
    trimmed = cast("Admission", SimpleNamespace(**{**fields, "channel_skills": fit.kept}))
    assert fit_attached(SessionIdentity(), trimmed).kept == fit.kept, "already within: unchanged"


async def test_a_turn_reads_the_channels_rows_and_drops_a_clash_with_the_agent(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    for skill_id, name in (("skill_a", "a"), ("skill_b", "b")):
        await add_channel_skill(
            db_session,
            tenant_id=tenant.id,
            platform="slack",
            channel_id="C1",
            skill_id=skill_id,
            version="v1",
            name=name,
            owner_agent_name=None,
            actor_account_id=None,
        )
    await db_session.commit()
    own_b = tenant_scoped_display_title(tenant_id=tenant.id, name="b", agent_name="shared")
    client = _client([_skill("skill_own_b", own_b)])
    agent = ma_agent(
        name="shared", skills=[{"type": "custom", "skill_id": "skill_own_b", "version": "1"}]
    )

    async def turn(channel_id: str) -> list[str]:
        picked = await turn_channel_skills(
            db_session_factory,
            client,
            tenant_id=tenant.id,
            platform="slack",
            channel_id=channel_id,
            agent=agent,
            agent_names=("shared",),
        )
        return [skill.skill_id for skill in picked.kept]

    assert await turn("C1") == ["skill_a"]
    assert await turn("C2") == []
    assert await remove_channel_skill(
        db_session,
        tenant_id=tenant.id,
        platform="slack",
        channel_id="C1",
        skill_id="skill_a",
        actor_account_id=None,
        surface="cli",
    )
    assert not await remove_channel_skill(
        db_session,
        tenant_id=tenant.id,
        platform="slack",
        channel_id="C1",
        skill_id="skill_a",
        actor_account_id=None,
        surface="cli",
    )
    rows = await list_channel_skills(db_session, tenant_id=tenant.id, platform="slack")
    assert [row.skill_id for row in rows] == ["skill_b"]
    [record] = await list_changes(db_session, tenant_id=tenant.id, channel_id="C1")
    assert (record.setting, record.surface) == ("skills", "cli"), "only the real removal records"


async def test_a_shared_listing_missing_a_skill_the_agent_now_holds_is_read_again(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A skill the agent gained after the listing was cached still keeps a clashing
    channel skill out: the stale listing is read again rather than trusted."""
    tenant_id = uuid.uuid4()
    own_b = tenant_scoped_display_title(tenant_id=tenant_id, name="b", agent_name="shared")
    listing: list[dict[str, object]] = []
    client = _client(listing)
    cache = ResolverCache()

    async def turn(skills: list[dict[str, str]]) -> list[str]:
        picked = await turn_channel_skills(
            db_session_factory,
            client,
            tenant_id=tenant_id,
            platform="slack",
            channel_id="C1",
            agent=ma_agent(name="shared", skills=skills),
            agent_names=("shared",),
            rows=[_row("skill_b", "b")],
            cache=cache,
        )
        return [skill.skill_id for skill in picked.kept]

    assert await turn([]) == ["skill_b"], "no clash while the agent holds nothing"
    listing.append(_skill("skill_own_b", own_b))
    held = [{"type": "custom", "skill_id": "skill_own_b", "version": "1"}]
    assert await turn(held) == [], "the fresh listing shows the clash, so skill_b stays out"


def _default_agent(*, managed: bool = True) -> BetaManagedAgentsAgent:
    """The seeded default agent as the provider holds it: its 11 custom skills, no built-ins."""
    return ma_agent(
        name="default",
        tenant_id=uuid.uuid4(),
        metadata={MA_METADATA_KEY_MANAGED: "true"} if managed else None,
        skills=[
            {"type": "custom", "skill_id": f"skill_own_{i}", "version": "1"} for i in range(11)
        ],
    )


@pytest.mark.parametrize("configured", [True, False], ids=["microsoft-on", "microsoft-off"])
@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
def test_the_default_agents_office_skills_are_added_on_teams_only(
    platform: str, configured: bool
) -> None:
    """`defaults/` limits docx, pptx, xlsx and microsoft-365 to Teams; others add workflow-authoring.

    microsoft-365 also requires Microsoft accounts to be set up.
    """
    features = frozenset({"microsoft_accounts"} if configured else ())
    limited = load_platform_skills(_DEFAULTS, features=features)
    refs = platform_skill_refs(_default_agent(), platform, limited)
    office = ["docx", "pptx", "xlsx"]
    expected = (office + ["microsoft-365"] * configured) if platform == "teams" else []
    assert [ref.skill_id for ref in refs] == [*expected, "workflow-authoring"], (
        "only a Teams turn gets the Office skills, and microsoft-365 only where it is set up"
    )
    assert (
        platform_skill_refs(_default_agent(managed=False), "teams", load_platform_skills(_DEFAULTS))
        == ()
    ), "an agent the defaults pipeline does not manage never gets them, whatever its name"


def test_every_chat_platform_adds_workflow_authoring() -> None:
    limited = load_platform_skills(_DEFAULTS, features=frozenset())
    platforms = ("discord", "slack", "teams", "web")
    on = {
        p: [r.skill_id for r in platform_skill_refs(_default_agent(), p, limited)]
        for p in platforms
    }
    assert all(on[p][-1:] == ["workflow-authoring"] for p in platforms), on
    assert all(on[p] == ["workflow-authoring"] for p in ("discord", "slack", "web")), on


async def test_platform_skills_count_toward_the_cap_and_a_dropped_skill_is_logged(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The default agent's 11 skills leave room for the rest of the cap, 1 fewer on Slack and
    Discord and 5 fewer on Teams.

    The provider's limit counts the whole session `skills` list, so the Office
    built-ins and `microsoft-365` added on Teams count first; a channel that
    added 9 runs there with its first 5 and one warning.
    """
    agent = _default_agent()
    tenant_id = uuid.uuid4()
    m365 = tenant_scoped_display_title(tenant_id=tenant_id, name="microsoft-365")
    wfa = tenant_scoped_display_title(tenant_id=tenant_id, name="workflow-authoring")
    uploads = [_skill("skill_m365", m365), _skill("skill_wfa", wfa)]
    office = (
        await turn_platform_skills(
            _client(uploads),
            tenant_id=tenant_id,
            platform="teams",
            agent=agent,
            platform_skills=load_platform_skills(_DEFAULTS),
            now=_NOW,
        )
    ).kept
    assert [(s.type, s.skill_id, s.version) for s in office] == [
        *(("anthropic", name, "latest") for name in ("docx", "pptx", "xlsx")),
        ("custom", "skill_m365", "latest"),
        ("custom", "skill_wfa", "latest"),
    ], "the built-ins need no lookup; the seeded uploads are found by title; all run at latest"
    chat = tuple(s for s in office if s.skill_id == "skill_wfa")
    assert skill_room(agent, chat) == AGENT_SKILL_CAP - 12, "on Slack and Discord it takes one"
    assert skill_room(agent, office) == AGENT_SKILL_CAP - 16, "on Teams the platform's count too"
    unconfigured = await turn_platform_skills(
        _client(uploads),
        tenant_id=tenant_id,
        platform="teams",
        agent=agent,
        platform_skills=load_platform_skills(_DEFAULTS, features=frozenset()),
        now=_NOW,
    )
    assert skill_room(agent, unconfigured.kept) == AGENT_SKILL_CAP - 15, (
        "without Microsoft accounts, Teams keeps the room microsoft-365 would take"
    )

    room, room_slack = AGENT_SKILL_CAP - 16, AGENT_SKILL_CAP - 12

    async def turn(count: int, platform_skills: Sequence[MaSkill] = office) -> list[str]:
        picked = await turn_channel_skills(
            db_session_factory,
            _client([]),
            tenant_id=tenant_id,
            platform="teams",
            channel_id="C1",
            agent=agent,
            agent_names=("default",),
            rows=[_row(f"skill_{i}", f"s{i}") for i in range(count)],
            platform_skills=platform_skills,
        )
        return [s.skill_id for s in picked.kept]

    with capture_logs() as logs:
        first, second = await turn(room + 4), await turn(room + 4)
        await turn(room + 5)
    assert first == second == [f"skill_{i}" for i in range(room)], (
        "the channel skills that fit run on every turn, the same ones each time"
    )
    warnings = [log["dropped"] for log in logs if log["event"] == "channel_skills.over_cap"]
    assert warnings == [
        [f"skill_{i}" for i in range(room, room + 4)],
        [f"skill_{i}" for i in range(room, room + 5)],
    ], "the dropped skills are named once, not on every turn, and again only when they change"
    assert await turn(room_slack, chat) == [f"skill_{i}" for i in range(room_slack)], (
        "without the Office skills, the Slack and Discord room fits"
    )


async def test_a_custom_platform_skill_keeps_its_last_id_through_a_failed_read() -> None:
    """A custom platform skill resolves to the tenant's upload by title.

    A failed read keeps the id last seen, so the session's skills don't change
    and it isn't replaced; only a complete list without it leaves it out, and
    that is logged once per process.
    """
    tenant_id = uuid.uuid4()
    agent = _default_agent()
    limited = {"default": (SkillRef(type="custom", skill_id="m365", platforms=("teams",)),)}
    title = tenant_scoped_display_title(tenant_id=tenant_id, name="m365")
    memory = PlatformSkillMemory()

    def failing(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, json={"type": "error", "error": {"type": "api_error"}})

    async def turn(client: AsyncAnthropic, memory: PlatformSkillMemory = memory) -> list[str]:
        picked = await turn_platform_skills(
            client,
            tenant_id=tenant_id,
            platform="teams",
            agent=agent,
            platform_skills=limited,
            now=_NOW,
            memory=memory,
        )
        return [s.skill_id for s in picked.kept]

    with capture_logs() as logs:
        assert await turn(_client([_skill("skill_m365", title)])) == ["skill_m365"], (
            "the seeded upload is added by its id"
        )
        assert await turn(build_fake_anthropic(failing)) == ["skill_m365"], (
            "a failed read keeps the last id, so the session reads as current"
        )
        assert await turn(build_fake_anthropic(failing), PlatformSkillMemory()) == [], (
            "with no earlier read the skill is left out and the turn runs"
        )
        assert await turn(_client([])) == [], "a complete list without it leaves it out"
        assert await turn(_client([])) == [], "and keeps it out"
    warnings = [log for log in logs if log["event"] == "channel_skills.platform_skills_unavailable"]
    assert [log["missing"] for log in warnings] == [["m365"]], (
        "logged once per process, not per turn"
    )


async def test_platform_skills_fill_only_the_room_the_agents_own_skills_leave() -> None:
    """An agent one skill under the cap gets one Office skill on Teams rather than a failing session."""
    agent = ma_agent(
        name="default",
        tenant_id=uuid.uuid4(),
        metadata={MA_METADATA_KEY_MANAGED: "true"},
        skills=[
            {"type": "custom", "skill_id": f"skill_own_{i}", "version": "1"}
            for i in range(AGENT_SKILL_CAP - 1)
        ],
    )
    tenant_id = uuid.uuid4()
    with capture_logs() as logs:
        for _ in range(2):
            picked = await turn_platform_skills(
                _client([]),
                tenant_id=tenant_id,
                platform="teams",
                agent=agent,
                platform_skills=load_platform_skills(_DEFAULTS),
                now=_NOW,
            )
            assert [s.skill_id for s in picked.kept] == ["docx"], "the first ref fills the one slot"
            assert skill_room(agent, picked.kept) == 0, "no channel skill fits beside them"
    dropped = [log["dropped"] for log in logs if log["event"].endswith("platform_skills_over_cap")]
    assert dropped == [["pptx", "xlsx"]], "the dropped ones are named once"


async def test_a_refused_platform_skill_stays_out_until_its_deadline() -> None:
    """After the provider refuses a platform skill, new sessions leave it out for a while."""
    tenant_id = uuid.uuid4()
    memory = PlatformSkillMemory()
    assert memory.refuse(tenant_id, "docx", now=_NOW), "the first refusal is new"
    assert not memory.refuse(tenant_id, "docx", now=_NOW), "a second one is not logged again"

    async def turn(now: datetime, tenant: uuid.UUID = tenant_id) -> list[str]:
        picked = await turn_platform_skills(
            _client([]),
            tenant_id=tenant,
            platform="teams",
            agent=_default_agent(),
            platform_skills=load_platform_skills(_DEFAULTS),
            now=now,
            memory=memory,
        )
        return [s.skill_id for s in picked.kept]

    assert await turn(_NOW) == ["pptx", "xlsx"], "the refused skill is left out"
    assert await turn(_NOW, uuid.uuid4()) == ["docx", "pptx", "xlsx"], "another tenant keeps it"
    later = _NOW + PLATFORM_SKILL_RETRY_AFTER + timedelta(seconds=1)
    assert await turn(later) == ["docx", "pptx", "xlsx"], "past the deadline it is tried again"


async def test_a_teams_channel_counts_the_default_agents_office_skills_when_adding(
    db_session: AsyncSession,
) -> None:
    """On Teams the default agent's built-ins count toward the cap and keep their names.

    The default agent holds 11 skills, Slack adds 1 and Teams adds 5, so a Teams channel may
    add 4 fewer than a Slack one; a custom skill named like a built-in would clash with it.
    """
    tenant = await make_tenant(db_session)
    titles = {
        name: tenant_scoped_display_title(tenant_id=tenant.id, name=name)
        for name in ("report", "docx", "microsoft-365", "workflow-authoring")
    }
    client = _client([_skill(f"skill_{name}", title) for name, title in titles.items()])
    current = [_row(f"skill_{i}", f"s{i}") for i in range(AGENT_SKILL_CAP - 16)]

    async def choose(skill: str, platform: str) -> ChannelSkillChoice | str:
        return await _choose_channel_skill(
            db_session,
            client,
            tenant_id=tenant.id,
            skill=skill,
            agent=_default_agent(),
            current=current if skill == "report" else (),
            platform=platform,
            platform_skills=load_platform_skills(_DEFAULTS),
        )

    assert await choose("report", "teams") == "too_many", "one more is refused on Teams"
    assert not isinstance(await choose("report", "slack"), str), "Slack has room for it"
    assert await choose("docx", "teams") == "mount_clash", "docx is the built-in's name on Teams"
    assert not isinstance(await choose("docx", "slack"), str), "Slack has no docx built-in"


def test_a_channel_skill_named_like_a_built_in_is_left_out() -> None:
    """A built-in mounts under its id, so a channel's `docx` would clash with it."""
    agent = ma_agent(
        name="shared", skills=[{"type": "anthropic", "skill_id": "pdf", "version": "latest"}]
    )
    office = (BetaManagedAgentsAnthropicSkill(type="anthropic", skill_id="docx", version="latest"),)
    rows = [_row("skill_docx", "docx"), _row("skill_pdf", "pdf"), _row("skill_ok", "ok")]

    picked = applicable_skills(
        rows, agent=agent, agent_names=("shared",), bodies=None, platform_skills=office
    )

    assert [s.skill_id for s in picked] == ["skill_ok"], (
        "names of the agent's and the platform's built-ins are taken, even unread"
    )


def test_only_a_server_admin_may_set_a_channels_skills() -> None:
    policy = TenantAccessPolicy()
    admin = build_subject(is_admin=True, platform_user_id="U1")
    member = build_subject(is_admin=False, platform_user_id="U2")
    assert may_set_channel_skills(policy, admin, "C1")
    refused = may_set_channel_skills(policy, member, "C1")
    assert not refused and refused.reason == "admin_required"


def _custom(prefix: str, count: int) -> list[BetaManagedAgentsCustomSkill]:
    return [
        BetaManagedAgentsCustomSkill(type="custom", skill_id=f"{prefix}{i}", version="1")
        for i in range(count)
    ]


_NEW = BetaManagedAgentsCustomSkill(type="custom", skill_id="new", version="1")


def _held(own: int, platform: int, rows: int, shared: int = 0) -> list[tuple[MaSkill, str]]:
    """The agent's, the platform's and the channel's skills; `shared` channel rows repeat the
    agent's first skills, as a row for a skill the agent got later does."""
    return [
        *((s, "agent_skills") for s in _custom("own", own)),
        *((s, "platform_skills") for s in _custom("platform", platform)),
        *((s, "channel_skills") for s in [*_custom("own", shared), *_custom("row", rows)]),
    ]


def test_the_add_check_is_todays_without_dynamic_and_the_loaders_with_it() -> None:
    """Without Dynamic, a skill is refused exactly when held plus other channel skills plus it
    pass `AGENT_SKILL_CAP`, as `choose_channel_skill` once counted; with anything
    Dynamic and the loader reachable it is refused only past `LOADABLE_SKILL_CAP`.

    The agent's own skills stay at `AGENT_SKILL_CAP` everywhere (`skills/add.py`,
    `agent_editing.py`, `neutral_resources.py`, MCP `tools/skills.py`): they are stored on the
    provider's agent, which every backend must carry (`test_skill_cap_backends.py`)."""

    def today(held: list[tuple[MaSkill, str]]) -> str | None:
        held_ids = {s.skill_id for s, key in held if key != "channel_skills"}
        extra = {s.skill_id for s, key in held if key == "channel_skills"} - held_ids
        return "too_many" if len(held_ids) + len(extra) + 1 > AGENT_SKILL_CAP else None

    for own, platform, rows, shared in itertools.product(
        (0, 11, 30, 50, 55), (0, 1, 5), (0, 1, 3, 20, 60, 150), (0, 2)
    ):
        held = _held(own, platform, rows, shared)
        assert skill_refusal(held, _NEW, None) == today(held), (own, platform, rows, shared)

    dynamic = SessionIdentity({"channel_skills": DYNAMIC}, loads_skills=True).leaves
    assert skill_refusal(_held(49, 1, 0), _NEW, None) == "too_many", "attached: full at 50"
    assert skill_refusal(_held(49, 1, 5), _NEW, dynamic) is None, "left to the loader: no slot"
    assert skill_refusal(_held(50, 0, LOADABLE_SKILL_CAP - 1), _NEW, dynamic) is None
    assert skill_refusal(_held(50, 0, LOADABLE_SKILL_CAP), _NEW, dynamic) == "too_many_loadable"
    off = SessionIdentity({"channel_skills": "off"}, loads_skills=True).leaves
    assert skill_refusal(_held(0, 0, AGENT_SKILL_CAP), _NEW, off) == "too_many", "Off attaches"
    agent_dynamic = SessionIdentity({"agent_skills": DYNAMIC}, loads_skills=True).leaves
    assert skill_refusal(_held(50, 0, 0), _NEW, agent_dynamic) is None, "the agent's own free slots"
    assert "50" in REFUSALS["too_many"] and "200" in REFUSALS["too_many_loadable"]


async def test_a_channel_with_dynamic_skills_takes_more_than_fifty_when_the_agent_can_load(
    db_session: AsyncSession,
) -> None:
    """The check reads the channel's own feature value and the agent's loader, as a conversation
    there is built with them."""
    tenant = await make_tenant(db_session)
    title = tenant_scoped_display_title(tenant_id=tenant.id, name="pdf-tools")
    client = _client([_skill("skill_lib", title)])
    loads = ma_agent(
        name="shared",
        mcp_servers=[{"type": "url", "name": "daimon-mcp", "url": "https://mcp.example/mcp"}],
    )
    rows = [_row(f"skill_{i}", f"s{i}") for i in range(LOADABLE_SKILL_CAP - 1)]

    async def choose(
        agent: BetaManagedAgentsAgent, count: int, settings: Settings = _SERVED
    ) -> ChannelSkillChoice | str:
        return await _choose_channel_skill(
            db_session,
            client,
            tenant_id=tenant.id,
            skill="pdf-tools",
            agent=agent,
            current=rows[:count],
            platform_skills={},
            settings=settings,
        )

    assert await choose(loads, 60) == "too_many", "On: the same 50 as ever"
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("channel", channel_id="C1"),
        key="channel_skills",
        value=DYNAMIC,
        set_by=None,
        surface="chat",
    )
    assert not isinstance(await choose(loads, 60), str), "Dynamic and loadable: past 50"
    assert not isinstance(await choose(loads, LOADABLE_SKILL_CAP - 1), str), "the 200th"
    full = [*rows, _row("skill_last", "last")]
    refused = await _choose_channel_skill(
        db_session,
        client,
        tenant_id=tenant.id,
        skill="pdf-tools",
        agent=loads,
        current=full,
        platform_skills={},
        settings=_SERVED,
    )
    assert refused == "too_many_loadable", "the 201st"
    assert await choose(ma_agent(name="shared"), 60) == "too_many", "no loader: attached as On"
    assert await choose(loads, 60, bare_settings()) == "too_many", (
        "a deployment that does not serve Daimon's tools: attached as On, as its conversations"
    )
    isolated = loads.model_copy(update={"metadata": {MA_METADATA_KEY_ISOLATED: "true"}})
    assert await choose(isolated, 60) == "too_many", "an agent without Daimon's tools: as On"
    for backend in PROVIDERS:
        if backend == "anthropic":
            continue
        place = channel_ref(tenant.id, "slack", "C1")
        selected = _selection(backend)
        await set_channel_backend(
            db_session,
            place,
            BackendConfig(backend=backend, profile=selected.profile, model=selected.model),
        )
        pinned = await choose(loads, 60)
        if backend == "selfhosted":
            assert not isinstance(pinned, str), "it opens every skill only when needed"
        else:
            assert pinned == "too_many", f"{backend}: a pinned deployment, as On"
        await clear_channel_backend(db_session, place)
        assert not isinstance(await choose(loads, 60), str), "a cleared pin runs on Claude again"


def _selection(backend: Provider) -> ResolvedBackend:
    """`backend`'s default selection; an open backend (self-hosted) names a model."""
    return backend_selection(backend, "gateway/m" if open_models(backend) else None)


async def _switch(
    session: AsyncSession, monkeypatch: pytest.MonkeyPatch, tenant_id: uuid.UUID, backend: str
) -> None:
    """The agent `shared` switched to `backend`'s default, served by the deployment's key."""
    selected = _selection(cast("Provider", backend))
    await agent_backends.put_revision(
        session,
        tenant_id=tenant_id,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=ma_agent(name="shared").id),
        local=1,
        backend=cast("Provider", backend),
        model=selected.model,
        profile=selected.profile,
        digest=backend,
        previous_local=None,
        agent_name="shared",
        preview_digest=backend,
    )
    if backend in DEFAULT_KEY_ENV:
        monkeypatch.setenv(DEFAULT_KEY_ENV[backend], "key")
    monkeypatch.delenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", raising=False)


def _template_without_tools(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, tenant_id: uuid.UUID
) -> None:
    """An operator's runtime file whose agent templates leave out Daimon's tools."""
    rows = capture_template_rows(str(tenant_id), openai_project=None)
    bare = [{k: v for k, v in row.items() if k != "template_capabilities"} for row in rows]
    (tmp_path / "runtime.json").write_text(json.dumps(bare))
    monkeypatch.setenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", str(tmp_path / "runtime.json"))


@pytest.mark.parametrize("backend", ["gemini", "openai", "selfhosted"])
async def test_an_agent_switched_off_claude_takes_up_to_200_on_its_own_template(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, backend: str
) -> None:
    """An agent on Gemini or OpenAI's default template leaves a channel's Dynamic skills to
    the loader, as on Claude; a template without Daimon's tools, channel skills On and a pinned
    deployment attach them, at 50. A self-hosted one takes 200 whatever the setting."""
    tenant = await make_tenant(db_session)
    title = tenant_scoped_display_title(tenant_id=tenant.id, name="pdf-tools")
    client = _client([_skill("skill_lib", title)])
    loads = ma_agent(
        name="shared",
        mcp_servers=[{"type": "url", "name": "daimon-mcp", "url": "https://mcp.example/mcp"}],
    )
    rows = [_row(f"skill_{i}", f"s{i}") for i in range(LOADABLE_SKILL_CAP)]
    await _switch(db_session, monkeypatch, tenant.id, backend)

    async def choose(count: int) -> ChannelSkillChoice | str:
        return await _choose_channel_skill(
            db_session,
            client,
            tenant_id=tenant.id,
            skill="pdf-tools",
            agent=loads,
            current=rows[:count],
            platform_skills={},
            settings=_SERVED,
        )

    async def channel_skills(value: str) -> None:
        await set_feature_value(
            db_session,
            tenant_id=tenant.id,
            target=FeatureTarget("channel", channel_id="C1"),
            key="channel_skills",
            value=value,
            set_by=None,
            surface="chat",
        )

    if backend != "selfhosted":
        assert await choose(60) == "too_many", "nothing at Dynamic: the same 50 as ever"
        await channel_skills(DYNAMIC)
    assert not isinstance(await choose(60), str), f"{backend}: past 50"
    assert not isinstance(await choose(LOADABLE_SKILL_CAP - 1), str), "the 200th"
    assert await choose(LOADABLE_SKILL_CAP) == "too_many_loadable", "the 201st"
    if backend == "selfhosted":
        return
    monkeypatch.delenv(DEFAULT_KEY_ENV[backend])
    assert not isinstance(await choose(60), str), (
        "a process without the key decides as the turn's host, which has it"
    )
    _template_without_tools(monkeypatch, tmp_path, tenant.id)
    assert await choose(60) == "too_many", "a template without Daimon's tools: On"
    monkeypatch.delenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE")
    place = channel_ref(tenant.id, "slack", "C1")
    selected = _selection(cast("Provider", backend))
    pin = BackendConfig(backend=selected.backend, profile=selected.profile, model=selected.model)
    await set_channel_backend(db_session, place, pin)
    assert await choose(60) == "too_many", "the channel's own deployment: On"
    await clear_channel_backend(db_session, place)
    await channel_skills("on")
    assert await choose(60) == "too_many", "channel skills On"


@pytest.mark.parametrize("backend", ["gemini", "openai"])
async def test_a_backend_set_under_the_agents_name_alone_runs_and_adds_as_claude(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, backend: str
) -> None:
    """A turn reads an agent's backend by its id (`resolve_turn_backend`); a setting found
    only under its name runs the conversation on Claude, so the add takes Claude's rule."""
    tenant = await make_tenant(db_session)
    title = tenant_scoped_display_title(tenant_id=tenant.id, name="pdf-tools")
    client = _client([_skill("skill_lib", title)])
    loads = ma_agent(
        name="shared",
        mcp_servers=[{"type": "url", "name": "daimon-mcp", "url": "https://mcp.example/mcp"}],
    )
    selected = _selection(cast("Provider", backend))
    await agent_backends.put_revision(
        db_session,
        tenant_id=tenant.id,
        agent_id=uuid.uuid4(),
        local=1,
        backend=cast("Provider", backend),
        model=selected.model,
        profile=selected.profile,
        digest=backend,
        previous_local=None,
        agent_name="shared",
        preview_digest=backend,
    )
    monkeypatch.setenv(DEFAULT_KEY_ENV[backend], "key")
    monkeypatch.delenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", raising=False)
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("channel", channel_id="C1"),
        key="channel_skills",
        value=DYNAMIC,
        set_by=None,
        surface="chat",
    )
    chosen = await _choose_channel_skill(
        db_session,
        client,
        tenant_id=tenant.id,
        skill="pdf-tools",
        agent=loads,
        current=[_row(f"skill_{i}", f"s{i}") for i in range(60)],
        platform_skills={},
        settings=_SERVED,
    )
    assert not isinstance(chosen, str), f"{backend} by name only: Claude's loader, past 50"


def _pinned_to_agent(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    tenant_id: uuid.UUID,
    agent: BetaManagedAgentsAgent,
) -> None:
    """An operator's runtime file holding only rows pinned to `agent`'s own native copy."""
    rows = capture_template_rows(str(tenant_id), openai_project=None)
    drop = {"template_capabilities", "root_materialization"}
    pinned = [
        {
            **{k: v for k, v in row.items() if k not in drop},
            "source_agent_id": str(derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id)),
            "source_agent_version": agent.version,
        }
        for row in rows
    ]
    (tmp_path / "runtime.json").write_text(json.dumps(pinned))
    monkeypatch.setenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", str(tmp_path / "runtime.json"))


@pytest.mark.parametrize("key", ["channel_skills", "agent_skills", "platform_skills"])
async def test_the_add_and_the_turns_split_agree_on_every_hosted_backend(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, key: str
) -> None:
    """For one place, `channel_skill_leaves` leaves skills to the loader exactly where the
    turn's split (`session_channel_skills`) does for a person's own conversation there, on
    each hosted backend (`hosted_profiles`): its own template, one without Daimon's tools,
    an operator's row pinned to the agent, and the channel's pin or own deployment; with the
    channel's, the agent's own or the platform's skills at Dynamic."""
    from daimon.core.turn.runtimes import hosted_backend
    from daimon.core.turn.session_skills import session_channel_skills

    agent = ma_agent(
        name="shared",
        mcp_servers=[{"type": "url", "name": "daimon-mcp", "url": "https://mcp.example/mcp"}],
        skills=[{"type": "custom", "skill_id": "skill_own", "version": "1"}],
    )

    @asynccontextmanager
    async def same() -> AsyncIterator[AsyncSession]:
        yield db_session

    for profile in hosted_profiles():
        backend = get_profile(profile).provider
        if backend == "selfhosted":
            continue  # its reply carries every skill (`switched_skills`): nothing to split
        tenant = await make_tenant(db_session)
        await _switch(db_session, monkeypatch, tenant.id, backend)
        await set_feature_value(
            db_session,
            tenant_id=tenant.id,
            target=FeatureTarget("channel", channel_id="C1"),
            key=key,
            value=DYNAMIC,
            set_by=None,
            surface="chat",
        )
        features = await resolve_features(
            cast("Sessions", same),
            _SERVED,
            FeaturePlace.of(tenant.id, "slack", "C1", agent_id=agent.id, backend=backend),
            keys=IDENTITY_RESOLVE_KEYS,
        )
        place = channel_ref(tenant.id, "slack", "C1")
        selected = _selection(backend)

        async def agree(
            case: str,
            revision: ConfigRevision,
            origin: str,
            tenant: TenantRow = tenant,
            features: FeatureSnapshot = features,
            profile: str = profile,
            loads: bool | None = None,
        ) -> None:
            add = await channel_skill_leaves(
                db_session,
                _SERVED,
                tenant_id=tenant.id,
                platform="slack",
                channel_id="C1",
                agent=agent,
            )
            admission = SimpleNamespace(
                identity=SessionIdentity.of(features),
                recorded_identity=None,
                shared_owner=None,
                account_id=uuid.uuid4(),
                agent=agent,
                toolset=agent_toolset(features, agent),
                daimon_rule_tools=frozenset[str](),
                backend_revision=revision,
                backend_revision_origin=origin,
                channel_skills=(_NEW,),
                skills_left_out=(),
                platform_skill_ids=frozenset({_NEW.skill_id} if key == "platform_skills" else ()),
            )
            request = SimpleNamespace(
                admission=admission,
                deps=SimpleNamespace(mcp=_SERVED.mcp, openai_project=None),
                scope=SimpleNamespace(tenant_id=str(tenant.id), account_id="account"),
                tenant_id=tenant.id,
                openai_environment_id="env_1",
                reuse_existing=True,
                transfer=None,
            )
            turn = bool(session_channel_skills(cast(Any, request)).loadable)
            assert (add is not None) == turn, f"{profile}, {case}: add {add}, turn {turn}"
            assert loads in (None, turn), f"{profile}, {case}: the loader takes it {turn}"

        own = ConfigRevision.create(place, 1, selected)
        # Every skill feature reaches the loader on an own template, where the backend has one.
        reaches = cast(Any, hosted_backend(profile)).reaches_loader
        await agree("its own template", own, "agent", loads=reaches)
        _template_without_tools(monkeypatch, tmp_path, tenant.id)
        await agree("a template without Daimon's tools", own, "agent")
        _pinned_to_agent(monkeypatch, tmp_path, tenant.id, agent)
        await agree("an operator's row pinned to the agent", own, "agent")
        monkeypatch.delenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE")
        pin = BackendConfig(backend=backend, profile=selected.profile, model=selected.model)
        pinned = await set_channel_backend(db_session, place, pin)
        await agree("the channel's pin", pinned, "channel")


async def test_the_add_check_leaves_skills_to_the_loader_when_anything_is_dynamic(
    db_session: AsyncSession,
) -> None:
    """`channel_skill_leaves` is None with nothing Dynamic (today's check) and the loader's rule
    once any value is, `agent_skills` included: it frees the slots a channel's On skills use."""
    tenant = await make_tenant(db_session)
    loads = ma_agent(
        name="shared",
        mcp_servers=[{"type": "url", "name": "daimon-mcp", "url": "https://mcp.example/mcp"}],
    )

    async def leaves() -> object:
        return await channel_skill_leaves(
            db_session,
            _SERVED,
            tenant_id=tenant.id,
            platform="slack",
            channel_id="C1",
            agent=loads,
        )

    assert await leaves() is None, "nothing at Dynamic"
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("channel", channel_id="C1"),
        key="agent_skills",
        value=DYNAMIC,
        set_by=None,
        surface="chat",
    )
    assert await leaves() is not None, "agent_skills Dynamic"
