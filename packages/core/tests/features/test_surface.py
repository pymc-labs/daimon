"""The words, choices and schema every surface draws a feature from."""

from __future__ import annotations

import uuid

import pytest
from daimon.core.features.registry import DEFAULT, DYNAMIC, FEATURES, TIERS
from daimon.core.features.resolver import ResolvedFeature
from daimon.core.features.service import (
    FeatureChange,
    FeatureView,
    TierSetting,
    tier_word,
    where,
)
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.features.surface import (
    CATEGORIES,
    Choice,
    agent_listed,
    ask_to_turn_on,
    change_note,
    choice,
    feature_schema,
    parse_choice,
    source_text,
    tier_options,
    view_json,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

TENANT = uuid.UUID(int=1)


def test_every_registered_key_is_in_the_schema() -> None:
    schema = feature_schema()
    assert [f["key"] for f in schema] == list(FEATURES)
    for row in schema:
        spec = FEATURES[row["key"]]
        assert row["values"][0]["value"] == next(iter(spec.values))
        assert row["category"] in CATEGORIES and row["tiers"] == list(spec.tiers)


def test_choices_round_trip_for_every_key_tier_and_value() -> None:
    """Every chat tier's choice parses back; a chat card is never at a routine."""
    for spec in FEATURES.values():
        for tier in spec.tiers:
            if tier == "routine":
                raw = choice(spec.key, tier, spec.default)
                assert parse_choice(raw) is None, f"{raw} is not a chat choice"
                continue
            if tier == "deployment":
                continue
            for value in (*spec.values, DEFAULT):
                for locked in (False, True):
                    agent = "a1" if tier == "agent" else None
                    raw = choice(spec.key, tier, value, locked=locked, agent=agent)
                    assert parse_choice(raw) == Choice(spec.key, tier, value, locked, agent)


@pytest.mark.parametrize(
    "raw",
    [
        "approvals:thread:maybe",
        "colour:server:on",
        "a:b",
        "approvals:server:off:x",
        "approvals:deployment:on",
        "approvals:thread:on@a1",
        "approvals:agent:on@",
        None,
        3,
    ],
)
def test_a_forged_choice_names_nothing(raw: object) -> None:
    assert parse_choice(raw) is None


def test_tier_options_leave_out_what_is_already_set() -> None:
    spec = FEATURES["participation"]
    own = TierSetting("channel", "on")
    offered = tier_options(spec, "channel", own, can_lock=True)
    assert choice("participation", "channel", "on") not in [c for c, _ in offered]
    assert choice("participation", "channel", DEFAULT) in [c for c, _ in offered]
    assert any(c.endswith(":lock") for c, _ in offered)
    assert not any(
        c.endswith(":lock") for c, _ in tier_options(spec, "channel", own, can_lock=False)
    )


def test_a_builtin_tool_at_the_agent_tier_is_off_or_default_never_locked() -> None:
    spec = FEATURES["tool.bash"]
    offered = tier_options(spec, "agent", TierSetting("agent", "on"), can_lock=True, agent="a1")
    assert [c for c, _ in offered] == [
        choice("tool.bash", "agent", value, agent="a1") for value in ("off", DEFAULT)
    ]


def test_native_authority_keys_are_never_lockable() -> None:
    spec = FEATURES["approvals"]
    assert spec.authority.native
    offered = tier_options(spec, "channel", TierSetting("channel", "on"), can_lock=True)
    assert not any(c.endswith(":lock") for c, _ in offered)


def test_words_follow_the_platform() -> None:
    assert tier_word("workspace", "discord") == "server"
    assert tier_word("workspace", "slack") == "workspace"
    assert where("channel", "discord") == "this channel" and where("agent", None) == "the agent"
    assert set(TIERS) >= {"thread", "channel", "workspace", "agent", "deployment"}


def test_source_text_says_where_the_value_comes_from() -> None:
    spec = FEATURES["cost_footer"]
    on, off = next(iter(spec.values)), list(spec.values)[1]
    default = ResolvedFeature(spec.key, on, "default", False, None)
    assert source_text(spec, default, "discord").endswith("the default")
    locked = ResolvedFeature(spec.key, off, "workspace", True, None)
    assert source_text(spec, locked, "discord").endswith("locked by the server")
    gone = ResolvedFeature(spec.key, on, "default", False, "platform")
    assert source_text(spec, gone, "discord") == "Not available here"


def test_dynamic_run_as_on_says_why_on_every_surface() -> None:
    """A backend that cannot load skills runs Dynamic as On: the summary, the reply to a
    change and the web's document all say so; any other feature's document is unchanged."""
    spec = FEATURES["channel_skills"]
    resolved = ResolvedFeature(spec.key, "on", "channel", fallback="backend")
    summary = source_text(spec, resolved, "discord")
    assert summary == (
        "Dynamic, set for this channel; runs as On, since this agent's model provider can't "
        "load skills on demand"
    ), summary
    view = FeatureView(spec, (TierSetting("channel", DYNAMIC),), resolved)
    doc = view_json(view, "discord")
    assert (doc["value"], doc["fallback"], doc["summary"]) == ("on", "backend", summary), doc
    change = FeatureChange(spec.key, "channel", TierSetting("channel"), view.tiers[0], view)
    assert change_note(change, "discord").endswith(f"In effect: {summary}."), "the reply too"
    plain = FeatureView(spec, (), ResolvedFeature(spec.key, "on", "default"))
    assert "fallback" not in view_json(plain, "discord"), "absent when Dynamic holds"


@pytest.mark.parametrize("web", ["on", "off"])
def test_an_agent_listing_leaves_out_the_web_rows_while_web_awareness_is_off(web: str) -> None:
    """Off at the place: the agent's settings list names neither the feature nor the web app."""
    keys = ("web_awareness", "web.chat", "approvals")
    views = [
        FeatureView(
            FEATURES[key],
            (),
            ResolvedFeature(key, web if key == "web_awareness" else "on", "agent"),
        )
        for key in keys
    ]
    shown = [view.spec.key for view in agent_listed(views, None, FeaturePlace(TENANT, "slack"))]
    assert shown == (list(keys) if web == "on" else ["approvals"]), "only the web rows go"


_SERVER_ADMIN_ASK = "Ask a server admin to turn it on."


@pytest.mark.parametrize("key", sorted(FEATURES))
def test_a_turned_off_feature_names_who_can_turn_it_on(key: str) -> None:
    """One rule for every feature: only a server admin changes one that leaves agent owners
    and delegated admins out, so its refusal names a server admin and no one else."""
    authority = FEATURES[key].authority
    server_only = authority.action is None and not authority.agent_owner
    expected = _SERVER_ADMIN_ASK if server_only else "Ask an admin or an owner to turn it on."
    assert ask_to_turn_on(FEATURES[key]) == expected


def test_both_kinds_of_feature_are_in_the_registry() -> None:
    assert ask_to_turn_on(FEATURES["compute"]) == _SERVER_ADMIN_ASK
    assert ask_to_turn_on(FEATURES["long_jobs"]) == _SERVER_ADMIN_ASK
    assert ask_to_turn_on(FEATURES["routines"]) == "Ask an admin or an owner to turn it on."


def test_only_the_one_helper_words_who_to_ask_for_a_turned_off_feature() -> None:
    """A second copy of the sentence would drift from the feature's authority."""
    from pathlib import Path

    root = Path(__file__).resolve().parents[4]
    sources = [
        *(root / "packages/core/daimon").rglob("*.py"),
        *(root / "packages/adapters").glob("*/daimon/**/*.py"),
    ]
    assert len(sources) > 100, "the product sources moved; point this test at them"
    copies = [
        path.relative_to(root).as_posix()
        for path in sources
        if "to turn it on." in path.read_text() and path.name != "surface.py"
    ]
    assert copies == []


async def test_a_path_with_no_admission_reads_the_places_off_tools_and_a_held_caller_none(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The unattended paths read the place themselves: what the workspace turned off is said
    to be off; a held or foreign caller is told nothing of the workspace's settings."""
    from daimon.core.features.snapshot import CACHE
    from daimon.core.features.surface import place_off_tool_refusals
    from daimon.core.stores.feature_values import FeatureTarget, set_feature_value
    from daimon.testing.factories import make_tenant

    tenant = await make_tenant(db_session)
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("workspace"),
        key="report_publish",
        value="off",
        locked=False,
        set_by=None,
        surface="web",
    )
    await db_session.commit()
    CACHE.clear()
    place = FeaturePlace(tenant.id, "slack")

    words = await place_off_tool_refusals(db_session_factory, None, place)

    assert "is turned off here" in words["publish_report"]
    assert await place_off_tool_refusals(db_session_factory, None, place, held=True) == {}
