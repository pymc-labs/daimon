"""The channel directory: every table that names a channel, one row each."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from daimon.core import channel_directory
from daimon.core._models import SharedChannel
from daimon.core.access_policy import AgentRule, ChannelRule, TenantAccessPolicy
from daimon.core.channel_directory import (
    WEB_ROW_ID,
    PathNode,
    Sourced,
    channel_path,
    load_channel_directory,
    load_channel_row,
)
from daimon.core.platform_names import ChannelSighting
from daimon.core.scope import ChannelScopeRef, DeploymentDefault
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.channel_budgets import set_channel_budget
from daimon.core.stores.domain import ChannelNameRow, FeatureTarget, TenantRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.platform_names import upsert_channel_names
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.teams_installations import record_teams_installation
from daimon.core.stores.tenant_ledger import insert_entry
from daimon.testing.factories import make_tenant, make_usage_event
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

DEFAULT = DeploymentDefault(agent_name="daimon")
NOW = datetime(2026, 5, 20, 12, tzinfo=UTC)
MARKUP = Decimal(2)


def test_space_source_is_named_in_the_channel_directory() -> None:
    assert Sourced.of(("space-agent", "space")) == Sourced("space-agent", "space")


async def _spend(
    session: AsyncSession, tenant_id: uuid.UUID, channel_id: str, usd: str, at: datetime
) -> None:
    await insert_entry(
        session,
        tenant_id=tenant_id,
        delta_usd=-Decimal(usd),
        reason="turn_debit",
        idempotency_key=f"t:{uuid.uuid4()}",
        channel_id=channel_id,
        occurred_at=at,
    )


async def _usage(
    session: AsyncSession, tenant: TenantRow, channel_id: str, raw_usd: str, at: datetime
) -> None:
    """A usage row costing `raw_usd` before markup (opus input is $5 per million tokens)."""
    sid = f"sess_{uuid.uuid4()}"
    await make_usage_event(
        session,
        tenant=tenant,
        managed_session_id=sid,
        model="claude-opus-4-7",
        input_tokens=int(Decimal(raw_usd) * 200_000),
        output_tokens=0,
        channel_id=channel_id,
    )
    await session.execute(
        text("update usage_events set occurred_at = :at where managed_session_id = :s"),
        {"at": at, "s": sid},
    )


async def test_the_directory_unions_every_channel_source(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant = await make_tenant(db_session)
    await set_fields(
        db_session,
        scope=ChannelScopeRef(tenant_id=tenant.id, channel_id="c1"),
        tenant_id=tenant.id,
        agent_name="local",
        mode="agent",
    )
    await set_channel_budget(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        channel_id="c2",
        limit_usd=Decimal("10"),
        window="monthly",
        starts_at=None,
        ends_at=None,
        set_by_account_id=None,
    )
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(
            channel_rules={
                "c3": ChannelRule(readers="inside"),
                "C9:1700000000.000100": ChannelRule(readers="inside"),
            },
            agent_rules={"homebody": AgentRule(runs_in=("c4", "web"))},
        ),
    )
    db_session.add(
        SharedChannel(tenant_id=tenant.id, platform="discord", channel_id="c5", source="platform")
    )
    await upsert_channel_names(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        names={"c6": ChannelSighting("general", kind="text", parent_id="k1", parent_name="Team")},
    )
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("channel", channel_id="c7"),
        key="participation",
        value="on",
        set_by=None,
        surface="web",
    )
    await _spend(db_session, tenant.id, "c2", "1.5", NOW - timedelta(days=2))
    await _usage(db_session, tenant, "c2", "0.75", NOW - timedelta(days=2))
    await _usage(db_session, tenant, "c8", "1", NOW - timedelta(days=25))
    await _usage(db_session, tenant, "old", "3", NOW - timedelta(days=60))
    await _usage(db_session, tenant, "web:person-1", "0.125", NOW - timedelta(hours=1))
    await _usage(db_session, tenant, "web:person-2", "0.25", NOW - timedelta(days=1))
    await set_fields(
        db_session,
        scope=ChannelScopeRef(tenant_id=tenant.id, channel_id="dm1"),
        tenant_id=tenant.id,
        agent_name="local",
        mode="agent",
    )
    await db_session.commit()

    async def dms(*_: object, **__: object) -> set[str]:
        return {"dm1"}

    monkeypatch.setattr(channel_directory, "list_dm_channel_ids", dms)
    directory = await load_channel_directory(
        db_session, tenant_id=tenant.id, default=DEFAULT, now=NOW, markup=MARKUP
    )
    rows = {row.channel_id: row for row in directory.rows}

    assert directory.rows[0].channel_id == WEB_ROW_ID, "web chat is one row, first"
    assert set(rows) == {WEB_ROW_ID, "c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8"}, (
        "every source lists its channel; DMs, threads, old spend and web places do not"
    )
    assert rows["c1"].agent == Sourced("local", "channel")
    assert rows["c2"].agent == Sourced("daimon", "deployment"), "the cascade's source is named"
    assert rows["c3"].tags == ("kept_inside",) and rows["c5"].tags == ("shared",)
    assert rows["c4"].kept_agents == ("homebody",)
    name = rows["c6"].name
    assert name is not None and (name.name, name.parent_name) == ("general", "Team")
    budget = rows["c2"].budget
    assert budget is not None and budget.spent_usd == Decimal("1.5"), (
        "a budget counts ledger debits, as the gate does"
    )
    assert rows["c2"].spend.recent_usd == Decimal("1.5"), "spend is usage priced with markup"
    assert rows["c8"].spend.recent_usd == Decimal("2") and rows["c8"].spend.month_usd == 0, (
        "25 days ago is last month but inside the last 30 days"
    )
    web = rows[WEB_ROW_ID].spend
    assert (web.month_usd, web.last_active_at) == (Decimal("0.75"), NOW - timedelta(hours=1)), (
        "every person's web chat adds up in the one row"
    )

    one = await load_channel_row(
        db_session, tenant_id=tenant.id, channel_id="c99", default=DEFAULT, now=NOW, markup=MARKUP
    )
    assert one is not None and one.agent == Sourced("daimon", "deployment"), (
        "an unlisted channel still reads"
    )
    assert (
        await load_channel_row(
            db_session,
            tenant_id=tenant.id,
            channel_id="dm1",
            default=DEFAULT,
            now=NOW,
            markup=MARKUP,
        )
        is None
    ), "a DM's channel is not a channel"


def _teams_name(channel_id: str, **parent: str) -> ChannelNameRow:
    return ChannelNameRow.model_validate(
        {
            "channel_id": channel_id,
            "platform": "teams",
            "name": "Research",
            "status": "named",
            **parent,
        }
    )


def test_a_teams_team_node_takes_the_installed_name_when_the_channel_stored_none() -> None:
    """Message activities carry the team id but not its name."""
    row = _teams_name("19:r", parent_id="19:team")

    path = channel_path("teams", "19:r", row, {"19:r": row}, {"19:team": "Platform"})

    assert path == (PathNode("19:team", "Platform", "team"),), "named by the installation"
    stored = _teams_name("19:r", parent_id="19:team", parent_name="Stored")
    assert channel_path("teams", "19:r", stored, {}, {"19:team": "Platform"}) == (
        PathNode("19:team", "Stored", "team"),
    ), "a stored team name wins"


def test_teams_general_sits_under_the_installed_team_it_is_the_id_of() -> None:
    """General's id is its team's; a row with no stored parent is still placed."""
    general = _teams_name("19:team")

    path = channel_path("teams", "19:team", general, {"19:team": general}, {"19:team": "Platform"})

    assert path == (PathNode("19:team", "Platform", "team"),)
    assert channel_path("teams", "19:other", None, {}, {"19:team": "Platform"}) == (), (
        "a channel of no known team has no path"
    )
    reply = "19:team;messageid=7"
    assert channel_path("teams", reply, None, {"19:team": general}, {"19:team": "Platform"}) == (
        PathNode("19:team", "Platform", "team"),
        PathNode("19:team", "Research", "channel"),
    ), "a reply thread in General sits under General under its team"


def test_a_teams_reply_thread_takes_the_team_name_its_channel_stored() -> None:
    channel = _teams_name("19:r", parent_id="19:team", parent_name="Stored")

    path = channel_path("teams", "19:r;messageid=7", None, {"19:r": channel}, {"19:team": "Other"})

    assert path == (PathNode("19:team", "Stored", "team"), PathNode("19:r", "Research", "channel"))


async def test_a_teams_row_is_placed_under_its_installed_team(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="teams")
    await record_teams_installation(
        db_session, tenant_id=tenant.id, team_id="19:team", group_id="g-1", name="Platform"
    )
    await upsert_channel_names(
        db_session,
        tenant_id=tenant.id,
        platform="teams",
        names={"19:team": "General", "19:r": ChannelSighting("Research", parent_id="19:team")},
    )
    await db_session.commit()

    paths = {
        cid: (
            await load_channel_row(
                db_session,
                tenant_id=tenant.id,
                channel_id=cid,
                default=DEFAULT,
                now=NOW,
                markup=MARKUP,
            )
        )
        for cid in ("19:team", "19:r")
    }

    for cid, row in paths.items():
        assert row is not None and row.path == (PathNode("19:team", "Platform", "team"),), cid
