"""A round lists every installed team's channels and files each under its team."""

from __future__ import annotations

import asyncio
import re

import httpx
import pytest
from daimon.adapters.teams.channel_listing import list_all_once
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.domain import TenantRow
from daimon.core.stores.platform_names import (
    ChannelSighting,
    get_channel_row,
    list_channel_names,
    upsert_channel_names,
)
from daimon.core.stores.teams_installations import record_teams_installation
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import (
    CHANNEL_ID,
    ENTRA_TENANT_ID,
    TeamsApiFake,
    build_teams_runtime,
    make_channel_activity,
    patched_turns,
    post_activity,
    running_service,
    settle,
)


async def _tenant_with_teams(db_session: AsyncSession, teams: dict[str, str]) -> TenantRow:
    tenant = await make_tenant(db_session, platform="teams", workspace_id="entra-1")
    for team_id, name in teams.items():
        await record_teams_installation(
            db_session, tenant_id=tenant.id, team_id=team_id, group_id=f"g-{team_id}", name=name
        )
    await db_session.commit()
    return tenant


async def test_listed_channels_are_stored_under_their_team(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await _tenant_with_teams(db_session, {"t1": "Research"})

    async def team_listing(team_id: str) -> dict[str, ChannelSighting]:
        return {
            team_id: ChannelSighting("General", kind="standard"),
            "c1": ChannelSighting("Plans", kind="shared"),
        }

    stored = await list_all_once(db_session_factory, team_listing, team_gap_s=0)
    rows = await list_channel_names(db_session, tenant_id=tenant.id, platform="teams")
    assert stored == 2, "both channels are counted"
    assert sorted((r.channel_id, r.name, r.kind, r.parent_id, r.parent_name) for r in rows) == [
        ("c1", "Plans", "shared", "t1", "Research"),
        ("t1", "General", "standard", "t1", "Research"),
    ], "General and the other channel sit under the team, each with its kind"


async def test_a_team_that_fails_is_skipped_and_the_others_are_stored(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await _tenant_with_teams(db_session, {"t1": "Broken", "t2": "Working"})

    async def team_listing(team_id: str) -> dict[str, ChannelSighting]:
        if team_id == "t1":
            raise httpx.ConnectError("unreachable")
        return {"c2": ChannelSighting("Plans", kind="standard")}

    stored = await list_all_once(db_session_factory, team_listing, team_gap_s=0)
    rows = await list_channel_names(db_session, tenant_id=tenant.id, platform="teams")
    assert stored == 1, "only the working team is stored"
    assert [(r.channel_id, r.parent_id) for r in rows] == [("c2", "t2")], "the failure is skipped"


async def test_a_team_that_hangs_is_skipped_and_the_round_finishes(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await _tenant_with_teams(db_session, {"t1": "Stalled", "t2": "Working"})
    never = asyncio.Event()

    async def team_listing(team_id: str) -> dict[str, ChannelSighting]:
        if team_id == "t1":
            await never.wait()
        return {"c2": ChannelSighting("Plans", kind="standard")}

    stored = await asyncio.wait_for(
        list_all_once(db_session_factory, team_listing, team_gap_s=0, team_timeout_s=0.05),
        timeout=5,
    )
    rows = await list_channel_names(db_session, tenant_id=tenant.id, platform="teams")
    assert stored == 1, "only the team that answered is stored"
    assert [(r.channel_id, r.parent_id) for r in rows] == [("c2", "t2")], "the stall is skipped"


async def test_nothing_is_listed_without_installed_teams(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _tenant_with_teams(db_session, {})
    calls: list[str] = []

    async def team_listing(team_id: str) -> dict[str, ChannelSighting]:
        calls.append(team_id)
        return {}

    assert await list_all_once(db_session_factory, team_listing, team_gap_s=0) == 0
    assert calls == [], "no team, no listing call"


async def test_a_message_sighting_without_a_team_keeps_the_listed_team(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await _tenant_with_teams(db_session, {"t1": "Research"})

    async def team_listing(team_id: str) -> dict[str, ChannelSighting]:
        return {team_id: ChannelSighting("General", kind="standard")}

    await list_all_once(db_session_factory, team_listing, team_gap_s=0)
    async with db_session_factory.begin() as session:
        await upsert_channel_names(
            session,
            tenant_id=tenant.id,
            platform="teams",
            names={"t1": ChannelSighting("General", kind="standard")},
        )
    rows = await list_channel_names(db_session, tenant_id=tenant.id, platform="teams")
    assert [(r.kind, r.parent_id, r.parent_name) for r in rows] == [
        ("standard", "t1", "Research")
    ], "a sighting with a name but no parent leaves the parent alone"


@pytest.mark.usefixtures("entra_env", "stub_bot_token")
@pytest.mark.parametrize("kind", ["standard", "shared", None])
async def test_a_message_in_a_channel_no_round_listed_says_what_kind_it_is(
    db_session: AsyncSession,
    service_session_factory: async_sessionmaker[AsyncSession],
    teams_api_fake: TeamsApiFake,
    kind: str | None,
) -> None:
    """Teams names no kind on the message, so the bot asks for the team's channels: once,
    also when Teams lists the channel without a kind."""
    teams_api_fake.channels[CHANNEL_ID], teams_api_fake.kinds[CHANNEL_ID] = "Plans", kind
    await provision_tenant(service_session_factory, platform="teams", workspace_id=ENTRA_TENANT_ID)
    async with running_service(
        build_teams_runtime(service_session_factory), teams_api_fake
    ) as service:
        with patched_turns():
            for activity_id in ("a-1", "a-2"):
                await post_activity(service, make_channel_activity(activity_id=activity_id))
                await settle(service.turns)
    row = await get_channel_row(
        db_session,
        tenant_id=derive_tenant_uuid(platform="teams", workspace_id=ENTRA_TENANT_ID),
        platform="teams",
        channel_id=CHANNEL_ID,
    )
    assert row is not None and (row.name, row.kind) == ("Plans", kind), "its kind is known"
    listed = [r for r in teams_api_fake.requests if re.search(r"/v3/teams/.+/conversations", r.url)]
    assert len(listed) == 1, "the second message asks nothing"


async def test_an_archived_workspace_is_not_listed(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    from daimon.core.stores.tenants import set_provision_status

    tenant = await _tenant_with_teams(db_session, {"t1": "Research"})
    await set_provision_status(db_session_factory, tenant_id=tenant.id, archive=True)
    asked: list[str] = []

    async def team_listing(team_id: str) -> dict[str, ChannelSighting]:
        asked.append(team_id)
        return {team_id: ChannelSighting("General", kind="standard")}

    assert await list_all_once(db_session_factory, team_listing, team_gap_s=0) == 0
    assert asked == []
