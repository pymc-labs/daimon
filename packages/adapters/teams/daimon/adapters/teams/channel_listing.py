"""List each installed team's channels into `platform_channel_names`, under their team.

A channel's kind (standard, private or shared) says whether people from other organizations
may read it (`daimon.core.channel_audience.teams_audience`), so a channel someone writes in
before a round listed it has its team listed at once (`learn_channel`).

The Web app's Channels page groups a Teams channel by the team recorded on its row, which
otherwise waits for a message in it. A round runs every few hours (`daimon.core.channel_listing`).
Teams has no cheap lookup of one channel by id, so there is no `check_unlisted_channels` step.
"""

from __future__ import annotations

import asyncio
import dataclasses
import uuid
from collections.abc import Awaitable, Callable, Mapping

import structlog
from daimon.adapters.teams.billing_panel import GENERAL
from daimon.adapters.teams.identity import TeamsInbound
from daimon.adapters.teams.lifecycle import TEAMS_SEND_ERRORS
from daimon.core.channel_listing import store_listing
from daimon.core.stores.platform_names import ChannelSighting, get_channel_row
from daimon.core.stores.teams_installations import list_teams_installations
from daimon.core.stores.tenants import list_tenants_by_platform
from daimon.core.teams_bot_framework import SERVICE_URL
from microsoft_teams.apps import App
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

TeamListing = Callable[[str], Awaitable[Mapping[str, ChannelSighting]]]
"""A team's channels by id, each with its name and kind."""

#: Seconds between teams, so a tenant with many teams never bursts the Bot Framework API.
TEAM_GAP_S = 1.0
#: Seconds one team's listing may take: the Bot Framework client has no timeout of its own,
#: and one stalled call would otherwise freeze the round until a restart.
TEAM_TIMEOUT_S = 30.0


def sdk_team_listing(app: App) -> TeamListing:
    """List a team's channels over the Bot Framework. General comes with no name, and its id
    is its team's; it is always a standard channel."""

    async def listing(team_id: str) -> dict[str, ChannelSighting]:
        channels = await app.api.from_service_url(SERVICE_URL).teams.get_conversations(team_id)
        return {team_id: ChannelSighting(GENERAL, kind="standard")} | {
            channel.id: ChannelSighting(channel.name, kind=channel.type)
            for channel in channels
            if channel.id and channel.name
        }

    return listing


async def _list_team(
    sessionmaker: async_sessionmaker[AsyncSession],
    team_listing: TeamListing,
    *,
    tenant_id: uuid.UUID,
    team_id: str,
    team_name: str | None,
    timeout_s: float = TEAM_TIMEOUT_S,
) -> int | None:
    """Store one team's channels; how many, or None when Teams did not answer."""
    try:
        async with asyncio.timeout(timeout_s):  # a TimeoutError is an OSError
            found = await team_listing(team_id)
    except TEAMS_SEND_ERRORS as err:
        log.info("teams.channel_listing.team_failed", error=type(err).__name__)
        return None
    # General's id is its team's, so it is listed under the same team.
    return await store_listing(
        sessionmaker,
        tenant_id=tenant_id,
        platform="teams",
        channels={
            channel_id: dataclasses.replace(channel, parent_id=team_id, parent_name=team_name)
            for channel_id, channel in found.items()
        },
    )


async def learn_channel(
    sessionmaker: async_sessionmaker[AsyncSession],
    team_listing: TeamListing,
    inbound: TeamsInbound,
    *,
    tenant_id: uuid.UUID,
    asked: set[str],
) -> None:
    """List the team of the channel written in, when nothing has said the channel's kind yet.

    `asked` holds the channels Teams already answered for: it may list one without a kind,
    and later messages there must not ask again.
    """
    if inbound.kind != "channel" or inbound.team_id is None or inbound.channel_type is not None:
        return
    if inbound.channel_id in asked:
        return
    async with sessionmaker() as session:
        row = await get_channel_row(
            session, tenant_id=tenant_id, platform="teams", channel_id=inbound.channel_id
        )
    if row is None or row.kind is None:
        listed = await _list_team(
            sessionmaker,
            team_listing,
            tenant_id=tenant_id,
            team_id=inbound.team_id,
            team_name=inbound.team_name,
        )
        if listed is not None:
            asked.add(inbound.channel_id)


async def list_all_once(
    sessionmaker: async_sessionmaker[AsyncSession],
    team_listing: TeamListing,
    *,
    team_gap_s: float = TEAM_GAP_S,
    team_timeout_s: float = TEAM_TIMEOUT_S,
) -> int:
    """One round: every installed team of every Teams tenant, one after another.

    A team whose listing fails or takes over `team_timeout_s` is skipped until the next
    round. Returns how many channels were stored.
    """
    stored = 0
    for tenant in await list_tenants_by_platform(sessionmaker, platform="teams"):
        if tenant.archived_at is not None:
            continue  # an archived organisation is not listed, whatever installs it still holds
        async with sessionmaker() as session:
            teams = await list_teams_installations(session, tenant_id=tenant.id)
        for position, team in enumerate(teams):
            if position:
                await asyncio.sleep(team_gap_s)
            listed = await _list_team(
                sessionmaker,
                team_listing,
                tenant_id=tenant.id,
                team_id=team.team_id,
                team_name=team.name,
                timeout_s=team_timeout_s,
            )
            stored += listed or 0
    return stored
