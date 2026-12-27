"""Opening a connection in one channel, for the time people from outside read there.

An admin opens and closes it, in the channel itself or in the web app. What is said of it is read
by people from outside: the connection's name, the channel's, and what the change does, never who
else has the connection.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection
from dataclasses import dataclass
from typing import Final

from daimon.core.admin_authority import resolve_authority
from daimon.core.channel_audience import audience_mode, named_channels_with_outsiders
from daimon.core.config import Settings
from daimon.core.confirmation import card_words
from daimon.core.connections.access import Sessions, shares_of
from daimon.core.connections.agent_use import AgentTurn
from daimon.core.connections.model import (
    ADMIN_ONLY,
    GONE,
    Actor,
    Deps,
    Done,
    Outcome,
    Refused,
    own_account,
)
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.stores import connection_openings
from daimon.core.stores import connections as store
from daimon.core.stores.connection_openings import Channel
from daimon.core.stores.connections import ConnectionRow, ShareRow
from daimon.core.stores.platform_names import get_channel_names, get_channel_row
from daimon.core.stores.security_audit import append_event
from daimon.core.stores.tenants import get_tenant
from sqlalchemy.ext.asyncio import AsyncSession

NO_CHANNEL: Final = "Ask me in the channel it is for, or open it in the web app."
ONLY_THIS_HERE: Final = (
    "Here I can only open or close a connection for this channel. Ask me in a private chat for "
    "the rest."
)
NOT_FOR_OUTSIDE: Final = (
    "This connection can't work where people from outside read, because of who has it. An admin "
    "can change that in the web app."
)
NEEDS_ROOMS_SETTING: Final = (
    "Turn on Rooms with outside people in the web app first. Until then Daimon can't tell which "
    "channels people from outside read."
)
NOT_KNOWN: Final = "People from outside don't read that channel. Choose another one."
_AUDIT: Final = "connection_outside"
_NAME_WIDTH: Final = 80


@dataclass(frozen=True, slots=True)
class Openings:
    """The channels a connection is open in, and those it can be opened in, by id with their
    names; an open one has none where Daimon knows none."""

    open_in: dict[str, str | None]
    choices: dict[str, str]


def channel_asked_in(turn: AgentTurn | None) -> Channel | Refused:
    """The channel the person asks in, also from one of its threads."""
    if turn is None or turn.channel is None or not turn.place.hide_personal:
        return Refused(NO_CHANNEL)
    return turn.channel


async def admin_of(sessions: Sessions, settings: Settings, turn: AgentTurn, *, admin: bool) -> bool:
    """Whether the person of the turn is an admin. A turn held to a channel carries no admin
    standing, so there it is asked of the chat app now."""
    if turn.place.held is None or turn.person is None:
        return admin
    found = await resolve_authority(
        sessions,
        settings,
        tenant_id=turn.place.tenant_id,
        platform_user_id=turn.person.platform_user_id,
    )
    return found.daimon_admin


def refusal(conn: ConnectionRow, shares: Collection[ShareRow]) -> Refused | None:
    """Why nobody can open the connection: what a Space has never works there."""
    has = {share.audience for share in shares}
    if conn.kept_to_spaces or ("space" in has and "everyone" not in has):
        return Refused(NOT_FOR_OUTSIDE)
    return None


async def effect(
    session: AsyncSession,
    conn: ConnectionRow,
    shares: Collection[ShareRow],
    channel: Channel,
    *,
    outside: bool,
) -> str:
    """What opening or closing it does, as the card and the answer say it."""
    row = await get_channel_row(
        session,
        tenant_id=conn.tenant_id,
        platform=channel.platform,
        channel_id=channel.channel_id,
    )
    named = row is not None and row.status == "named" and row.name
    where = f"#{card_words(row.name, limit=_NAME_WIDTH)}" if row and named else "this channel"
    at = f"in {where} and its threads while people from outside read there."
    if not outside:
        return f"It does not work {at}"
    if all(share.audience != "everyone" for share in shares):
        who = "Only the people who have it can use it there."
    elif own_account(conn):
        who = "People from outside can't use it themselves."
    else:
        who = "People from outside can use it too."
    return f"It works {at} {who}"


async def setting_refusal(
    session: AsyncSession, tenant_id: uuid.UUID, platform: str
) -> Refused | None:
    """Why nothing can be opened or closed yet: Discord says which rooms people from outside read
    only with Rooms with outside people on. Slack and Teams say it themselves."""
    if (
        platform == "discord"
        and await audience_mode(session, FeaturePlace(tenant_id, platform)) != "on"
    ):
        return Refused(NEEDS_ROOMS_SETTING)
    return None


async def set_outside(
    deps: Deps, actor: Actor, connection_id: uuid.UUID, *, channel: Channel, outside: bool
) -> Outcome:
    """Open the connection in the channel and its threads, or close it there. Admins only. Each
    try is audited with its channel."""
    person = actor.person
    async with deps.sessions.begin() as session:
        conn = await store.get_connection(
            session, tenant_id=person.tenant_id, connection_id=connection_id
        )
        shares = [] if conn is None else await shares_of(session, conn)
        if not actor.admin:
            no, reason = Refused(ADMIN_ONLY), "not_admin"
        elif conn is None:
            return Refused(GONE)
        elif (no := await setting_refusal(session, person.tenant_id, person.platform)) is not None:
            reason = "setting_off"
        else:
            no, reason = refusal(conn, shares) if outside else None, "not_for_outside"
        if no is None and outside:
            await connection_openings.open_in(
                session, tenant_id=person.tenant_id, connection_id=connection_id, channel=channel
            )
        elif no is None:
            await connection_openings.close_in(
                session, tenant_id=person.tenant_id, connection_id=connection_id, channel=channel
            )
        await append_event(
            session,
            tenant_id=person.tenant_id,
            account_id=person.account_id,
            agent_id=None,
            platform=person.platform,
            platform_user_id=person.platform_user_id,
            tool_name=_AUDIT,
            operation=_AUDIT,
            outcome="allowed" if no is None else "denied",
            reason=("on" if outside else "off") if no is None else reason,
            scope=f"connection:{connection_id}",
            target_channel_id=channel.channel_id,
        )
        if no is not None or conn is None:
            return no or Refused(GONE)
        said = await effect(session, conn, shares, channel, outside=outside)
        return Done(f"{conn.name}: {said}", connection=conn)


async def openings(sessions: Sessions, conn: ConnectionRow) -> Openings:
    """Where the connection is open, and where an admin can open it: the channels people from
    outside read, as far as Daimon knows."""
    ids = {"tenant_id": conn.tenant_id}
    async with sessions() as session:
        tenant = await get_tenant(session, conn.tenant_id)
        platform = "" if tenant is None else tenant.platform
        found = [
            at.channel_id
            for at in await connection_openings.list_channels(session, connection_id=conn.id, **ids)
            if at.platform == platform
        ]
        names = await get_channel_names(session, platform=platform, channel_ids=found, **ids)
        choices = await named_channels_with_outsiders(session, platform=platform, **ids)
    return Openings({channel_id: names.get(channel_id) for channel_id in found}, choices)


async def set_outside_from_web(
    deps: Deps, actor: Actor, connection_id: uuid.UUID, *, channel_id: str, outside: bool
) -> Outcome:
    """`set_outside` for a channel picked from `Openings.choices`. An open one can be
    closed also once nobody from outside reads it, on Discord only with Rooms with outside
    people on."""
    tenant_id = actor.person.tenant_id
    async with deps.sessions() as session:
        tenant = await get_tenant(session, tenant_id)
        platform = "" if tenant is None else tenant.platform
        if actor.admin and outside:
            choices = await named_channels_with_outsiders(
                session, tenant_id=tenant_id, platform=platform
            )
            if channel_id not in choices:
                return Refused(NOT_KNOWN)
    channel = Channel(platform, channel_id)
    return await set_outside(deps, actor, connection_id, channel=channel, outside=outside)


__all__ = [
    "NEEDS_ROOMS_SETTING",
    "NOT_FOR_OUTSIDE",
    "NOT_KNOWN",
    "NO_CHANNEL",
    "ONLY_THIS_HERE",
    "Openings",
    "admin_of",
    "channel_asked_in",
    "effect",
    "openings",
    "refusal",
    "set_outside",
    "set_outside_from_web",
    "setting_refusal",
]
