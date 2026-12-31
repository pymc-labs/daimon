"""Real room facts for a Discord room that belongs to one Space.

Rows only, no stand-in: the Spaces switch, the saved policy, and the server facts the bot
publishes. The code under test reads them the way it does in production.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection
from datetime import datetime, timedelta

from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.audience_facts import RoomFacts
from daimon.core.channel_visibility import DISCORD_READ_HISTORY, DISCORD_VIEW_CHANNEL
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.audience_facts import StoredRoom, publish_facts
from daimon.core.stores.discord_raw_facts import Channel, Member, RawFacts, replace_raw_facts
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.spaces import put_named_spaces
from sqlalchemy.ext.asyncio import AsyncSession

TEAM_ROLE = "710000000000000001"


async def put_room_in_space(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    guild_id: str,
    room: str,
    space: str | None,
    people: Collection[str],
    now: datetime,
    threads: Collection[str] = (),
    fresh_for: timedelta = timedelta(minutes=10),
    team_by_mark: bool = False,
) -> None:
    """Pin `room` to `space`, read by `people`, with only `threads` listed under it.

    `space=None` is a room that is known and has no Space. Call it again to move the room;
    a past `now` with a short `fresh_for` leaves facts that are no longer current.
    `team_by_mark` publishes the room as one an admin marked as the team's.
    """
    await set_feature_value(
        session,
        tenant_id=tenant_id,
        target=FeatureTarget("workspace"),
        key="spaces",
        value="on",
        set_by=None,
        surface="cli",
    )
    spaces = {} if space is None else {space: {"member_roles": [TEAM_ROLE], "rooms": [room]}}
    await set_access_policy(
        session,
        tenant_id=tenant_id,
        policy=TenantAccessPolicy.model_validate(
            {**from_yaml_spaces(spaces), "internal_role_ids": [TEAM_ROLE]}
        ),
    )
    await put_named_spaces(
        session, tenant_id=tenant_id, rooms={} if space is None else {space: (room,)}
    )
    marked = StoredRoom(RoomFacts(contained=False, narrow=False, team_by_mark=True))
    rooms = {room: marked} if team_by_mark else {}
    generation = await publish_facts(
        session, tenant_id=tenant_id, rooms=rooms, now=now, fresh_until=now + fresh_for
    )
    await replace_raw_facts(
        session,
        tenant_id=tenant_id,
        facts=RawFacts(
            guild_id,
            "1",
            {guild_id: 0, TEAM_ROLE: DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY},
            (Channel(room, 0), *(Channel(thread, 11, room) for thread in threads)),
            tuple(Member(person, (TEAM_ROLE,)) for person in people),
        ),
        generation=generation,
        now=now,
    )
