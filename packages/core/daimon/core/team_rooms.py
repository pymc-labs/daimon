"""Team rooms: Discord rooms a server admin marked so that everyone in them counts as team.

A room that a person with no internal role can view is contained
(`daimon.core.audience_facts`). A mark on the room says the people Discord lets into it
count as team there, so they no longer make it contained. Who that is stays Discord's
answer: the room's own permissions. A room with "client" in its name is contained whatever
its mark, and a private thread never takes its room's mark.

The room is open for its internal people only, and only with `audience_hold` on. A person
with no internal role keeps a held turn there (`daimon.core.turn.admission`), a routine of
theirs runs held (`daimon.core.routine_hold`), and no signed call names them. A signed call
reads the mode and the person's roles again when it is signed (`daimon.core.signed_room`):
in any other mode, and for a person with no internal role now, the room and each private
thread of it are contained as before the mark.

The mark is the server policy's `team_room_ids`. `set_team_room` is its one writer: the
check every room rule goes through, the change record, and the retirement of the server's
room facts (`daimon.core.stores.access_policy.set_access_policy`), so no room reads as a
team room from facts computed before the change.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.audience_facts import TEAM_ROOM_TYPES, is_client_name
from daimon.core.authz import Action, Place, Subject, authorize
from daimon.core.errors import DaimonError
from daimon.core.permissions import SEALED_REFUSAL, is_team_room, with_team_room, without_team_rooms
from daimon.core.stores.access_policy import (
    load_access_policy_to_change,
    lock_access_policy,
    policy_write_transaction,
    set_access_policy,
)
from daimon.core.stores.channel_changes import record_change, record_changes
from daimon.core.stores.domain import ChangeSurface
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

#: The change record's name for the mark; its values are true and false.
TEAM_ROOM_SETTING = "team_room"

TeamRoomRefusal = str
"""Why a mark was refused: `admin_required`, `sealed_channel`, `not_discord`,
`not_a_text_room` or `client_name`."""

_MESSAGES = {
    "admin_required": "Only a server admin can change this.",
    "sealed_channel": SEALED_REFUSAL,
    "not_discord": "Team rooms are not available here.",
    "not_a_text_room": (
        "Only a text channel can be a team room. Set it on the channel, not on a thread."
    ),
    "client_name": (
        'A channel with "client" in its name is always treated as a client room, '
        "so it cannot be a team room."
    ),
}


class TeamRoomRefused(DaimonError):
    """A mark was refused; the message is person-facing."""

    def __init__(self, reason: TeamRoomRefusal) -> None:
        super().__init__(_MESSAGES[reason])
        self.reason = reason


@dataclass(frozen=True)
class TeamRoomTarget:
    """What Discord says the channel is, read by the caller when the mark is set."""

    channel_type: int
    name: str


@dataclass(frozen=True)
class TeamRoomChange:
    channel_id: str
    before: bool
    after: bool

    @property
    def changed(self) -> bool:
        return self.before != self.after


def check_team_room_target(target: TeamRoomTarget | None) -> None:
    """Raise `TeamRoomRefused` unless `target` is a room that can be marked.

    None is a channel the caller could not read from Discord: nothing proves it is a text
    room, so it is refused.
    """
    if target is None or target.channel_type not in TEAM_ROOM_TYPES:
        raise TeamRoomRefused("not_a_text_room")
    if is_client_name(target.name):
        raise TeamRoomRefused("client_name")


def _require_may_mark(policy: TenantAccessPolicy, subject: Subject, channel_id: str) -> None:
    place = Place(channel_id=channel_id)
    decision = authorize(policy, subject=subject, action=Action.SET_CHANNEL_RULE, place=place)
    if not decision:
        sealed = decision.reason == "sealed_channel"
        raise TeamRoomRefused("sealed_channel" if sealed else "admin_required")


async def set_team_room(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    on: bool,
    subject: Subject,
    target: TeamRoomTarget | None = None,
    actor_account_id: uuid.UUID | None = None,
    surface: ChangeSurface = "chat",
) -> TeamRoomChange:
    """Mark a Discord room as a team room, or clear its mark.

    The same people may do it as may set the room's rule (`Action.SET_CHANNEL_RULE`): a
    server admin, never through an agent key, and from inside a room that is kept to
    itself. Marking needs `target`, what Discord says the channel is now; clearing needs
    none, so a mark can always be removed, also from a room that was renamed or deleted.
    A change is recorded and makes the server's room facts unknown until the next read.
    """
    if platform != "discord":
        raise TeamRoomRefused("not_discord")
    async with policy_write_transaction(sessionmaker, tenant_id=tenant_id) as session:
        await lock_access_policy(session, tenant_id=tenant_id)
        policy, base = await load_access_policy_to_change(session, tenant_id=tenant_id)
        _require_may_mark(policy, subject, channel_id)
        before = is_team_room(policy, channel_id)
        if on and not before:
            check_team_room_target(target)
        updated = with_team_room(policy, channel_id, on=on)
        if updated != policy:
            await set_access_policy(session, tenant_id=tenant_id, policy=updated, base=base)
            await record_change(
                session,
                tenant_id=tenant_id,
                platform=platform,
                channel_id=channel_id,
                setting=TEAM_ROOM_SETTING,
                before=before,
                after=on,
                actor_account_id=actor_account_id,
                surface=surface,
            )
    return TeamRoomChange(channel_id, before, on)


async def clear_team_rooms(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    subject: Subject,
    actor_account_id: uuid.UUID | None = None,
    surface: ChangeSurface = "cli",
) -> tuple[str, ...]:
    """Clear every team-room mark of the server, all or none, and return the rooms that had one.

    For an operator before a build that does not know the mark is started again: that
    build cannot read a policy that holds one.
    """
    if platform != "discord":
        raise TeamRoomRefused("not_discord")
    async with policy_write_transaction(sessionmaker, tenant_id=tenant_id) as session:
        await lock_access_policy(session, tenant_id=tenant_id)
        policy, base = await load_access_policy_to_change(session, tenant_id=tenant_id)
        rooms = policy.team_room_ids
        for channel_id in rooms:
            _require_may_mark(policy, subject, channel_id)
        if rooms:
            updated = without_team_rooms(policy)
            await set_access_policy(session, tenant_id=tenant_id, policy=updated, base=base)
            await record_changes(
                session,
                tenant_id=tenant_id,
                platform=platform,
                channel_ids=rooms,
                setting=TEAM_ROOM_SETTING,
                before=True,
                after=False,
                actor_account_id=actor_account_id,
                surface=surface,
            )
    return rooms
