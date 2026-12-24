"""The room rule's GitHub answer for a session no chat turn admits: a place and a person.

Routines, watches and workflow steps (`daimon.core.routine_hold.routine_place`) and agent
chat over MCP read it here: the Discord server's `audience_hold` mode, the room's audience
when there is a room, and the standing of the person the session is for. The rule itself
is `daimon.core.outside_access`; a chat turn reads the same inputs in its admission.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable

from daimon.core.channel_audience import (
    AudienceMode,
    ChannelAudience,
    audience_mode,
    person_standing,
    settled_audience,
)
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.membership import MembershipResolver
from daimon.core.outside_access import (
    KEEP_GITHUB,
    GithubAccess,
    log_github_answer,
    outside_access,
)
from daimon.core.stores.access_policy import spaces_on
from sqlalchemy.ext.asyncio import AsyncSession


async def place_github(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str | None,
    channel_id: str | None,
    user_id: str | None,
    resolver: MembershipResolver | None = None,
    audience: ChannelAudience | None = None,
    agent_name: str | None = None,
    mode: AudienceMode | None = None,
) -> GithubAccess:
    """The GitHub answer for a session at `channel_id` (None: no room) for `user_id`.

    `user_id` None is no person (an operator's token): only the room is judged. `audience`
    is the room's, when the caller already read it; otherwise it is read once a republish of
    the server's facts is over (`settled_audience`), and that wait commits `session`, which
    must hold only reads. `mode` is the server's mode when the caller already read it.
    Logged when it is not "keep" (`log_github_answer`). Discord only: every other platform
    keeps GitHub.
    """
    if platform != "discord":
        return KEEP_GITHUB
    if mode is None:
        mode = await audience_mode(session, FeaturePlace(tenant_id, "discord", channel_id))
    if mode == "off":
        return KEEP_GITHUB
    if channel_id is not None and audience is None:
        audience = await settled_audience(
            session,
            tenant_id=tenant_id,
            platform="discord",
            channel_id=channel_id,
            mode=mode,
            wait=True,
        )
    person = (
        None
        if user_id is None
        else await person_standing(session, tenant_id=tenant_id, user_id=user_id, resolver=resolver)
    )
    github = outside_access(mode=mode, audience=audience, standing=person).github
    log_github_answer(github, tenant_id=tenant_id, channel_id=channel_id, agent=agent_name)
    return github


async def identity_servers_closed(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    room: str | None | Callable[[], Awaitable[str | None]],
) -> bool:
    """Whether relay tools are unavailable. None is unplaced; an empty ID is unresolved.

    The two switches are workspace-wide. Resolve named credentials only when both apply.
    """
    if platform != "discord" or room is None:
        return False
    mode = await audience_mode(session, FeaturePlace(tenant_id, platform))
    if mode != "on" or not await spaces_on(session, tenant_id):
        return False
    if callable(room):
        room = await room()
    if room is None:
        return False
    if not room:
        return True
    audience = await settled_audience(
        session, tenant_id=tenant_id, platform=platform, channel_id=room, mode=mode, wait=True
    )
    return not audience.known or audience.contained or audience.team_by_mark


__all__ = ["identity_servers_closed", "place_github"]
