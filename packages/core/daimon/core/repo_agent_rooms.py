"""Rooms with outside people where one agent keeps its repos: an operator's approval.

With **Rooms with outside people** on, an agent has no GitHub access in a contained room
(`daimon.core.outside_access`). Some such rooms have an agent built for them, with repos
the people there work on. An operator approves that agent for that room: when it is the
room's own agent and is the one answering, it keeps its repos there, for everyone in the room
and its threads. Repos given to the agent later are covered too, and the asker's own GitHub
connection is kept, as today. A helper, a hand-over, a thread bound to another agent and the
server's default agent are judged on their own.

The approval is the server policy's `repo_agent_rooms`: room id -> the agent's id, never its
name. `set_repo_agent` is its one writer and takes the deployment operator only (the CLI,
`daimon channels repo-agent`): no chat tool, agent key or server admin in chat reaches it.
Each change is recorded. A build without approvals cannot read a policy that holds one, so
`clear_repo_agents` runs before an older build is started again.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import Subject
from daimon.core.errors import DaimonError
from daimon.core.permissions import with_repo_agent
from daimon.core.scope import ChannelConfigRow, ChannelScopeRef, ConfigTier
from daimon.core.stores.access_policy import (
    load_access_policy,
    lock_access_policy,
    policy_write_transaction,
    set_access_policy,
)
from daimon.core.stores.channel_changes import record_change
from daimon.core.stores.domain import ChangeSurface
from daimon.core.stores.scoped_config_read import get_scope
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

#: The change record's name for an approval; its values are the agent's id, or null.
REPO_AGENT_SETTING = "repo_agent"

_MESSAGES = {
    "operator_required": "This can be changed only from the command line.",
    "not_discord": "This is not available here.",
}


class RepoAgentRefused(DaimonError):
    """An approval change was refused; the message is operator-facing."""

    def __init__(self, reason: str) -> None:
        super().__init__(_MESSAGES[reason])
        self.reason = reason


@dataclass(frozen=True)
class RepoAgentChange:
    channel_id: str
    before: str | None
    after: str | None

    @property
    def changed(self) -> bool:
        return self.before != self.after


def keeps_repos(
    policy: TenantAccessPolicy,
    *,
    room_id: str | None,
    agent_name_tier: ConfigTier | None,
    ma_agent_id: str | None,
) -> bool:
    """Whether the answering agent is the agent approved for this room and still its own.

    `room_id` is the room (a thread's parent); `agent_name_tier` is where the answering
    agent came from (`ResolvedConfig.agent_name_tier`): only the room's own assignment,
    "channel", counts, never a thread binding, a helper or a server-wide default.
    """
    return (
        room_id is not None
        and ma_agent_id is not None
        and agent_name_tier == "channel"
        and policy.repo_agent_rooms.get(room_id) == ma_agent_id
    )


async def room_agent_approved(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    room_id: str | None,
    agent_name: str | None,
    ma_agent_id: str | None,
) -> bool:
    """`keeps_repos` for a session no chat turn admits (a routine, agent chat): the agent is
    approved for the room, and the room's own assignment still names it."""
    if room_id is None or agent_name is None or ma_agent_id is None:
        return False
    policy = await load_access_policy(session, tenant_id=tenant_id)
    if policy.repo_agent_rooms.get(room_id) != ma_agent_id:
        return False
    return await room_still_assigns(
        session, tenant_id=tenant_id, room_id=room_id, agent_name=agent_name
    )


async def room_still_assigns(
    session: AsyncSession, *, tenant_id: uuid.UUID, room_id: str, agent_name: str
) -> bool:
    """Whether the room's own assignment names `agent_name` now. Read again when a session is
    built, so an assignment changed since the turn was admitted keeps nothing."""
    row = await get_scope(session, scope=ChannelScopeRef(tenant_id=tenant_id, channel_id=room_id))
    return (
        isinstance(row, ChannelConfigRow) and row.mode == "agent" and row.agent_name == agent_name
    )


async def set_repo_agent(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    ma_agent_id: str | None,
    subject: Subject,
    actor_account_id: uuid.UUID | None = None,
    surface: ChangeSurface = "cli",
) -> RepoAgentChange:
    """Approve `ma_agent_id` for the room, or clear the room's approval (None)."""
    if not subject.operator:
        raise RepoAgentRefused("operator_required")
    if platform != "discord":
        raise RepoAgentRefused("not_discord")
    async with policy_write_transaction(sessionmaker, tenant_id=tenant_id) as session:
        await lock_access_policy(session, tenant_id=tenant_id)
        policy = await load_access_policy(session, tenant_id=tenant_id)
        before = policy.repo_agent_rooms.get(channel_id)
        updated = with_repo_agent(policy, channel_id, ma_agent_id)
        if updated != policy:
            await set_access_policy(session, tenant_id=tenant_id, policy=updated)
            await record_change(
                session,
                tenant_id=tenant_id,
                platform=platform,
                channel_id=channel_id,
                setting=REPO_AGENT_SETTING,
                before=before,
                after=ma_agent_id,
                actor_account_id=actor_account_id,
                surface=surface,
            )
    return RepoAgentChange(channel_id, before, ma_agent_id)


async def clear_repo_agents(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    subject: Subject,
    actor_account_id: uuid.UUID | None = None,
    surface: ChangeSurface = "cli",
) -> tuple[str, ...]:
    """Clear every approval of the server and return the rooms that had one.

    For an operator before a build that does not know approvals is started again: that
    build cannot read a policy that holds one.
    """
    async with sessionmaker() as session:
        rooms = tuple((await load_access_policy(session, tenant_id=tenant_id)).repo_agent_rooms)
    cleared: list[str] = []
    for channel_id in rooms:
        change = await set_repo_agent(
            sessionmaker,
            tenant_id=tenant_id,
            platform=platform,
            channel_id=channel_id,
            ma_agent_id=None,
            subject=subject,
            actor_account_id=actor_account_id,
            surface=surface,
        )
        if change.changed:
            cleared.append(channel_id)
    return tuple(cleared)


__all__ = [
    "REPO_AGENT_SETTING",
    "RepoAgentChange",
    "RepoAgentRefused",
    "clear_repo_agents",
    "keeps_repos",
    "room_agent_approved",
    "set_repo_agent",
]
