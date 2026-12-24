"""Who reaches a connection, and which agents are shared with whom. The only rule for both.

A person reaches a connection they added, and one an approved share names them for: everyone
here, that person, or a Space they belong to. "Everyone here" is the team (`on_the_team`), so
a guest reaches what is shared with them by name and nothing more. A paused connection stays
in reach, so the person is told it is paused: the gate (`decide`) refuses its every use.
Where Spaces cannot say who belongs (off, or a read failed) a Space share reaches no one.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import datetime
from typing import Final

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.access_policy import TenantAccessPolicy, agent_invoker_roles
from daimon.core.agent_pins import agent_pin_names
from daimon.core.call_place import of_personal
from daimon.core.channel_audience import person_standing
from daimon.core.connections.model import Person, Reach
from daimon.core.permissions import agent_permissions
from daimon.core.place_decision import Operation, Placed, decide_operation
from daimon.core.spaces import WORKSPACE
from daimon.core.stores import agent_owners, web_people, workspace_members
from daimon.core.stores import connections as store
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.connections import ShareRow
from daimon.core.stores.identity import platform_external_ids
from daimon.core.stores.spaces import space_ids
from daimon.core.stores.tenants import get_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Sessions = async_sessionmaker[AsyncSession]

#: Membership is asked as the person's own client: a place only they read. No server or
#: agent is involved, so the operation names none.
_MEMBERSHIP: Final = Operation(agent="", server="connections", server_url="", listing=True)


async def spaces_of(sessions: Sessions, person: Person, now: datetime) -> frozenset[uuid.UUID]:
    """The Spaces the person belongs to. `Placed.spaces` names those whose member role they
    hold (the workspace's own where it names no Space), read in the person's own place.
    Off, Unplaced and Unreadable are no Space at all."""
    decision = await decide_operation(
        sessions, of_personal(person.tenant_id, person=person.account_id), _MEMBERSHIP,
        clock=lambda: now,
    )  # fmt: skip
    if not isinstance(decision, Placed) or decision.classification != "private":
        return frozenset()
    names = {space.name for space in decision.spaces}
    async with sessions() as session:
        ids = await space_ids(session, tenant_id=person.tenant_id)
    found = {ids.named[name] for name in names if name in ids.named}
    if WORKSPACE in names and ids.workspace is not None:
        found.add(ids.workspace)
    return frozenset(found)


async def on_the_team(sessions: Sessions, person: Person) -> bool:
    """Whether "everyone here" includes the person: they are on the team, not a guest.

    Not an account from another organisation (`foreign_home_id`, recorded once Slack or Teams
    shows one asking: a Slack Connect or other-organisation user), and not a person who only
    visits the web app. Where the Discord server names internal roles, the person must hold
    one now (`person_standing`); a standing nobody can read counts as no. On Slack the member
    list must say the person is not a guest (single-channel guests included): not listed, or
    not recorded, counts as no. A guest inside the same Teams workspace is not recorded
    anywhere yet, so they count as the team; Teams' member list comes in a later part."""
    async with sessions() as session:
        tenant_id, account_id = person.tenant_id, person.account_id
        if await agent_owners.has_foreign_principal(session, tenant_id, account_id):
            return False
        visitor = await web_people.get_person_for_account(
            session, tenant_id=tenant_id, account_id=account_id
        )
        if visitor is not None and visitor.kind == "visitor":
            return False
        tenant = await get_tenant(session, tenant_id)
        if tenant is None:
            return False
        if tenant.platform == "slack":
            users = await platform_external_ids(
                session, tenant_id=tenant_id, platform="slack", account_ids=[account_id]
            )
            user_id = users.get(account_id)
            guest = (
                None
                if user_id is None
                else await workspace_members.member_is_guest(
                    session, tenant_id=tenant_id, user_id=user_id
                )
            )
            return guest is False
        if tenant.platform != "discord":
            return True
        policy = await load_access_policy(session, tenant_id=tenant_id, report_shadow=False)
        if not policy.internal_role_ids:
            return True
        users = await platform_external_ids(
            session, tenant_id=tenant_id, platform="discord", account_ids=[account_id]
        )
        user_id = users.get(account_id)
        return (
            user_id is not None
            and await person_standing(session, tenant_id=tenant_id, user_id=user_id) == "internal"
        )


async def _reaching(
    sessions: Sessions, person: Person, approved: Sequence[ShareRow], now: datetime
) -> list[ShareRow]:
    """Which of the approved shares name the person. Spaces and the team are asked only when a
    share needs them."""
    spaces = (
        await spaces_of(sessions, person, now)
        if any(share.audience == "space" for share in approved)
        else frozenset[uuid.UUID]()
    )
    team = any(share.audience == "everyone" for share in approved) and await on_the_team(
        sessions, person
    )
    return [
        share
        for share in approved
        if (share.audience == "everyone" and team)
        or (share.audience == "person" and share.person_id == person.account_id)
        or (share.audience == "space" and share.space_id in spaces)
    ]


async def reachable(sessions: Sessions, person: Person, *, now: datetime) -> tuple[Reach, ...]:
    """Every connection of the person's workspace they reach, by key. The adder reaches
    theirs as the tester until a share is approved. A paused one is among them: `decide`
    refuses it, and `review` offers none of its tools or skills."""
    async with sessions() as session:
        connections = await store.list_connections(session, tenant_id=person.tenant_id)
        shares = await store.list_shares(session, tenant_id=person.tenant_id)
    approved = [s for s in shares if s.state == "approved" and s.connection_id is not None]
    reaching = await _reaching(sessions, person, approved, now)
    shared = {s.connection_id for s in approved}
    found = (
        Reach(
            conn,
            tester=conn.id not in shared,
            shares=tuple(s for s in reaching if s.connection_id == conn.id),
        )
        for conn in connections
    )
    return tuple(r for r in found if r.shares or r.connection.added_by == person.account_id)


async def agents_shared(
    sessions: Sessions, person: Person, *, now: datetime
) -> frozenset[uuid.UUID]:
    """The agents shared with the person, by the hub's derived agent id."""
    async with sessions() as session:
        shares = await store.list_shares(session, tenant_id=person.tenant_id)
    approved = [s for s in shares if s.state == "approved" and s.agent_id is not None]
    return frozenset(
        s.agent_id for s in await _reaching(sessions, person, approved, now) if s.agent_id
    )


def shareable_agent(policy: TenantAccessPolicy, agent: BetaManagedAgentsAgent) -> str | None:
    """Why the agent cannot be shared, in words for the person who asked; None when it can.
    An agent kept to some channels can: a share lets the person use it from the hub only."""
    names = agent_pin_names(agent.name, agent.metadata)
    if agent_permissions(policy, names).home is not None:
        return f"{agent.name} belongs to one channel and cannot be shared. Ask an admin."
    if agent_invoker_roles(policy, names):
        return f"{agent.name} is limited to certain roles and cannot be shared. Ask an admin."
    return None


__all__ = ["agents_shared", "on_the_team", "reachable", "shareable_agent", "spaces_of"]
