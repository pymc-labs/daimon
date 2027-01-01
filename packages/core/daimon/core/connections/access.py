"""Who reaches a connection, and which agents are shared with whom. The only rule for both.

A person reaches a connection they added, and one a share names them for: everyone
here, that person, or a Space they belong to. "Everyone here" is the team (`on_the_team`), so
a guest reaches what is shared with them by name and nothing more. A paused connection stays
in reach, so the person is told it is paused: the gate (`decide`) refuses its every use.
Where Spaces cannot say who belongs (off, or a read failed) a Space share reaches no one;
`reached` says when that may pass, so no answer calls a connection missing that is only unread.

Who has a connection kept to its Spaces is written in the access policy, not in a share: the
Spaces whose entry lists its server (`list_shares`, `set_space_entry`).
One the operator's settings name no more reaches nobody. Reaching one that somebody else added
opens it only once the person said yes (`model.needs_yes`), which every reach carries.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Final

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.access_policy import TenantAccessPolicy, agent_invoker_roles
from daimon.core.agent_pins import agent_pin_names
from daimon.core.call_place import of_personal
from daimon.core.channel_audience import person_standing
from daimon.core.connections.model import Person, Reach, needs_yes
from daimon.core.permissions import agent_permissions
from daimon.core.place_decision import Operation, Placed, Unreadable, decide_operation
from daimon.core.spaces import STALE, WORKSPACE, SpaceSpec
from daimon.core.spaces import spaces_of as policy_spaces
from daimon.core.stores import agent_owners, connection_approvals, web_people, workspace_members
from daimon.core.stores import connections as store
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    load_access_policy,
    load_access_policy_and_revision,
    lock_access_policy,
    lock_policy_writes_exclusive_retrying,
    set_access_policy,
)
from daimon.core.stores.connections import ConnectionRow, ShareRow
from daimon.core.stores.identity import platform_external_ids
from daimon.core.stores.platform_names import account_names
from daimon.core.stores.spaces import space_ids
from daimon.core.stores.tenants import get_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Sessions = async_sessionmaker[AsyncSession]

#: Membership is asked as the person's own client: a place only they read. No server or
#: agent is involved, so the operation names none.
_MEMBERSHIP: Final = Operation(agent="", server="connections", server_url="", listing=True)


async def _spaces_now(
    sessions: Sessions, person: Person, now: datetime
) -> frozenset[uuid.UUID] | Unreadable | None:
    """`spaces_of`; None while the stored facts are renewed, `Unreadable` where a read failed."""
    decision = await decide_operation(
        sessions, of_personal(person.tenant_id, person=person.account_id), _MEMBERSHIP,
        clock=lambda: now,
    )  # fmt: skip
    if isinstance(decision, Unreadable):
        return decision
    if isinstance(decision, Placed) and decision.reason == STALE:
        return None
    if not isinstance(decision, Placed) or decision.classification != "private":
        return frozenset()
    names = {space.name for space in decision.spaces}
    async with sessions() as session:
        ids = await space_ids(session, tenant_id=person.tenant_id)
    found = {ids.named[name] for name in names if name in ids.named}
    if WORKSPACE in names and ids.workspace is not None:
        found.add(ids.workspace)
    return frozenset(found)


async def spaces_of(sessions: Sessions, person: Person, now: datetime) -> frozenset[uuid.UUID]:
    """The Spaces the person belongs to. `Placed.spaces` names those whose member role they
    hold (the workspace's own where it names no Space), read in the person's own place.
    Off, Unplaced and Unreadable are no Space at all."""
    spaces = await _spaces_now(sessions, person, now)
    return spaces if isinstance(spaces, frozenset) else frozenset()


async def on_the_team_in(session: AsyncSession, person: Person) -> bool:
    """Whether "everyone here" includes the person: they are on the team, not a guest.

    Not an account from another organisation (`foreign_home_id`, recorded once Slack or Teams
    shows one asking: a Slack Connect or other-organisation user), and not a person who only
    visits the web app. Where the Discord server names internal roles, the person must hold
    one now (`person_standing`); a standing nobody can read counts as no. On Slack and Teams
    the member list must say the person is not a guest (Slack's single-channel guests
    included): not listed, or not recorded, counts as no."""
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
    if tenant.platform in ("slack", "teams"):
        users = await platform_external_ids(
            session, tenant_id=tenant_id, platform=tenant.platform, account_ids=[account_id]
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


async def on_the_team(sessions: Sessions, person: Person) -> bool:
    """`on_the_team_in` in a session of its own."""
    async with sessions() as session:
        return await on_the_team_in(session, person)


async def _reaching(
    sessions: Sessions, person: Person, shares: Sequence[ShareRow], now: datetime
) -> tuple[list[ShareRow], frozenset[uuid.UUID] | Unreadable | None]:
    """Which of the shares name the person, and their Spaces as `_spaces_now` says them.
    Spaces and the team are asked only when a share needs them."""
    spaces = (
        await _spaces_now(sessions, person, now)
        if any(share.audience == "space" for share in shares)
        else frozenset[uuid.UUID]()
    )
    team = any(share.audience == "everyone" for share in shares) and await on_the_team(
        sessions, person
    )
    known = spaces if isinstance(spaces, frozenset) else frozenset[uuid.UUID]()
    named = [
        share
        for share in shares
        if (share.audience == "everyone" and team)
        or (share.audience == "person" and share.person_id == person.account_id)
        or (share.audience == "space" and share.space_id in known)
    ]
    return named, spaces


def _named_spaces(policy: TenantAccessPolicy) -> dict[str, SpaceSpec]:
    return policy_spaces({"spaces": policy.spaces, "excluded_room_ids": policy.excluded_room_ids})


def _entry_share(conn: ConnectionRow, space_id: uuid.UUID) -> ShareRow:
    """The share a Space's policy entry is. Its id is made from the connection and the Space, so
    it is the same on every read."""
    return ShareRow(
        id=uuid.uuid5(conn.id, str(space_id)),
        tenant_id=conn.tenant_id,
        connection_id=conn.id,
        agent_id=None,
        audience="space",
        person_id=None,
        space_id=space_id,
        requested_by=None,
        created_at=conn.created_at,
    )


def _entry_shares(
    kept: Sequence[ConnectionRow], policy: TenantAccessPolicy, named: Mapping[str, uuid.UUID]
) -> list[ShareRow]:
    return [
        _entry_share(conn, named[name])
        for conn in kept
        for name, spec in _named_spaces(policy).items()
        if conn.signed_server in spec.mcp_servers and name in named
    ]


async def list_shares(session: AsyncSession, *, tenant_id: uuid.UUID) -> list[ShareRow]:
    """Every share in the workspace, of connections and of agents: the one read of who has
    what. A connection kept to its Spaces has those its policy entries say, and no other."""
    connections = await store.list_connections(session, tenant_id=tenant_id)
    kept = {conn.id: conn for conn in connections if conn.kept_to_spaces}
    shares = await store.list_shares(session, tenant_id=tenant_id)
    if not kept:
        return shares
    others = [share for share in shares if share.connection_id not in kept]
    try:
        policy = await load_access_policy(session, tenant_id=tenant_id, report_shadow=False)
    except AccessPolicyUnreadable:  # logged where it is raised; nobody has what it would share
        return others
    named = (await space_ids(session, tenant_id=tenant_id)).named
    return [*others, *_entry_shares(list(kept.values()), policy, named)]


async def shares_of(session: AsyncSession, conn: ConnectionRow) -> list[ShareRow]:
    """The shares of one connection, read once from `list_shares`."""
    shares = await list_shares(session, tenant_id=conn.tenant_id)
    return [share for share in shares if share.connection_id == conn.id]


async def set_space_entry(
    session: AsyncSession,
    conn: ConnectionRow,
    space_id: uuid.UUID,
    *,
    listed: bool,
    by: uuid.UUID,
) -> tuple[ShareRow | None, bool]:
    """List a kept connection's server in a Space's policy entry, without settings, or take it
    out with the settings it has there. Call it first in the transaction: it takes the policy's
    write lock and changes only what it then reads, so a Spaces file applied at the same moment
    is lost by neither. Returns the share the entry is (None where the policy names no such
    Space) and whether settings went with it."""
    tenant_id, server = conn.tenant_id, conn.signed_server
    assert server is not None, "only an operator's server is kept to its Spaces"
    await lock_policy_writes_exclusive_retrying(session, tenant_id=tenant_id)
    await lock_access_policy(session, tenant_id=tenant_id)
    policy, base = await load_access_policy_and_revision(session, tenant_id=tenant_id)
    named = (await space_ids(session, tenant_id=tenant_id)).named
    specs = _named_spaces(policy)
    name = next((name for name in specs if named.get(name) == space_id), None)
    if name is None:
        return None, False
    spec = specs[name]
    had = bool(spec.server_settings.get(server))
    if listed != (server in spec.mcp_servers):
        # As stored, a list or a mapping with settings: nothing else in the policy is rewritten.
        stored: list[str] | dict[str, Any] = policy.spaces[name].get("mcp_servers") or []
        changed: list[str] | dict[str, Any]
        if isinstance(stored, dict):
            changed = {key: value for key, value in stored.items() if key != server}
            if listed:
                changed[server] = {}
        else:
            changed = [each for each in stored if each != server] + ([server] if listed else [])
        entry: dict[str, Any] = {**policy.spaces[name], "mcp_servers": changed}
        await set_access_policy(
            session,
            tenant_id=tenant_id,
            policy=policy.model_copy(update={"spaces": {**policy.spaces, name: entry}}),
            base=base,
            written_by=by,
            why=f"{conn.name} {'shared with' if listed else 'not shared any more with'} {name}",
        )
    return _entry_share(conn, space_id), had and not listed


@dataclass(frozen=True, slots=True)
class Reached:
    """What a person reaches. `spaces_unread`: something here is shared with a Space, and nobody
    can say for now which Spaces the person belongs to. It says nothing of what they would have.
    `spaces_failed`: because a read failed, not because the stored facts are being renewed."""

    reaches: tuple[Reach, ...]
    spaces_unread: bool
    spaces_failed: bool


async def reachable(sessions: Sessions, person: Person, *, now: datetime) -> tuple[Reach, ...]:
    """Every connection of the person's workspace they reach, by key. One that is paused or that
    they never said yes to is among them: `decide` refuses its every use."""
    return (await reached(sessions, person, now=now)).reaches


async def reached(sessions: Sessions, person: Person, *, now: datetime) -> Reached:
    """`reachable`, for whoever answers a person about what is not in it."""
    async with sessions() as session:
        connections = await store.list_connections(session, tenant_id=person.tenant_id)
        shares = await list_shares(session, tenant_id=person.tenant_id)
        approved = await connection_approvals.of_person(
            session, tenant_id=person.tenant_id, account_id=person.account_id
        )
    of_connections = [share for share in shares if share.connection_id is not None]
    reaching, spaces = await _reaching(sessions, person, of_connections, now)
    found = [
        Reach(
            conn,
            shares=tuple(share for share in reaching if share.connection_id == conn.id),
            needs_yes=needs_yes(conn, person.account_id, approved),
        )
        for conn in connections
        if not conn.withdrawn
    ]
    mine = [r for r in found if r.shares or r.connection.added_by == person.account_id]
    if adders := {r.connection.added_by for r in mine if r.needs_yes and r.connection.added_by}:
        async with sessions() as session:
            names = await account_names(session, tenant_id=person.tenant_id, account_ids=adders)
        mine = [
            replace(r, shared_by=names.get(r.connection.added_by, ""))
            if r.needs_yes and r.connection.added_by
            else r
            for r in mine
        ]
    failed = isinstance(spaces, Unreadable)
    return Reached(tuple(mine), spaces_unread=failed or spaces is None, spaces_failed=failed)


async def agents_shared(
    sessions: Sessions, person: Person, *, now: datetime
) -> frozenset[uuid.UUID]:
    """The agents shared with the person, by the hub's derived agent id."""
    async with sessions() as session:
        shares = await store.list_shares(session, tenant_id=person.tenant_id)
    of_agents = [share for share in shares if share.agent_id is not None]
    reaching, _ = await _reaching(sessions, person, of_agents, now)
    return frozenset(s.agent_id for s in reaching if s.agent_id)


#: Chat apps whose people have no way to sign in to Daimon from a coding tool.
NO_CODING_TOOL_SIGN_IN: Final = frozenset({"teams"})


async def agent_share_refusal(
    session: AsyncSession, tenant_id: uuid.UUID, agent: BetaManagedAgentsAgent
) -> str | None:
    """Why the agent cannot be shared in this workspace now; None when it can."""
    tenant = await get_tenant(session, tenant_id)
    if tenant is not None and tenant.platform in NO_CODING_TOOL_SIGN_IN:
        return (
            f"People here cannot sign in to Daimon from a coding tool, so {agent.name} cannot be "
            "shared. They can ask it in chat."
        )
    return shareable_agent(await load_access_policy(session, tenant_id=tenant_id), agent)


def shareable_agent(policy: TenantAccessPolicy, agent: BetaManagedAgentsAgent) -> str | None:
    """Why the agent cannot be shared, in words for the person who asked; None when it can.
    An agent kept to some channels can: a share lets the person use it from the hub only."""
    names = agent_pin_names(agent.name, agent.metadata)
    if agent_permissions(policy, names).home is not None:
        return f"{agent.name} belongs to one channel and cannot be shared. Ask an admin."
    if agent_invoker_roles(policy, names):
        return f"{agent.name} is limited to certain roles and cannot be shared. Ask an admin."
    return None


__all__ = [
    "NO_CODING_TOOL_SIGN_IN",
    "Reached",
    "agent_share_refusal",
    "agents_shared",
    "list_shares",
    "on_the_team",
    "on_the_team_in",
    "reachable",
    "reached",
    "set_space_entry",
    "shareable_agent",
    "shares_of",
    "spaces_of",
]
