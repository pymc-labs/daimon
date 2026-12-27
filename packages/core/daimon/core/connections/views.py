"""What a person sees of connections: a list, and one connection's screen.

The web routes and the chat tools both read through here, so they show the same facts. These
only read: every change goes through `manage`. Who sees what is decided here once. An admin
sees every connection of the workspace, anyone else the ones they reach (`access.reachable`).
Only someone who manages a connection sees its shares and every tool. Whoever still has to say
yes to it sees its name, who shared it and its server.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Final

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.connections import calls, review, skills_knowledge
from daimon.core.connections.access import (
    agent_share_refusal,
    list_shares,
    reachable,
    reached,
    spaces_of,
)
from daimon.core.connections.agent_use import PRIVATE_ONLY, SPACES_UNREAD, UNKNOWN, pick
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.declared import within
from daimon.core.connections.manage import ConnectionStatus, may_share_widely, status
from daimon.core.connections.model import (
    Actor,
    Offered,
    Person,
    Reach,
    Refused,
    manages,
    may_resume,
)
from daimon.core.connections.upstream import NeedsSignIn, asked_here, plan_upstream
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_skills.manifest import SkillEntry
from daimon.core.stores import connections as store
from daimon.core.stores.connections import (
    ConnectionRow,
    ConnectionToolRow,
    ShareRow,
)
from daimon.core.stores.connector_tokens import get_connector_token
from daimon.core.stores.platform_names import search_account_names
from daimon.core.stores.spaces import space_ids
from daimon.core.stores.web_people import list_people
from daimon.core.stores.workspace_members import list_synced
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Sessions = async_sessionmaker[AsyncSession]

#: What an agent reads of a connection its person does not reach, where an admin may see it.
NOT_SHARED: Final = "It is not shared with them, so I can't use it. They can see it in the web app."

NOT_CLEAR: Final = "I can't tell which connection that is. Do this in the web app."


@dataclass(frozen=True, slots=True)
class Entry:
    """One connection in a list. `shares` is empty unless the reader manages it; `mine` is whether
    the reader added it. `via` are the shares that give the reader the connection (all of them for
    who manages it): what a view by Space reads, so nobody learns of a share that is not theirs.
    `needs_yes` and `shared_by` are the reader's own (`Reach`)."""

    connection: ConnectionRow
    status: ConnectionStatus
    shares: tuple[ShareRow, ...]
    mine: bool
    via: tuple[ShareRow, ...] = ()
    needs_yes: bool = False
    shared_by: str = ""
    shown: str | None = None

    @property
    def handle(self) -> str:
        return self.shown or self.connection.key

    @property
    def names(self) -> tuple[str, ...]:
        return (self.connection.name, self.connection.key)


@dataclass(frozen=True, slots=True)
class Detail:
    """One connection's screen. `signed_in` is False only where the reader's own sign-in is missing.
    `skills` and `knowledge`, as (name, address) pairs, are empty where the server was not asked or
    did not answer. `can_stop` is whether the reader's own yes is what lets it in (`approval.stop`).
    `note` says, in plain words, why what is shown may be out of date."""

    entry: Entry
    signed_in: bool
    tools: tuple[ConnectionToolRow, ...]
    skills: tuple[SkillEntry, ...]
    knowledge: tuple[tuple[str, str], ...]
    can_edit: bool
    can_resume: bool
    can_set_tools: bool
    can_stop: bool
    note: str | None


def _entry(
    actor: Actor, conn: ConnectionRow, shares: list[ShareRow], managed: bool, reach: Reach | None
) -> Entry:
    own = tuple(s for s in shares if managed and s.connection_id == conn.id)
    via = own if managed or reach is None else reach.shares
    return Entry(
        conn,
        status(conn),
        own,
        conn.added_by == actor.person.account_id,
        via,
        needs_yes=reach is not None and reach.needs_yes,
        shared_by="" if reach is None else reach.shared_by,
    )


async def listing(
    sessions: Sessions,
    actor: Actor,
    *,
    now: datetime,
    only: frozenset[uuid.UUID] | None = None,
    shown: Mapping[uuid.UUID, str] | None = None,
) -> list[Entry]:
    """The connections the reader sees, in the workspace's order: all of them for an admin,
    otherwise those they reach. `only` is what a room may hear of (`agent_use.shown_in`), each
    as anyone who only reaches it sees it. `shown` are the names a room people from outside read
    goes by (`agent_use.room_handles`), so no key tells of a connection hidden there."""
    tenant_id = actor.person.tenant_id
    reaches: dict[uuid.UUID, Reach] = {}
    if only is None:
        found = await reachable(sessions, actor.person, now=now)
        reaches = {reach.connection.id: reach for reach in found}
    async with sessions() as session:
        connections = await store.list_connections(session, tenant_id=tenant_id)
        shares = await list_shares(session, tenant_id=tenant_id)
    seen = only if only is not None else None if actor.admin else reaches.keys()
    return [
        replace(
            _entry(
                actor, conn, shares, only is None and manages(actor, conn), reaches.get(conn.id)
            ),
            shown=None if shown is None else shown.get(conn.id),
        )
        for conn in connections
        if seen is None or conn.id in seen
    ]


async def named(
    sessions: Sessions,
    actor: Actor,
    name: str,
    *,
    now: datetime,
    only: frozenset[uuid.UUID] | None = None,
    shown: Mapping[uuid.UUID, str] | None = None,
    quiet: bool = False,
) -> Entry | Refused:
    """The connection the reader names, by handle, else by a name only one has. Only what they
    see is searched, so nobody learns of one they do not reach; `only` is `listing`'s, and in a
    room a hidden one gets the same answer as one that does not exist. `quiet`: people from
    outside may read the answer, so a name of none and one of several get one answer. A card and
    the call it approves both find it here."""
    entries = await listing(sessions, actor, now=now, only=only, shown=shown)
    found = pick(entries, name, missing=UNKNOWN if only is None else PRIVATE_ONLY)
    if quiet and isinstance(found, Refused):
        return Refused(NOT_CLEAR)
    if found == Refused(UNKNOWN):
        return Refused(await unread_note(sessions, actor, now=now) or UNKNOWN)
    return found


async def unread_note(sessions: Sessions, actor: Actor, *, now: datetime) -> str | None:
    """What to say where `listing` may lack connections because the reader's Spaces can't be
    read for now. An admin's list lacks none."""
    if actor.admin or not (await reached(sessions, actor.person, now=now)).spaces_unread:
        return None
    return SPACES_UNREAD


def _asked_note(conn: ConnectionRow, *outcomes: object) -> str | None:
    """Why the server could not be asked, from the first answer that says so."""
    for outcome in outcomes:
        if isinstance(outcome, NeedsSignIn):
            return f"Sign in to {conn.name} first."
        if isinstance(outcome, Refused):
            return outcome.text
    return None


def _usable_tools(
    reach: Reach,
    rows: list[ConnectionToolRow],
    offered: list[Offered] | NeedsSignIn | Refused,
) -> list[ConnectionToolRow]:
    """The tool rows someone who does not manage the connection may see: those offered to them
    now, or, where the server was not asked, each they have (`review.usable`)."""
    had = review.usable(reach, rows)
    if not isinstance(offered, list):
        return had
    names = {tool.name for tool in offered}
    return [row for row in had if row.name in names]


async def _signed_in(deps: CallDeps, person: Person, conn: ConnectionRow, *, asked: bool) -> bool:
    if conn.sign_in != "person":
        return True
    if asked:
        return not isinstance(await plan_upstream(deps.upstream, person, conn), NeedsSignIn)
    # A plan renews a sign-in near its end, which is a use of it.
    async with deps.upstream.sessions() as session:
        token = await get_connector_token(
            session,
            tenant_id=person.tenant_id,
            account_id=person.account_id,
            agent_id=conn.id,
            server_url=conn.url,
        )
    return token is not None


async def detail(
    deps: CallDeps,
    actor: Actor,
    connection_id: uuid.UUID,
    *,
    in_room: bool = False,
    unasked: str | None = None,
) -> Detail | None:
    """One connection's screen, or None when there is none or the reader neither manages nor
    reaches it. Where the reader reaches it the server is asked first, so tools, skills and
    knowledge are fresh; where it cannot answer, they stay as last noted and `note` says why.
    Whoever does not reach it, or has not said yes to it, has nothing asked for them: who manages
    it sees its tools as last noted, anyone else none. An agent is no manager: it sees none.
    A company data server is asked by the MCP service alone: any other process shows it as last
    noted, with no `note`, as nothing is wrong.

    An agent that shows it `in_room` shows what anyone there may see. `unasked` says why it may
    not use the connection now: then the server is not asked either, and `note` says that."""
    sessions, person, now = deps.upstream.sessions, actor.person, deps.upstream.clock()
    async with sessions() as session:
        conn = await store.get_connection(
            session, tenant_id=person.tenant_id, connection_id=connection_id
        )
    if conn is None:
        return None
    manage = manages(actor, conn) and not in_room
    reach = next(
        (r for r in await reachable(sessions, person, now=now) if r.connection.id == conn.id), None
    )
    if reach is None and not manage:
        return None

    offered: list[Offered] | NeedsSignIn | Refused = Refused("")
    visible: list[SkillEntry] | NeedsSignIn | Refused = Refused("")
    knowledge: list[tuple[str, str]] | NeedsSignIn | Refused = Refused("")
    note = None if unasked is None else (NOT_SHARED if reach is None else unasked)
    if not asked_here(deps.upstream, conn):
        pass
    elif reach is not None and not reach.needs_yes and unasked is None:
        offered, visible, knowledge = await asyncio.gather(
            calls.list_tools(deps, person, reach),
            skills_knowledge.list_skills(deps, person, reach),
            skills_knowledge.list_knowledge(deps, person, reach),
        )
        note = _asked_note(conn, offered, visible, knowledge)
    signed_in = await _signed_in(deps, person, conn, asked=unasked is None)

    async with sessions() as session:
        tenant_id = conn.tenant_id
        shares = await list_shares(session, tenant_id=tenant_id)
        rows = await store.list_tools(session, tenant_id=tenant_id, connection_id=conn.id)
        tools = within(deps.upstream.identity, conn, rows)
    return Detail(
        entry=_entry(actor, conn, shares, manage, reach),
        signed_in=signed_in,
        tools=()
        if unasked is not None
        else tuple(tools if reach is None or manage else _usable_tools(reach, tools, offered)),
        skills=tuple(visible) if isinstance(visible, list) else (),
        knowledge=tuple(knowledge) if isinstance(knowledge, list) else (),
        can_edit=manage,
        can_resume=conn.paused and may_resume(actor, conn),
        can_set_tools=actor.admin,
        can_stop=reach is not None
        and not (reach.needs_yes or conn.preapproved or conn.sign_in == "person")
        and conn.added_by != person.account_id,
        note=note,
    )


@dataclass(frozen=True, slots=True)
class AudienceOptions:
    """Who a share may name: people as (account, name), and Spaces as (id, name). `everyone`:
    whether the reader may share with everyone and Spaces, as only the team may."""

    people: tuple[tuple[uuid.UUID, str], ...]
    spaces: tuple[tuple[uuid.UUID, str], ...]
    everyone: bool = True


async def audience_options(
    sessions: Sessions, actor: Actor, *, query: str, limit: int, now: datetime
) -> AudienceOptions:
    """The people Daimon knows in the workspace (those who joined the web app and those it
    has met in chat, by the name each is known by) and the Spaces whose name contains
    `query`. An admin sees every Space, anyone else the Spaces they belong to."""
    tenant_id = actor.person.tenant_id
    needle = query.strip()
    async with sessions() as session:
        web = await list_people(session, tenant_id=tenant_id, limit=limit, search=needle or None)
        synced = tenant_id in await list_synced(session, tenant_ids=[tenant_id])
        chat = await search_account_names(
            session, tenant_id=tenant_id, query=needle, members_only=synced, limit=limit
        )
        named = (await space_ids(session, tenant_id=tenant_id)).named
        everyone = await may_share_widely(session, actor)
    visitors = {p.account_id for p in web if p.kind == "visitor"}
    people = {p.account_id: p.display_name for p in web if p.kind != "visitor"}
    for account, name in chat.items():
        if account not in visitors:
            people.setdefault(account, name)
    belong = None if actor.admin else await spaces_of(sessions, actor.person, now)
    return AudienceOptions(
        people=tuple(people.items())[:limit],
        spaces=tuple(
            (id_, name)
            for name, id_ in named.items()
            if everyone and needle.lower() in name.lower() and (belong is None or id_ in belong)
        ),
        everyone=everyone,
    )


@dataclass(frozen=True, slots=True)
class AgentShares:
    """Who an agent is shared with. `refusal` says in plain words why
    this agent cannot be shared, None when it can."""

    shares: tuple[ShareRow, ...]
    refusal: str | None


async def agent_shares(
    sessions: Sessions, tenant_id: uuid.UUID, agent: BetaManagedAgentsAgent
) -> AgentShares:
    """One agent's shares. The caller has checked the reader may change the agent."""
    held_by = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id)
    async with sessions() as session:
        refusal = await agent_share_refusal(session, tenant_id, agent)
        shares = await store.list_shares(session, tenant_id=tenant_id)
    return AgentShares(tuple(s for s in shares if s.agent_id == held_by), refusal)


__all__ = [
    "AgentShares",
    "AudienceOptions",
    "Detail",
    "Entry",
    "agent_shares",
    "audience_options",
    "detail",
    "listing",
]
