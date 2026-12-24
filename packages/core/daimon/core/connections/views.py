"""What a person sees of connections: a list, and one connection's screen.

The web routes and the chat tools both read through here, so they show the same facts. These
only read: every change goes through `requests`. Who sees what is decided here once. An admin
sees every connection of the workspace, anyone else the ones they reach (`access.reachable`).
Only someone who manages a connection sees its shares, every tool and skill with its state,
and the agents that hold it.
"""

from __future__ import annotations

import asyncio
import uuid
from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from typing import get_args

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.connections import calls
from daimon.core.connections.access import reachable, shareable_agent, spaces_of
from daimon.core.connections.agent_use import PRIVATE_ONLY, UNKNOWN, pick
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.model import (
    Actor,
    Changes,
    Offered,
    Person,
    Refused,
    manages,
    may_resume,
    tool_permission,
)
from daimon.core.connections.requests import ConnectionStatus, status
from daimon.core.connections.review import INSTRUCTIONS
from daimon.core.connections.signing import DirectCallRefused, direct_claims
from daimon.core.connections.upstream import NeedsSignIn, plan_upstream
from daimon.core.connections.upstream import Refused as Unreached
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_skills.manifest import SkillEntry
from daimon.core.stores import connections as store
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.connection_requests import inbox_requests
from daimon.core.stores.connections import (
    ConnectionRow,
    ConnectionSkillRow,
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


@dataclass(frozen=True, slots=True)
class Entry:
    """One connection in a list. `shares` (waiting and approved) is empty unless the reader
    manages it; `mine` is whether the reader added it."""

    connection: ConnectionRow
    status: ConnectionStatus
    shares: tuple[ShareRow, ...]
    mine: bool

    @property
    def handle(self) -> str:
        return self.connection.key

    @property
    def names(self) -> tuple[str, ...]:
        return (self.connection.name, self.connection.key)


@dataclass(frozen=True, slots=True)
class Detail:
    """One connection's screen. `requested_changes` is what an open request asks the changes
    setting to become. `signed_in` is False only where the reader's own sign-in is missing.
    `knowledge` is (name, address) pairs, empty where the server was not asked or did not
    answer. `note` says, in plain words, why what is shown may be out of date."""

    entry: Entry
    requested_changes: Changes | None
    signed_in: bool
    tools: tuple[ConnectionToolRow, ...]
    skills: tuple[ConnectionSkillRow, ...]
    knowledge: tuple[tuple[str, str], ...]
    agents: tuple[str, ...]
    can_edit: bool
    can_resume: bool
    can_review: bool
    note: str | None


def _entry(
    actor: Actor,
    conn: ConnectionRow,
    shares: list[ShareRow],
    tools: list[ConnectionToolRow],
    skills: list[ConnectionSkillRow],
    managed: bool,
) -> Entry:
    own = tuple(s for s in shares if s.connection_id == conn.id)
    # Whoever only reaches a connection can use it: review and waiting are not theirs to see.
    state = status(conn, shares, tools, skills)
    return Entry(
        conn,
        state if managed or state == "paused" else "ready",
        own if managed else (),
        conn.added_by == actor.person.account_id,
    )


async def listing(
    sessions: Sessions,
    actor: Actor,
    *,
    now: datetime,
    only: frozenset[uuid.UUID] | None = None,
    managed: bool = False,
) -> list[Entry]:
    """The connections the reader sees, in the workspace's order: all of them for an admin,
    otherwise those they reach, and with `managed` those they only manage. `only` is what a
    room may hear of (`agent_use.shown_in`), each as anyone who only reaches it sees it."""
    person = actor.person
    reach = only
    if only is None and not actor.admin:
        reach = {r.connection.id for r in await reachable(sessions, person, now=now)}
    async with sessions() as session:
        connections = await store.list_connections(session, tenant_id=person.tenant_id)
        shares = await store.list_shares(session, tenant_id=person.tenant_id)
        entries: list[Entry] = []
        for conn in connections:
            own = managed and only is None and conn.added_by == person.account_id
            if (reach is not None and conn.id not in reach and not own) or not (
                only is None or conn.id in only
            ):
                continue
            tools = await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
            skills = await store.list_skills(
                session, tenant_id=conn.tenant_id, connection_id=conn.id
            )
            theirs = only is None and manages(actor, conn)
            entries.append(_entry(actor, conn, shares, tools, skills, theirs))
    return entries


async def named(
    sessions: Sessions,
    actor: Actor,
    name: str,
    *,
    now: datetime,
    only: frozenset[uuid.UUID] | None = None,
) -> Entry | Refused:
    """The connection the reader names, by handle, else by a name only one has. Only what they
    see is searched, so nobody learns of one they do not reach; `only` is `listing`'s, and in a
    room a hidden one gets the same answer as one that does not exist. One the reader manages
    only as an agent's (`for_agents`) is found too. A card and the call it
    approves both find it here."""
    entries = await listing(sessions, actor, now=now, only=only, managed=True)
    return pick(entries, name, missing=UNKNOWN if only is None else PRIVATE_ONLY)


def _asked_note(conn: ConnectionRow, *outcomes: object) -> str | None:
    """Why the server could not be asked, from the first answer that says so."""
    for outcome in outcomes:
        if isinstance(outcome, NeedsSignIn):
            return f"Sign in to {conn.name} first."
        if isinstance(outcome, Unreached):
            return outcome.text
    return None


def _usable_tools(
    conn: ConnectionRow,
    rows: list[ConnectionToolRow],
    offered: list[Offered] | NeedsSignIn | Unreached,
) -> list[ConnectionToolRow]:
    """The tool rows someone who does not manage the connection may see: the wordings offered
    to them now, or, where the server was not asked, each tool approved and not held to reads,
    without its description where it has more than one wording (another person's wording is
    not theirs to read)."""
    if isinstance(offered, list):
        worded = {(tool.name, tool.digest) for tool in offered}
        return [row for row in rows if (row.name, row.digest) in worded]
    if conn.paused:
        return []
    wordings = Counter(row.name for row in rows)
    usable: dict[str, ConnectionToolRow] = {}
    for row in rows:
        if (
            row.state == "approved"
            and row.name != INSTRUCTIONS
            and row.kind is not None
            and tool_permission(conn.changes, row.kind) != "disabled"
        ):
            one = wordings[row.name] == 1
            usable.setdefault(row.name, row if one else row.model_copy(update={"snapshot": {}}))
    return list(usable.values())


def _usable_skills(
    conn: ConnectionRow,
    rows: list[ConnectionSkillRow],
    visible: list[SkillEntry] | NeedsSignIn | Unreached,
) -> list[ConnectionSkillRow]:
    """`_usable_tools` for skills."""
    if isinstance(visible, list):
        uris = {skill.uri for skill in visible}
        return [row for row in rows if row.uri in uris]
    if conn.paused:
        return []
    return [row for row in rows if conn.skills == "free" or row.state == "approved"]


async def _requested_changes(
    session: AsyncSession, conn: ConnectionRow, now: datetime
) -> Changes | None:
    for request in await inbox_requests(session, tenant_id=conn.tenant_id, decided_since=now):
        wanted = request.payload.get("changes")
        if (
            request.state == "open"
            and request.kind == "changes"
            and request.connection_id == conn.id
            and wanted in get_args(Changes)
        ):
            return wanted
    return None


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
    An admin who does not reach it sees them as last noted, and the server is not asked.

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

    offered: list[Offered] | NeedsSignIn | Unreached = Unreached("")
    visible: list[SkillEntry] | NeedsSignIn | Unreached = Unreached("")
    knowledge: list[tuple[str, str]] | NeedsSignIn | Unreached = Unreached("")
    note = None if reach is None else unasked
    if reach is not None and unasked is None:
        offered, visible, knowledge = await asyncio.gather(
            calls.list_tools(deps, person, reach),
            calls.list_skills(deps, person, reach),
            calls.list_knowledge(deps, person, reach),
        )
        note = _asked_note(conn, offered, visible, knowledge)
    signed_in = await _signed_in(deps, person, conn, asked=unasked is None)

    async with sessions() as session:
        tenant_id = conn.tenant_id
        shares = await store.list_shares(session, tenant_id=tenant_id)
        tools = await store.list_tools(session, tenant_id=tenant_id, connection_id=conn.id)
        skills = await store.list_skills(session, tenant_id=tenant_id, connection_id=conn.id)
        held = await store.list_agents(session, tenant_id=tenant_id, connection_id=conn.id)
        requested = None if in_room else await _requested_changes(session, conn, now)
    shared = any(s.connection_id == conn.id and s.state == "approved" for s in shares)
    return Detail(
        entry=_entry(actor, conn, shares, tools, skills, manage),
        requested_changes=requested,
        signed_in=signed_in,
        tools=tuple(tools if manage else _usable_tools(conn, tools, offered)),
        skills=tuple(skills if manage else _usable_skills(conn, skills, visible)),
        knowledge=tuple(knowledge) if isinstance(knowledge, list) else (),
        agents=tuple(row.agent_id for row in held) if manage else (),
        can_edit=manage,
        can_resume=conn.paused and may_resume(actor, conn, shared=shared),
        can_review=actor.admin,
        note=note,
    )


def signed_servers(deps: CallDeps, actor: Actor) -> tuple[str, ...]:
    """The operator's signed servers this admin may pick for a connection; none for anyone
    else. A server shows only where the operator opened it to direct calls from the admin's
    workspace."""
    if not actor.admin:
        return ()
    found: list[str] = []
    for server in deps.upstream.identity.ordinary_servers:
        try:
            direct_claims(server, actor.person)
        except DirectCallRefused:
            continue
        found.append(server.name)
    return tuple(found)


@dataclass(frozen=True, slots=True)
class AudienceOptions:
    """Who a share may name: people as (account, name), and Spaces as (id, name)."""

    people: tuple[tuple[uuid.UUID, str], ...]
    spaces: tuple[tuple[uuid.UUID, str], ...]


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
            if needle.lower() in name.lower() and (belong is None or id_ in belong)
        ),
    )


@dataclass(frozen=True, slots=True)
class AgentShares:
    """Who an agent is shared with, waiting and approved. `refusal` says in plain words why
    this agent cannot be shared, None when it can."""

    shares: tuple[ShareRow, ...]
    refusal: str | None


async def agent_shares(
    sessions: Sessions, tenant_id: uuid.UUID, agent: BetaManagedAgentsAgent
) -> AgentShares:
    """One agent's shares. The caller has checked the reader may change the agent."""
    held_by = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id)
    async with sessions() as session:
        policy = await load_access_policy(session, tenant_id=tenant_id)
        shares = await store.list_shares(session, tenant_id=tenant_id)
    return AgentShares(
        tuple(s for s in shares if s.agent_id == held_by), shareable_agent(policy, agent)
    )


__all__ = [
    "AgentShares",
    "AudienceOptions",
    "Detail",
    "Entry",
    "agent_shares",
    "audience_options",
    "detail",
    "listing",
    "signed_servers",
]
