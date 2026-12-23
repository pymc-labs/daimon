"""Every change to a connection, with the approval rules.

Each function takes an `Actor` and answers with an outcome a route or a chat tool can show:
`Done`, `Waiting` (an admin has to decide), `Refused` (plain words ending in what to do), or for
a decision `Decided`. A person who adds a connection manages it, and so do admins. Anything
that widens who can reach a connection or what it may do needs an admin; the same change by
anyone else opens one request. Tightening, pausing and unsharing apply at once.

A change that alters what an agent is given ends with `agents.sync`.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Collection
from datetime import datetime
from typing import Any, Final, Literal

import structlog
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.connections import agents, inbox
from daimon.core.connections.access import shareable_agent
from daimon.core.connections.model import (
    ADMIN_ONLY,
    NOT_YOURS,
    Actor,
    Audience,
    Changes,
    Decided,
    Deps,
    Done,
    Outcome,
    Refused,
    SignIn,
    SkillsMode,
    Waiting,
    manages,
    may_resume,
)
from daimon.core.connections.signing import DirectCallRefused, direct_claims
from daimon.core.connector_relay import relay_url as connector_url
from daimon.core.defaults.ma_index import find_agent_by_derived_uuid
from daimon.core.defaults.mcp_merge import get_reserved_mcp_rejection
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_connection_names import DOOR_CONNECTION_REFUSAL, adds_or_repoints_door
from daimon.core.mcp_identity import relay_url
from daimon.core.mcp_oauth.urls import McpUrlError, assert_public_https_url
from daimon.core.mcp_server_url import same_receiver_endpoint
from daimon.core.stores import connection_consents
from daimon.core.stores import connection_requests as queue
from daimon.core.stores import connections as store
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.accounts import get_account
from daimon.core.stores.connection_requests import ConnectionRequestRow
from daimon.core.stores.connections import (
    ConnectionRow,
    ConnectionSkillRow,
    ConnectionTaken,
    ConnectionToolRow,
    ShareRow,
)
from daimon.core.stores.connector_tokens import delete_connector_tokens_for_agent
from daimon.core.stores.identity import list_principals_by_external_ids, platform_external_ids
from daimon.core.stores.spaces import space_ids
from daimon.core.tool_safety import get_mcp_server_name_rejection
from sqlalchemy.ext.asyncio import AsyncSession

log = structlog.get_logger(__name__)

ConnectionStatus = Literal["ready", "waiting", "review", "paused"]
ToolChoice = Literal["read", "change", "off"]

_ASK_ADMIN: Final = "Ask an admin."
_DECIDED: Final = "Someone already decided this. Nothing changed."
_LOOSENESS: Final[dict[Changes, int]] = {"reads": 0, "ask": 1, "allowed": 2}


def status(
    conn: ConnectionRow,
    shares: list[ShareRow],
    tools: list[ConnectionToolRow],
    skills: list[ConnectionSkillRow],
) -> ConnectionStatus:
    """What a list shows for a connection: paused; else waiting while a share waits; else
    review while a tool or skill of a shared connection waits; else ready."""
    if conn.paused:
        return "paused"
    own = [s for s in shares if s.connection_id == conn.id]
    if any(s.state == "pending" for s in own):
        return "waiting"
    shared = any(s.state == "approved" for s in own)
    waiting = any(t.state == "waiting" for t in tools) or (
        conn.skills == "review" and any(s.state == "waiting" for s in skills)
    )
    return "review" if shared and waiting else "ready"


def _slug(name: str, taken: set[str]) -> str:
    base = re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")[:26].strip("-") or "connection"
    key, number = base, 2
    while key in taken:
        key, number = f"{base}-{number}", number + 1
    return key


async def _connection(
    session: AsyncSession, actor: Actor, connection_id: uuid.UUID
) -> ConnectionRow | None:
    return await store.get_connection(
        session, tenant_id=actor.person.tenant_id, connection_id=connection_id
    )


async def _synced(deps: Deps, conn: ConnectionRow, text: str = "") -> Done:
    unsynced = await agents.sync(deps, conn.tenant_id, conn.id)
    return Done(text, unsynced=unsynced)


def _is_door(deps: Deps, key: str, url: str) -> bool:
    """A connection under a door's name, or at a door's own address or either relay address
    (identity or connector). A door is reserved for its receiver, so no connection stands in
    for it."""
    doors = deps.identity.doors
    addresses = [door.url for door in doors]
    if (root := deps.public_url) is not None:
        addresses += [url(root, door.name) for door in doors for url in (relay_url, connector_url)]
    return adds_or_repoints_door((), [(key, url)], deps.identity.door_names) or any(
        same_receiver_endpoint(url, address) is not False for address in addresses
    )


async def add(
    deps: Deps,
    actor: Actor,
    *,
    name: str,
    sign_in: SignIn,
    url: str | None = None,
    signed_server: str | None = None,
) -> Outcome:
    """Add a connection. Anyone may add one that needs no sign-in, a shared key or a personal
    sign-in, at a public https address. Only an admin adds a signed connection, which
    names an operator's server and takes its address: any `url` given with it is ignored."""
    if not name.strip():
        return Refused("Give the connection a name.")
    if sign_in == "signed":
        if not actor.admin:
            return Refused("Only an admin can add this kind of connection. Ask an admin.")
        entry = next((s for s in deps.identity.ordinary_servers if s.name == signed_server), None)
        if entry is None:
            return Refused("This server is not set up for connections. Ask whoever runs Daimon.")
        try:
            direct_claims(entry, actor.person)
        except DirectCallRefused as err:
            return Refused(str(err))
        url = entry.url
    else:
        signed_server = None
        url = url or ""
        try:
            assert_public_https_url(url, what="address")
        except McpUrlError:
            return Refused(
                "Use the public https address of the server, such as https://example.com/mcp."
            )
    async with deps.sessions.begin() as session:
        taken = {
            c.key for c in await store.list_connections(session, tenant_id=actor.person.tenant_id)
        }
        key = _slug(name, taken)
        if get_mcp_server_name_rejection(key) or get_reserved_mcp_rejection(
            server_name=key, url=url, public_url=deps.public_url
        ):
            return Refused("This name or address is kept for Daimon itself. Choose another.")
        if _is_door(deps, key, url):
            return Refused(DOOR_CONNECTION_REFUSAL)
        try:
            conn = await store.create_connection(
                session,
                tenant_id=actor.person.tenant_id,
                key=key,
                name=name.strip(),
                url=url,
                sign_in=sign_in,
                signed_server=signed_server,
                added_by=actor.person.account_id,
            )
        except ConnectionTaken as err:
            if err.field == "url":
                return Refused(
                    "This server is already added. Ask an admin to share the existing connection."
                )
            return Refused("Another connection took this name just now. Add it again.")
    return Done(f"{conn.name} is added.", connection=conn)


async def _waiting_tools(session: AsyncSession, conn: ConnectionRow) -> dict[str, str]:
    """Each waiting wording by its digest, with its tool's name, as a first share request
    names them."""
    tools = await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    return {t.digest: t.name for t in tools if t.state == "waiting"}


async def _approve_wording(
    session: AsyncSession,
    conn: ConnectionRow,
    tool: ConnectionToolRow,
    by: uuid.UUID,
    now: datetime,
) -> None:
    """Approve one waiting wording with the tool's kind, or, for a tool not yet decided,
    its suggested kind."""
    await store.set_tool(
        session,
        tenant_id=conn.tenant_id,
        connection_id=conn.id,
        name=tool.name,
        state="approved",
        kind=tool.kind or tool.suggested,
        by=by,
        now=now,
        digest=tool.digest,
    )


async def _first_share_effects(
    session: AsyncSession,
    conn: ConnectionRow,
    *,
    named: dict[str, str],
    skills: SkillsMode | None,
    by: uuid.UUID,
    now: datetime,
) -> list[ConnectionToolRow]:
    """A connection's first share approves the waiting wordings `named` (by digest) by
    their suggested kind, sets the skills mode an admin chose, and marks the connection
    reviewed, so no later share approves a tool. A waiting tool it did not name gets a
    request of its own. Returns the tools it approved."""
    waiting = [
        tool
        for tool in await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
        if tool.state == "waiting"
    ]
    approved = [tool for tool in waiting if tool.digest in named]
    if unnamed := {tool.digest: tool.name for tool in waiting if tool not in approved}:
        await queue.open_request(
            session,
            tenant_id=conn.tenant_id,
            kind="tools",
            connection_id=conn.id,
            payload={"tools": unnamed},
            requested_by=None,
        )
    for tool in approved:
        await _approve_wording(session, conn, tool, by, now)
    await store.mark_reviewed(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    if skills is not None:
        await store.set_skills_mode(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, skills=skills
        )
    return approved


async def _has_approved_share(session: AsyncSession, conn: ConnectionRow) -> bool:
    return any(
        s.state == "approved" and s.connection_id == conn.id
        for s in await store.list_shares(session, tenant_id=conn.tenant_id)
    )


async def _audience_problem(
    deps: Deps,
    tenant_id: uuid.UUID,
    audience: Audience,
    person_id: uuid.UUID | None,
    space_id: uuid.UUID | None,
) -> str | None:
    """A share names someone of this workspace: an account of it, or one of its named Spaces."""
    problem = "Choose who to share with."
    if (audience == "person") != (person_id is not None) or (audience == "space") != (
        space_id is not None
    ):
        return problem
    async with deps.sessions() as session:
        if person_id is not None:
            account = await get_account(session, person_id)
            if account is None or account.tenant_id != tenant_id:
                return problem
        if space_id is not None:
            named = (await space_ids(session, tenant_id=tenant_id)).named
            if space_id not in named.values():
                return problem
    return None


async def _ask(
    session: AsyncSession,
    actor: Actor,
    *,
    kind: Literal["share", "changes"],
    connection_id: uuid.UUID | None,
    share_id: uuid.UUID | None = None,
    payload: dict[str, Any],
) -> Waiting:
    return Waiting(
        await queue.open_request(
            session,
            tenant_id=actor.person.tenant_id,
            kind=kind,
            connection_id=connection_id,
            share_id=share_id,
            payload=payload,
            requested_by=actor.person.account_id,
            requester_platform=actor.person.platform,
            requester_platform_user_id=actor.person.platform_user_id,
        )
    )


async def share(
    deps: Deps,
    actor: Actor,
    connection_id: uuid.UUID,
    *,
    audience: Audience,
    person_id: uuid.UUID | None = None,
    space_id: uuid.UUID | None = None,
    skills: SkillsMode | None = None,
) -> Outcome:
    """Share a connection with one person, everyone or a Space. An admin's own share applies
    at once; while no tool of the connection was reviewed, it also approves the waiting tools
    by their suggested kind, says which, and sets `skills`. From anyone else it opens a
    request, which names those tools then."""
    problem = await _audience_problem(deps, actor.person.tenant_id, audience, person_id, space_id)
    if problem is not None:
        return Refused(problem)
    if skills is not None and not actor.admin:
        return Refused(ADMIN_ONLY)
    now, me = deps.clock(), actor.person.account_id
    async with deps.sessions.begin() as session:
        conn = await _connection(session, actor, connection_id)
        if conn is None:
            return Refused(agents.GONE)
        if not manages(actor, conn):
            return Refused(NOT_YOURS)
        if audience == "person" and person_id == conn.added_by:
            return Refused(f"The person who added {conn.name} already reaches it.")
        first = not conn.reviewed
        row = await store.add_share(
            session,
            tenant_id=conn.tenant_id,
            connection_id=conn.id,
            audience=audience,
            person_id=person_id,
            space_id=space_id,
            state="approved" if actor.admin else "pending",
            requested_by=me,
            decided_by=me if actor.admin else None,
            now=now,
        )
        if not actor.admin:
            if row.state == "approved":
                return Done("Already shared.", share=row)
            payload: dict[str, Any] = (
                {"tools": await _waiting_tools(session, conn)} if first else {}
            )
            return await _ask(
                session,
                actor,
                kind="share",
                connection_id=conn.id,
                share_id=row.id,
                payload=payload,
            )
        if row.state == "pending":
            row = (
                await store.approve_share(
                    session, tenant_id=conn.tenant_id, share_id=row.id, by=me, now=now
                )
                or row
            )
            await queue.approve_open(
                session,
                tenant_id=conn.tenant_id,
                kind="share",
                connection_id=conn.id,
                share_id=row.id,
                by=me,
                now=now,
            )
        approved = (
            await _first_share_effects(
                session,
                conn,
                named=await _waiting_tools(session, conn),
                skills=skills,
                by=me,
                now=now,
            )
            if first
            else []
        )
    text = f"Shared. Tools approved: {inbox.tool_list(approved)}." if approved else "Shared."
    done = await _synced(deps, conn, text) if first else Done(text)
    return Done(done.text, share=row, unsynced=done.unsynced)


async def unshare(deps: Deps, actor: Actor, share_id: uuid.UUID) -> Outcome:
    """Stop sharing a connection. Applies at once."""
    async with deps.sessions.begin() as session:
        row = await store.get_share(session, tenant_id=actor.person.tenant_id, share_id=share_id)
        conn = (
            await _connection(session, actor, row.connection_id)
            if row is not None and row.connection_id is not None
            else None
        )
        if row is None or conn is None:
            return Refused("This share is gone. Nothing changed.")
        if not manages(actor, conn):
            return Refused(NOT_YOURS)
        await store.drop_share(session, tenant_id=conn.tenant_id, share_id=row.id)
    return Done("Not shared any more.")


async def set_changes(
    deps: Deps, actor: Actor, connection_id: uuid.UUID, changes: Changes
) -> Outcome:
    """Set what the connection may change. A tighter setting applies at once. A looser one
    applies at once for an admin and otherwise waits for one."""
    async with deps.sessions.begin() as session:
        conn = await _connection(session, actor, connection_id)
        if conn is None:
            return Refused(agents.GONE)
        if not manages(actor, conn):
            return Refused(NOT_YOURS)
        if changes == conn.changes:
            return Done("Nothing to change.", connection=conn)
        if _LOOSENESS[changes] > _LOOSENESS[conn.changes] and not actor.admin:
            return await _ask(
                session,
                actor,
                kind="changes",
                connection_id=conn.id,
                payload={"changes": changes},
            )
        await store.set_changes(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, changes=changes
        )
        if actor.admin:
            await queue.approve_open(
                session,
                tenant_id=conn.tenant_id,
                kind="changes",
                connection_id=conn.id,
                payload={"changes": changes},
                by=actor.person.account_id,
                now=deps.clock(),
            )
    return await _synced(deps, conn, f"{conn.name} can now {inbox.CHANGES_WORDS[changes]}.")


async def set_skills_mode(
    deps: Deps, actor: Actor, connection_id: uuid.UUID, skills: SkillsMode
) -> Outcome:
    """Choose whether the connection's skills wait for review or are free. Admins only."""
    if not actor.admin:
        return Refused(ADMIN_ONLY)
    async with deps.sessions.begin() as session:
        conn = await _connection(session, actor, connection_id)
        if conn is None:
            return Refused(agents.GONE)
        await store.set_skills_mode(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, skills=skills
        )
    return Done("Saved.")


async def review_tool(
    deps: Deps, actor: Actor, connection_id: uuid.UUID, name: str, choice: ToolChoice
) -> Outcome:
    """An admin sets one tool, every wording of it, to read, change or off."""
    if not actor.admin:
        return Refused(ADMIN_ONLY)
    async with deps.sessions.begin() as session:
        conn = await _connection(session, actor, connection_id)
        if conn is None:
            return Refused(agents.GONE)
        found = await store.set_tool(
            session,
            tenant_id=conn.tenant_id,
            connection_id=conn.id,
            name=name,
            state="off" if choice == "off" else "approved",
            kind=None if choice == "off" else choice,
            by=actor.person.account_id,
            now=deps.clock(),
        )
        if not found:
            return Refused("This connection does not list that tool. Check its tools again.")
    return await _synced(deps, conn, "Saved.")


async def approve_skill(deps: Deps, actor: Actor, connection_id: uuid.UUID, uri: str) -> Outcome:
    """An admin approves one skill that waits."""
    if not actor.admin:
        return Refused(ADMIN_ONLY)
    async with deps.sessions.begin() as session:
        conn = await _connection(session, actor, connection_id)
        if conn is None:
            return Refused(agents.GONE)
        found = await store.set_skill(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, uri=uri, state="approved"
        )
    return Done("Approved.") if found else Refused("This connection does not list that skill.")


async def pause(deps: Deps, actor: Actor, connection_id: uuid.UUID) -> Outcome:
    """Stop all use of a connection, by agents too. The adder or an admin; applies at once."""
    return await _set_paused(deps, actor, connection_id, paused=True)


async def resume(deps: Deps, actor: Actor, connection_id: uuid.UUID) -> Outcome:
    """Turn a paused connection back on: an admin, or the adder while nothing is shared.
    There is no request for it."""
    return await _set_paused(deps, actor, connection_id, paused=False)


async def _set_paused(
    deps: Deps, actor: Actor, connection_id: uuid.UUID, *, paused: bool
) -> Outcome:
    async with deps.sessions.begin() as session:
        conn = await _connection(session, actor, connection_id)
        if conn is None:
            return Refused(agents.GONE)
        if not manages(actor, conn):
            return Refused(NOT_YOURS)
        if not paused and not may_resume(
            actor, conn, shared=await _has_approved_share(session, conn)
        ):
            return Refused(
                "This connection is shared, so only an admin can resume it. Ask an admin."
            )
        await store.set_paused(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, paused=paused
        )
    return await _synced(deps, conn, f"{conn.name} is {'paused' if paused else 'on again'}.")


#: How often a removal looks again for an agent given the connection while it ran.
_REMOVE_ROUNDS: Final = 3
_AGENTS_KEPT: Final = (
    "Could not take this connection from every agent, so nothing was removed. "
    "Try again, or ask an admin."
)


async def remove(deps: Deps, actor: Actor, connection_id: uuid.UUID) -> Outcome:
    """Remove a connection: take it from its agents, delete people's sign-ins to it, delete it.
    Nothing is deleted if an agent could not be changed."""
    async with deps.sessions() as session:
        conn = await _connection(session, actor, connection_id)
    if conn is None:
        return Refused(agents.GONE)
    if not manages(actor, conn):
        return Refused(NOT_YOURS)
    taken: set[str] = set()
    leftovers = False
    for _ in range(_REMOVE_ROUNDS):
        async with deps.sessions.begin() as session:
            # A give can record its agent while agents are being changed. Hold the row and
            # look again: one recorded before now is taken next, one after finds it gone.
            await store.lock_connection(session, tenant_id=conn.tenant_id, connection_id=conn.id)
            rows = await store.list_agents(session, tenant_id=conn.tenant_id, connection_id=conn.id)
            held = [row.agent_id for row in rows if row.agent_id not in taken]
            if not held:
                await delete_connector_tokens_for_agent(session, agent_id=conn.id)
                await store.delete_connection(
                    session, tenant_id=conn.tenant_id, connection_id=conn.id
                )
        if not held:
            leftovers |= await _taken_again(deps, conn, taken)
            return Done(
                f"{conn.name} is removed.", notice=agents.KEY_COPIES_LEFT if leftovers else ""
            )
        for agent_id in held:
            try:
                leftovers |= not await agents.detach(deps, conn, agent_id)
            except Exception as err:
                log.warning(
                    "connection.remove_blocked", agent_id=agent_id, error=type(err).__name__
                )
                return Refused(_AGENTS_KEPT)
            taken.add(agent_id)
    return Refused(_AGENTS_KEPT)


async def _taken_again(deps: Deps, conn: ConnectionRow, taken: set[str]) -> bool:
    """A give that was attaching while its agent was cleaned can end after the cleaning and
    before the removal, and keep the server. Clean each agent once more, now that a give finds
    the connection gone. True when something may be left on an agent."""
    left = False
    for agent_id in sorted(taken):
        try:
            left |= not await agents.detach(deps, conn, agent_id)
        except Exception as err:  # boundary: the connection is removed already
            log.warning(
                "connection.remove_recheck_failed", agent_id=agent_id, error=type(err).__name__
            )
            left = True
    return left


async def _agent_refusal(
    deps: Deps, tenant_id: uuid.UUID, agent: BetaManagedAgentsAgent
) -> str | None:
    async with deps.sessions() as session:
        policy = await load_access_policy(session, tenant_id=tenant_id)
    return shareable_agent(policy, agent)


async def share_agent(
    deps: Deps,
    actor: Actor,
    agent: BetaManagedAgentsAgent,
    *,
    audience: Audience,
    person_id: uuid.UUID | None = None,
    space_id: uuid.UUID | None = None,
) -> Outcome:
    """Share a Daimon agent so a person can use it from their coding tool: at once for an
    admin, as a request for anyone else. The caller has checked the actor may edit the agent."""
    problem = await _audience_problem(deps, actor.person.tenant_id, audience, person_id, space_id)
    if problem is not None:
        return Refused(problem)
    if (refusal := await _agent_refusal(deps, actor.person.tenant_id, agent)) is not None:
        return Refused(refusal)
    me = actor.person.account_id
    if actor.admin and person_id == me:
        return Refused("You already see every agent from your coding tool.")
    async with deps.sessions.begin() as session:
        row = await store.add_share(
            session,
            tenant_id=actor.person.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=actor.person.tenant_id, ma_agent_id=agent.id),
            audience=audience,
            person_id=person_id,
            space_id=space_id,
            state="approved" if actor.admin else "pending",
            requested_by=me,
            decided_by=me if actor.admin else None,
            now=deps.clock(),
        )
        if actor.admin and row.state == "pending":
            row = (
                await store.approve_share(
                    session, tenant_id=row.tenant_id, share_id=row.id, by=me, now=deps.clock()
                )
                or row
            )
            await queue.approve_open(
                session,
                tenant_id=row.tenant_id,
                kind="share",
                connection_id=None,
                share_id=row.id,
                by=me,
                now=deps.clock(),
            )
        if row.state == "approved":
            return Done("Shared.", share=row)
        return await _ask(
            session,
            actor,
            kind="share",
            connection_id=None,
            share_id=row.id,
            payload={"agent": agent.name},
        )


async def unshare_agent(
    deps: Deps, actor: Actor, agent: BetaManagedAgentsAgent, share_id: uuid.UUID
) -> Outcome:
    """Stop sharing an agent. Applies at once."""
    tenant_id = actor.person.tenant_id
    async with deps.sessions.begin() as session:
        row = await store.get_share(session, tenant_id=tenant_id, share_id=share_id)
        if row is None or row.agent_id != derive_agent_uuid(
            tenant_id=tenant_id, ma_agent_id=agent.id
        ):
            return Refused("This share is gone. Nothing changed.")
        await store.drop_share(session, tenant_id=tenant_id, share_id=row.id)
    return Done("Not shared any more.")


async def decide(
    deps: Deps,
    actor: Actor,
    request_id: uuid.UUID,
    *,
    approve: bool,
    skills: SkillsMode | None = None,
) -> Decided | Refused:
    """An admin decides a request. The request row is locked, so two admins who press together
    get one decision. `skills` is the mode chosen with a connection's first approved share."""
    if not actor.admin:
        return Refused(ADMIN_ONLY)
    tenant_id, me, now = actor.person.tenant_id, actor.person.account_id, deps.clock()
    if approve and (refusal := await _agent_share_refusal(deps, tenant_id, request_id)):
        return Refused(refusal)
    sync_for: ConnectionRow | None = None
    async with deps.sessions.begin() as session:
        req = await queue.get_request(
            session, tenant_id=tenant_id, request_id=request_id, lock=True
        )
        if req is None:
            return Refused("This request is gone. Nothing changed.")
        if req.state != "open":
            return Refused(_DECIDED)
        decided = await queue.decide_request(
            session,
            tenant_id=tenant_id,
            request_id=request_id,
            state="approved" if approve else "declined",
            by=me,
            now=now,
        )
        if decided is None:
            return Refused(_DECIDED)
        conn = (
            await _connection(session, actor, req.connection_id)
            if req.connection_id is not None
            else None
        )
        sync_for = await _carry_out(
            session, req, conn, approve=approve, skills=skills, by=me, now=now
        )
    unsynced = await agents.sync(deps, tenant_id, sync_for.id) if sync_for else ()
    return Decided(decided, inbox.told(decided, inbox.name_of(decided, conn)), unsynced)


async def _agent_share_refusal(
    deps: Deps, tenant_id: uuid.UUID, request_id: uuid.UUID
) -> str | None:
    """An agent share is checked again when it is approved: the agent may have changed."""
    async with deps.sessions() as session:
        req = await queue.get_request(session, tenant_id=tenant_id, request_id=request_id)
        row = (
            await store.get_share(session, tenant_id=tenant_id, share_id=req.share_id)
            if req is not None and req.share_id is not None
            else None
        )
    if row is None or row.agent_id is None:
        return None
    agent = await find_agent_by_derived_uuid(
        deps.client, tenant_id=tenant_id, agent_id=row.agent_id, records=deps.sessions
    )
    if agent is None:
        return "This agent is gone. Decline the request."
    return await _agent_refusal(deps, tenant_id, agent)


async def _carry_out(
    session: AsyncSession,
    req: ConnectionRequestRow,
    conn: ConnectionRow | None,
    *,
    approve: bool,
    skills: SkillsMode | None,
    by: uuid.UUID,
    now: datetime,
) -> ConnectionRow | None:
    """Apply (or drop) what the request asks. Returns the connection whose agents must be
    synced, if any."""
    tenant_id = req.tenant_id
    match req.kind:
        case "share":
            assert req.share_id is not None, "an open share request names its share"
            if not approve:
                await store.drop_share(session, tenant_id=tenant_id, share_id=req.share_id)
                return None
            await store.approve_share(
                session, tenant_id=tenant_id, share_id=req.share_id, by=by, now=now
            )
            if conn is None or conn.reviewed:
                return None
            named = inbox.named(req, "tools")
            await _first_share_effects(session, conn, named=named, skills=skills, by=by, now=now)
            return conn
        case "changes":
            assert conn is not None, "a changes request names its connection"
            wanted = req.payload.get("changes")
            if not approve or wanted not in _LOOSENESS:
                return None
            await store.set_changes(
                session, tenant_id=tenant_id, connection_id=conn.id, changes=wanted
            )
            return conn
        case "tools":
            assert conn is not None, "a tools request names its connection"
            if not approve:
                return None
            shown = inbox.named(req, "tools")
            for tool in await store.list_tools(session, tenant_id=tenant_id, connection_id=conn.id):
                if tool.state == "waiting" and tool.digest in shown:
                    await _approve_wording(session, conn, tool, by, now)
            return conn
        case "skills":
            assert conn is not None, "a skills request names its connection"
            if not approve:
                return None
            shown = inbox.named(req, "skills")
            for skill in await store.list_skills(
                session, tenant_id=tenant_id, connection_id=conn.id
            ):
                if skill.state == "waiting" and shown.get(skill.uri) == skill.digest:
                    await store.set_skill(
                        session,
                        tenant_id=tenant_id,
                        connection_id=conn.id,
                        uri=skill.uri,
                        state="approved",
                    )
            return None


async def forget_left(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, user_ids: Collection[str]
) -> None:
    """People who left a workspace lose the shares made to them there and their open requests,
    as erasure does in every workspace."""
    principals = await list_principals_by_external_ids(
        session, tenant_id=tenant_id, external_ids=user_ids
    )
    await _forget(session, tenant_id, {p.account_id for p in principals if p.platform == platform})


async def forget_absent(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, present: Collection[str]
) -> None:
    """After a full member list: whoever holds a share or an open request here and is not in
    `present` left."""
    held = {s.person_id for s in await store.list_shares(session, tenant_id=tenant_id)}
    held |= {r.requested_by for r in await queue.list_open(session, tenant_id=tenant_id)}
    users = await platform_external_ids(
        session, tenant_id=tenant_id, platform=platform, account_ids={a for a in held if a}
    )
    await _forget(session, tenant_id, {a for a, user in users.items() if user not in present})


async def _forget(session: AsyncSession, tenant_id: uuid.UUID, account_ids: set[uuid.UUID]) -> None:
    for account_id in account_ids:
        await store.delete_shares_for_account(session, account_id=account_id, tenant_id=tenant_id)
        await queue.erase_for_account(session, account_id=account_id, tenant_id=tenant_id)
        await connection_consents.delete_for_account(
            session, account_id=account_id, tenant_id=tenant_id
        )
