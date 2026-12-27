"""Every change to a connection, with the approval rules.

Each function takes an `Actor` and answers with an outcome a route or a chat tool can show:
`Done`, `Waiting` (an admin has to decide), `Refused` (plain words ending in what to do), or for
a decision `Decided`. A person who adds a connection manages it, and so do admins. Anything
that widens who can reach a connection needs an admin; the same change by anyone else opens one
request. Pausing and unsharing apply at once. Only admins say what a tool may do.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final, Literal, cast

import structlog
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.config import McpIdentitySettings
from daimon.core.connections import inbox
from daimon.core.connections.access import (
    agent_share_refusal,
    list_shares,
    set_space_entry,
    shares_of,
)
from daimon.core.connections.declared import looks_declared, mixes_alphabets, within
from daimon.core.connections.model import (
    ADMIN_ONLY,
    GONE,
    NOT_YOURS,
    Actor,
    Audience,
    Decided,
    Deps,
    Done,
    Level,
    Outcome,
    Person,
    Refused,
    SignIn,
    SkillsMode,
    Waiting,
    free_key,
    keys_missing,
    manages,
    may_resume,
)
from daimon.core.connections.moved import taken_keys
from daimon.core.connections.people import NO_SPACE_MEMBERS, SPACE_MEMBERS
from daimon.core.connections.review import INSTRUCTIONS, waiting
from daimon.core.continuity.continuation import record_input_continuation
from daimon.core.defaults.ma_index import find_agent_by_derived_uuid
from daimon.core.defaults.mcp_merge import get_reserved_mcp_rejection
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_oauth.urls import McpUrlError, assert_public_https_url
from daimon.core.mcp_server_url import same_mcp_url
from daimon.core.stores import connection_consents
from daimon.core.stores import connection_requests as queue
from daimon.core.stores import connections as store
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    PolicyBusyError,
    PolicyMovedOn,
)
from daimon.core.stores.accounts import get_account
from daimon.core.stores.connection_requests import ConnectionRequestRow, RequestKind
from daimon.core.stores.connections import (
    ConnectionRow,
    ConnectionSkillRow,
    ConnectionTaken,
    ConnectionToolRow,
    ShareRow,
)
from daimon.core.stores.connector_tokens import delete_connector_tokens_for_agent
from daimon.core.stores.domain import ChatPlatform, CredentialRequestRow
from daimon.core.stores.identity import list_principals_by_external_ids, platform_external_ids
from daimon.core.stores.security_audit import append_event
from daimon.core.stores.spaces import space_ids
from daimon.core.stores.tenants import get_tenant
from daimon.core.tool_safety import get_mcp_server_name_rejection
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

log = structlog.get_logger(__name__)

ConnectionStatus = Literal["ready", "needs_key", "waiting", "review", "paused", "withdrawn"]
NO_TOOLS: Final[Mapping[str, Level]] = {}

REQUEST_GONE: Final = "This request is gone. Nothing changed."
DECIDED: Final = "Someone already decided this. Nothing changed."
CHANGED: Final = "This changed. Look again."
SPACES_ONLY: Final = "This connection can only be shared with a Space."
_BUSY: Final = "The access settings changed at the same moment. Nothing changed. Try again."


def status(
    conn: ConnectionRow,
    shares: list[ShareRow],
    tools: list[ConnectionToolRow],
    skills: list[ConnectionSkillRow],
) -> ConnectionStatus:
    """What a list shows for a connection: withdrawn where the operator's settings name it no
    more; else paused; else needs_key where it asks for a shared key and has none; else waiting
    while a share waits; else review while a tool or skill of a shared connection waits; else
    ready. One nobody added has nobody trying it out, so what
    waits there is an admin's to review before it is shared."""
    if conn.withdrawn:
        return "withdrawn"
    if conn.paused:
        return "paused"
    if conn.sign_in == "key" and conn.key_ciphertext is None:
        return "needs_key"
    own = [s for s in shares if s.connection_id == conn.id]
    if any(s.state == "pending" for s in own):
        return "waiting"
    shared = any(s.state == "approved" for s in own)
    unchecked = any(t.level is None for t in tools) or (
        conn.skills == "review" and any(s.state == "waiting" for s in skills)
    )
    return "review" if unchecked and (shared or conn.added_by is None) else "ready"


async def _connection(
    session: AsyncSession, actor: Actor, connection_id: uuid.UUID
) -> ConnectionRow | None:
    return await store.get_connection(
        session, tenant_id=actor.person.tenant_id, connection_id=connection_id
    )


MIXED_ALPHABETS: Final = (
    "A name cannot mix alphabets, as it could pass for another server's. Use one alphabet."
)


def _address_refusal(deps: Deps, name: str, key: str, url: str) -> Refused | None:
    """No connection a person adds passes for Daimon's own, or for a server the operator
    declared. The refusal is the same, so it does not say which. A name that mixes alphabets
    could pass for one, and the refusal says so."""
    if mixes_alphabets(name):
        return Refused(MIXED_ALPHABETS)
    if (
        get_mcp_server_name_rejection(key)
        or get_reserved_mcp_rejection(server_name=key, url=url, public_url=deps.public_url)
        or looks_declared(deps.identity, deps.public_url, name=name, key=key, url=url)
    ):
        return Refused("This name or address is kept for Daimon itself. Choose another.")
    return None


def new_refusal(deps: Deps, name: str, url: str) -> Refused | None:
    """Why nobody may add a server under this name at this address, asked before it is
    contacted."""
    if not name.strip():
        return Refused("Give the connection a name.")
    try:
        assert_public_https_url(url, what="address")
    except McpUrlError:
        return Refused(
            "Use the public https address of the server, such as https://example.com/mcp."
        )
    return _address_refusal(deps, name, free_key(name, ()), url)


async def create(
    session: AsyncSession,
    deps: Deps,
    person: Person,
    *,
    name: str,
    url: str,
    sign_in: SignIn,
) -> ConnectionRow | Refused:
    """Save a new connection as `person`'s, at an address already checked."""
    key = free_key(name, await taken_keys(session, person.tenant_id))
    if (refusal := _address_refusal(deps, name, key, url)) is not None:
        return refusal
    try:
        return await store.create_connection(
            session,
            tenant_id=person.tenant_id,
            key=key,
            name=name.strip(),
            url=url,
            sign_in=sign_in,
            signed_server=None,
            added_by=person.account_id,
        )
    except ConnectionTaken:
        return Refused("Another connection took this name just now. Add it again.")


async def _added_already(session: AsyncSession, person: Person, url: str) -> ConnectionRow | None:
    """The person's own connection at this address. Their adds take turns until commit, so of
    two at the same moment the second finds the first."""
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
        {"key": f"connection_add:{person.tenant_id}:{person.account_id}"},
    )
    rows = await store.list_connections(session, tenant_id=person.tenant_id)
    own = (c for c in rows if c.added_by == person.account_id and c.signed_server is None)
    return next((c for c in own if same_mcp_url(c.url, url)), None)


async def add(
    deps: Deps, actor: Actor, *, name: str, sign_in: SignIn, url: str, once: bool = False
) -> Outcome:
    """Add a connection that needs no sign-in, a shared key or a personal sign-in, at a public
    https address. Anyone may. A signed one is the operator's to declare (`declared`). With
    `once`, one the person has at this address already is the answer."""
    if sign_in == "signed":
        return Refused("Only whoever runs Daimon can add this kind of connection. Ask them.")
    if (missing := keys_missing(deps.fernet, sign_in)) is not None:
        return Refused(missing)
    if (refusal := new_refusal(deps, name, url)) is not None:
        return refusal
    async with deps.sessions.begin() as session:
        conn = await _added_already(session, actor.person, url) if once else None
        if conn is None:
            conn = await create(session, deps, actor.person, name=name, url=url, sign_in=sign_in)
    if isinstance(conn, Refused):
        return conn
    return Done(f"{conn.name} is added.", connection=conn)


async def waiting_tools(session: AsyncSession, conn: ConnectionRow) -> list[ConnectionToolRow]:
    """The wordings of `conn` waiting for an admin, each with the level an approval gives it."""
    ids = {"tenant_id": conn.tenant_id, "connection_id": conn.id}
    return waiting(await store.list_tools(session, **ids))


def _picked(
    tools: Collection[ConnectionToolRow], levels: Mapping[str, Level]
) -> list[ConnectionToolRow]:
    """These waiting wordings, each at the level an admin picked for its tool, else the one an
    approval gives it."""
    return [t.model_copy(update={"level": levels.get(t.name, t.level)}) for t in tools]


def _by_digest(tools: Collection[ConnectionToolRow]) -> dict[str, str]:
    """Each wording by its digest, with its tool's name, as a request names them."""
    return {tool.digest: tool.name for tool in tools}


async def _approve(
    session: AsyncSession,
    conn: ConnectionRow,
    tools: Collection[ConnectionToolRow],
    by: uuid.UUID,
    now: datetime,
) -> None:
    """Give each of these waiting wordings its level, and close the request for tools once none
    waits."""
    for tool in tools:
        assert tool.level is not None, "`waiting_tools` gives each a level"
        await store.set_tool(
            session,
            tenant_id=conn.tenant_id,
            connection_id=conn.id,
            name=tool.name,
            level=tool.level,
            by=by,
            now=now,
            digest=tool.digest,
        )
    await _settle(session, conn, by=by, now=now)


async def _first_share_effects(
    session: AsyncSession,
    conn: ConnectionRow,
    *,
    named: Collection[str] | None,
    skills: SkillsMode | None,
    by: uuid.UUID,
    now: datetime,
    levels: Mapping[str, Level] = NO_TOOLS,
) -> list[ConnectionToolRow]:
    """A connection's first share approves the waiting wordings `named` (by digest; None for
    all) with the level each is to have (`levels` names the ones an admin picked), sets the
    skills mode an admin chose. Approving a tool marks the connection reviewed, so no later share
    approves one; a share that approves none leaves it unreviewed, and the adder goes on using
    its waiting tools. A waiting tool it did not name gets a request of its own. Returns the
    tools it approved."""
    tools = await waiting_tools(session, conn)
    approved = _picked([t for t in tools if named is None or t.digest in named], levels)
    taken = {tool.digest for tool in approved}
    if unnamed := [tool for tool in tools if tool.digest not in taken]:
        await queue.open_request(
            session,
            tenant_id=conn.tenant_id,
            kind="tools",
            connection_id=conn.id,
            payload={"tools": _by_digest(unnamed)},
            requested_by=None,
        )
    await _approve(session, conn, approved, by, now)
    if skills is not None:
        await store.set_skills_mode(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, skills=skills
        )
    return approved


async def _audience_problem(
    session: AsyncSession,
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
    if person_id is not None:
        account = await get_account(session, person_id)
        if account is None or account.tenant_id != tenant_id:
            return problem
    if space_id is not None:
        tenant = await get_tenant(session, tenant_id)
        if tenant is None or tenant.platform not in SPACE_MEMBERS:
            return NO_SPACE_MEMBERS
        named = (await space_ids(session, tenant_id=tenant_id)).named
        if space_id not in named.values():
            return problem
    return None


async def _ask(
    session: AsyncSession,
    actor: Actor,
    *,
    connection_id: uuid.UUID | None,
    share_id: uuid.UUID,
    payload: dict[str, Any],
) -> Waiting:
    return Waiting(
        await queue.open_request(
            session,
            tenant_id=actor.person.tenant_id,
            kind="share",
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
    seen: Collection[str] | None = None,
) -> Outcome:
    """Share a connection with one person, everyone or a Space. An admin's own share applies
    at once; while no tool of the connection was reviewed, it also approves the waiting tools
    (a read with full access, a change that asks first) and says which. From
    anyone else it opens a request, which names those tools then. An admin who saw a list of
    the waiting wordings (`seen`, by digest) is refused where another waits (`CHANGED`)."""
    async with deps.sessions.begin() as session:
        return await share_in(
            session,
            actor,
            connection_id,
            audience=audience,
            person_id=person_id,
            space_id=space_id,
            seen=seen,
            now=deps.clock(),
        )


async def _approve_pending(
    session: AsyncSession,
    row: ShareRow,
    *,
    connection_id: uuid.UUID | None,
    by: uuid.UUID,
    now: datetime,
) -> ShareRow:
    """Approve a share an admin just made, closing its open ask; any other row is as it was."""
    if row.state != "pending":
        return row
    row = (
        await store.approve_share(session, tenant_id=row.tenant_id, share_id=row.id, by=by, now=now)
        or row
    )
    await queue.approve_open(
        session,
        tenant_id=row.tenant_id,
        kind="share",
        connection_id=connection_id,
        share_id=row.id,
        by=by,
        now=now,
    )
    return row


async def share_in(
    session: AsyncSession,
    actor: Actor,
    connection_id: uuid.UUID,
    *,
    audience: Audience,
    person_id: uuid.UUID | None = None,
    space_id: uuid.UUID | None = None,
    named: Collection[str] | None = None,
    seen: Collection[str] | None = None,
    now: datetime,
) -> Outcome:
    """`share` in the caller's transaction. An admin who saw a list of the waiting tools
    approves only the wordings on it, `named` by digest."""
    problem = await _audience_problem(
        session, actor.person.tenant_id, audience, person_id, space_id
    )
    if problem is not None:
        return Refused(problem)
    me = actor.person.account_id
    conn = await _connection(session, actor, connection_id)
    if conn is None:
        return Refused(GONE)
    if not manages(actor, conn):
        return Refused(NOT_YOURS)
    if audience == "person" and person_id == conn.added_by:
        return Refused(f"The person who added {conn.name} already reaches it.")
    if conn.withdrawn:
        return Refused(f"{conn.name} is not set up any more. Ask whoever runs Daimon.")
    first = not conn.reviewed
    if first and actor.admin and seen is not None:
        unseen = {tool.digest for tool in await waiting_tools(session, conn)} - set(seen)
        if unseen:
            return Refused(CHANGED)
    if conn.kept_to_spaces:
        if space_id is None:
            return Refused(SPACES_ONLY)
        entry = await _space_entry(session, conn, space_id, listed=True, by=me)
        if isinstance(entry, Refused):
            return entry
        row = entry[0]
    else:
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
            {"tools": _by_digest(await waiting_tools(session, conn))} if first else {}
        )
        return await _ask(
            session,
            actor,
            connection_id=conn.id,
            share_id=row.id,
            payload=payload,
        )
    row = await _approve_pending(session, row, connection_id=conn.id, by=me, now=now)
    approved = (
        await _first_share_effects(session, conn, named=named, skills=None, by=me, now=now)
        if first
        else []
    )
    lines = inbox.tool_lines(inbox.TOOLS_IT_APPROVES, approved)
    return Done(" ".join(["Shared.", *(f"{line}." for line in lines)]), share=row)


async def _space_entry(
    session: AsyncSession, conn: ConnectionRow, space_id: uuid.UUID, *, listed: bool, by: uuid.UUID
) -> tuple[ShareRow, bool] | Refused:
    """`set_space_entry`, with its refusals in words. Each comes before anything is written."""
    try:
        row, lost = await set_space_entry(session, conn, space_id, listed=listed, by=by)
    except (PolicyMovedOn, PolicyBusyError):
        return Refused(_BUSY)
    except AccessPolicyUnreadable as unreadable:
        return Refused(str(unreadable))
    return (row, lost) if row is not None else Refused("This Space is gone. Nothing changed.")


async def unshare(deps: Deps, actor: Actor, share_id: uuid.UUID) -> Outcome:
    """Stop sharing a connection. Applies at once. For one kept to its Spaces, the settings its
    server has for that Space go too, and the answer says so."""
    tenant_id, lost = actor.person.tenant_id, False
    async with deps.sessions.begin() as session:
        shares = await list_shares(session, tenant_id=tenant_id)
        row = next((s for s in shares if s.id == share_id), None)
        conn = (
            await _connection(session, actor, row.connection_id)
            if row is not None and row.connection_id is not None
            else None
        )
        if row is None or conn is None:
            return Refused("This share is gone. Nothing changed.")
        if not manages(actor, conn):
            return Refused(NOT_YOURS)
        if conn.kept_to_spaces:
            assert row.space_id is not None, "the entry that is its share names a Space"
            me = actor.person.account_id
            entry = await _space_entry(session, conn, row.space_id, listed=False, by=me)
            if isinstance(entry, Refused):
                return entry
            lost = entry[1]
            await connection_consents.end_for_share(
                session,
                tenant_id=tenant_id,
                connection_id=conn.id,
                audience="space",
                person_id=None,
            )
        else:
            await store.drop_share(session, tenant_id=tenant_id, share_id=row.id)
    gone = " Its settings for this Space are now only in the operator's file." if lost else ""
    return Done(f"Not shared any more.{gone}")


async def set_skills_mode(
    deps: Deps, actor: Actor, connection_id: uuid.UUID, skills: SkillsMode
) -> Outcome:
    """Choose whether the connection's skills wait for review or are free. Admins only."""
    if not actor.admin:
        return Refused(ADMIN_ONLY)
    async with deps.sessions.begin() as session:
        conn = await _connection(session, actor, connection_id)
        if conn is None:
            return Refused(GONE)
        await store.set_skills_mode(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, skills=skills
        )
    return Done("Saved.")


_OUTSIDE_AUDIT: Final = "connection_outside"
NOT_TEAM_WIDE: Final = "Share this connection with everyone here first."


async def set_outside(
    deps: Deps, actor: Actor, connection_id: uuid.UUID, *, outside: bool
) -> Outcome:
    """Let people from outside the team use the connection where they read, or stop. Only an
    admin decides, and only while everyone here has it: it goes off when that share ends.
    Each try is audited."""
    async with deps.sessions.begin() as session:
        conn = await _connection(session, actor, connection_id)
        if conn is None:
            return Refused(GONE)
        if conn.kept_to_spaces:
            return Refused(SPACES_ONLY)
        team_wide = any(s.audience == "everyone" for s in await shares_of(session, conn))
        changed = actor.admin and (team_wide or not outside)
        if changed:
            await store.set_outside(
                session, tenant_id=conn.tenant_id, connection_id=conn.id, outside=outside
            )
            conn = await _connection(session, actor, connection_id) or conn
        person = actor.person
        await append_event(
            session,
            tenant_id=conn.tenant_id,
            account_id=person.account_id,
            agent_id=None,
            platform=person.platform,
            platform_user_id=person.platform_user_id,
            tool_name=_OUTSIDE_AUDIT,
            operation=_OUTSIDE_AUDIT,
            outcome="allowed" if changed else "denied",
            reason=("on" if outside else "off")
            if changed
            else ("not_team_wide" if actor.admin else "not_admin"),
            scope=f"connection:{conn.id}",
        )
    if not actor.admin:
        return Refused(ADMIN_ONLY)
    if not changed:
        return Refused(NOT_TEAM_WIDE)
    can = "can now" if outside else "can no longer"
    return Done(f"People from outside {can} use {conn.name}.", connection=conn)


@dataclass(frozen=True, slots=True)
class Review:
    """What one review decides, found among what the connection lists: each tool with the level
    it gets."""

    tools: tuple[ConnectionToolRow, ...]
    levels: Mapping[str, Level]
    skills: tuple[ConnectionSkillRow, ...]


async def reviewed(
    session: AsyncSession,
    conn: ConnectionRow,
    identity: McpIdentitySettings,
    *,
    tools: Mapping[str, Level] = NO_TOOLS,
    skills: Sequence[str] = (),
    seen: Collection[str] | None = None,
) -> Review | Refused:
    """The tools, every wording of each, and the skills (by name or address) a review names.
    The card for a review and the review itself both find them here. Where `seen` (digests)
    is given, a wording or skill it does not hold is a change since the person looked."""
    if not tools and not skills:
        return Refused("Name the tools with the level each gets, or the skills to approve.")
    if tools.get(INSTRUCTIONS) == "ask":
        return Refused(f"{INSTRUCTIONS} run nothing. Give them full access or no access.")
    ids = {"tenant_id": conn.tenant_id, "connection_id": conn.id}
    rows = [
        row.model_copy(update={"level": tools[row.name]})
        for row in await store.list_tools(session, **ids)
        if row.name in tools
    ]
    if tools.keys() - {row.name for row in rows}:
        return Refused("This connection does not list that tool. Check its tools again.")
    if over := {a.name for a, b in zip(rows, within(identity, conn, rows), strict=True) if a != b}:
        always = "always ask" if len(over) > 1 else "always asks"
        return Refused(
            f"{', '.join(sorted(over))} {always} a person first. Choose ask first or no access."
        )
    listed = await store.list_skills(session, **ids)
    approved: dict[str, ConnectionSkillRow] = {}
    for wanted in skills:
        found = [s for s in listed if s.uri == wanted] or [s for s in listed if s.name == wanted]
        if not found:
            return Refused("This connection does not list that skill.")
        approved |= {s.uri: s for s in found}
    named = {t.digest for t in rows} | {s.digest for s in approved.values()}
    if seen is not None and named - set(seen):
        return Refused(CHANGED)
    return Review(tuple(rows), tools, tuple(approved.values()))


async def review(
    deps: Deps,
    actor: Actor,
    connection_id: uuid.UUID,
    *,
    tools: Mapping[str, Level] = NO_TOOLS,
    skills: Sequence[str] = (),
    seen: Collection[str] | None = None,
) -> Outcome:
    """An admin sets the level of tools, every wording of each, and approves skills: all of them,
    or nothing where one is not listed. Nobody else changes a level, not even to tighten it."""
    if not actor.admin:
        return Refused(ADMIN_ONLY)
    async with deps.sessions.begin() as session:
        conn = await _connection(session, actor, connection_id)
        if conn is None:
            return Refused(GONE)
        found = await reviewed(session, conn, deps.identity, tools=tools, skills=skills, seen=seen)
        if isinstance(found, Refused):
            return found
        for name, level in found.levels.items():
            await store.set_tool(
                session,
                tenant_id=conn.tenant_id,
                connection_id=conn.id,
                name=name,
                level=level,
                by=actor.person.account_id,
                now=deps.clock(),
            )
        for skill in found.skills:
            await store.set_skill(
                session,
                tenant_id=conn.tenant_id,
                connection_id=conn.id,
                uri=skill.uri,
                state="approved",
            )
        await _settle(session, conn, by=actor.person.account_id, now=deps.clock())
    return Done("Saved." if found.levels else "Approved.")


async def _settle(
    session: AsyncSession, conn: ConnectionRow, *, by: uuid.UUID, now: datetime
) -> None:
    """Close the request for new tools, and the one for new skills, once none of them waits."""
    ids = {"tenant_id": conn.tenant_id, "connection_id": conn.id}
    settled: list[RequestKind] = []
    if not await waiting_tools(session, conn):
        settled.append("tools")
    if all(skill.state != "waiting" for skill in await store.list_skills(session, **ids)):
        settled.append("skills")
    for kind in settled:
        await queue.approve_open(session, **ids, kind=kind, by=by, now=now)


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
            return Refused(GONE)
        if not manages(actor, conn):
            return Refused(NOT_YOURS)
        if not paused and not may_resume(actor, conn, shared=bool(await shares_of(session, conn))):
            return Refused(
                "This connection is shared, so only an admin can resume it. Ask an admin."
            )
        await store.set_paused(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, paused=paused
        )
    return Done(f"{conn.name} is {'paused' if paused else 'on again'}.")


def remove_refusal(actor: Actor, conn: ConnectionRow) -> Refused | None:
    """Why this person may not remove the connection. One the operator's settings name would
    come back, so it is theirs to take away first."""
    if not manages(actor, conn):
        return Refused(NOT_YOURS)
    if conn.signed_server is not None and not conn.withdrawn:
        return Refused(
            f"{conn.name} is set up by whoever runs Daimon. Ask them to take it away, or pause it."
        )
    return None


async def remove(deps: Deps, actor: Actor, connection_id: uuid.UUID) -> Outcome:
    """Remove a connection and delete people's sign-ins to it."""
    async with deps.sessions.begin() as session:
        conn = await _connection(session, actor, connection_id)
        if conn is None:
            return Refused(GONE)
        if (refusal := remove_refusal(actor, conn)) is not None:
            return refusal
        await delete_connector_tokens_for_agent(session, agent_id=conn.id)
        await store.delete_connection(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    return Done(f"{conn.name} is removed.")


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
    async with deps.sessions() as session:
        problem = await _audience_problem(
            session, actor.person.tenant_id, audience, person_id, space_id
        ) or await agent_share_refusal(session, actor.person.tenant_id, agent)
    if problem is not None:
        return Refused(problem)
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
        if actor.admin:
            row = await _approve_pending(session, row, connection_id=None, by=me, now=deps.clock())
        if row.state == "approved":
            return Done("Shared.", share=row)
        return await _ask(
            session,
            actor,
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
    levels: Mapping[str, Level] = NO_TOOLS,
    seen: Collection[str] | None = None,
) -> Decided | Refused:
    """An admin decides a request. The request row is locked, so two admins who press together
    get one decision. `skills` is the mode chosen with a connection's first approved share, and
    `levels` the level the admin picked for tools it approves. Where `seen` (digests of the
    tools and skills the admin was shown) is given, a request that would approve others is
    refused (`CHANGED`)."""
    if not actor.admin:
        return Refused(ADMIN_ONLY)
    tenant_id, me, now = actor.person.tenant_id, actor.person.account_id, deps.clock()
    if approve and (refusal := await _agent_problem(deps, tenant_id, request_id)):
        return Refused(refusal)
    async with deps.sessions.begin() as session:
        req = await queue.get_request(
            session, tenant_id=tenant_id, request_id=request_id, lock=True
        )
        if req is None:
            return Refused(REQUEST_GONE)
        if req.state != "open":
            return Refused(DECIDED)
        conn = (
            await _connection(session, actor, req.connection_id)
            if req.connection_id is not None
            else None
        )
        if approve and conn is not None:
            if seen is not None and await _unseen(session, req, conn, seen):
                return Refused(CHANGED)
            if levels:
                picked = await reviewed(session, conn, deps.identity, tools=levels)
                if isinstance(picked, Refused):
                    return picked
        decided = await queue.decide_request(
            session,
            tenant_id=tenant_id,
            request_id=request_id,
            state="approved" if approve else "declined",
            by=me,
            now=now,
        )
        if decided is None:
            return Refused(DECIDED)
        await _carry_out(
            session, req, conn, approve=approve, skills=skills, levels=levels, by=me, now=now
        )
    name = inbox.name_of(decided, conn)
    return Decided(decided, name, inbox.told(decided, name))


async def _unseen(
    session: AsyncSession, req: ConnectionRequestRow, conn: ConnectionRow, seen: Collection[str]
) -> bool:
    """Whether approving this request would approve a wording or skill outside `seen`."""
    if req.kind == "skills":
        shown = inbox.named(req, "skills")
        rows = await store.list_skills(session, tenant_id=conn.tenant_id, connection_id=conn.id)
        digests = {s.digest for s in rows if s.state == "waiting" and shown.get(s.uri) == s.digest}
    elif req.kind == "tools" or (req.kind == "share" and not conn.reviewed):
        shown = inbox.named(req, "tools")
        digests = {t.digest for t in await waiting_tools(session, conn) if t.digest in shown}
    else:
        return False
    return bool(digests - set(seen))


async def _agent_problem(deps: Deps, tenant_id: uuid.UUID, request_id: uuid.UUID) -> str | None:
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
    async with deps.sessions() as session:
        return await agent_share_refusal(session, tenant_id, agent)


async def _carry_out(
    session: AsyncSession,
    req: ConnectionRequestRow,
    conn: ConnectionRow | None,
    *,
    approve: bool,
    skills: SkillsMode | None,
    levels: Mapping[str, Level],
    by: uuid.UUID,
    now: datetime,
) -> None:
    """Apply (or drop) what the request asks."""
    tenant_id = req.tenant_id
    match req.kind:
        case "share":
            assert req.share_id is not None, "an open share request names its share"
            if not approve:
                await store.drop_share(session, tenant_id=tenant_id, share_id=req.share_id)
                return
            await store.approve_share(
                session, tenant_id=tenant_id, share_id=req.share_id, by=by, now=now
            )
            if conn is None or conn.reviewed:
                return
            named = inbox.named(req, "tools")
            await _first_share_effects(
                session, conn, named=named, skills=skills, by=by, now=now, levels=levels
            )
            return
        case "tools":
            assert conn is not None, "a tools request names its connection"
            if not approve:
                return
            shown = inbox.named(req, "tools")
            tools = await waiting_tools(session, conn)
            await _approve(
                session, conn, _picked([t for t in tools if t.digest in shown], levels), by, now
            )
            return
        case "skills":
            assert conn is not None, "a skills request names its connection"
            if not approve:
                return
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
            return


async def go_on(session: AsyncSession, form: CredentialRequestRow, now: datetime) -> None:
    """The work a request card holds goes on in its conversation, as the person who pressed it.
    The wake poller starts it: the press may be answered in another process."""
    await record_input_continuation(
        session, form, platform=cast('ChatPlatform | Literal["web"]', form.platform),
        available_at=now,
    )  # fmt: skip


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
    """After a full member list: whoever holds a share, an open request or a yes here and
    is not in `present` left."""
    held = {s.person_id for s in await store.list_shares(session, tenant_id=tenant_id)}
    held |= await connection_consents.list_people(session, tenant_id=tenant_id)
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
