"""Using a connection, for a person or for an agent in its turn: its tools, skills and
knowledge, each through the one gate.

Every path runs in the same order. The reach is decided before anything leaves Daimon
(`decide_read`), then the server's listing is read (the tools through a cache, noted for an
admin's review on a miss), the tool or skill is looked up as `review` finds it for the caller
and decided (`decide_call`, `decide_read`), and only then is the server dialled
for the call or the read. An agent's reach is `agent_use`, read afresh for each use, with the
access of the person its turn runs for. Each use ends in
one record (`record`) with its outcome and the agent that made it, never its arguments or
its result. A record that cannot be written is logged and does not fail the call, as the
security audit is kept everywhere else (`security_audit.write_failed`): the work was
already done or already refused.
"""

from __future__ import annotations

import asyncio
import re
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from datetime import datetime
from typing import Final, Literal

import httpx
import structlog
from daimon.core.config import McpIdentitySettings, Settings
from daimon.core.connections import review, sign_in, standing
from daimon.core.connections.access import Sessions, reachable, reached
from daimon.core.connections.agent_use import (
    PRIVATE_ONLY,
    SPACES_UNREAD,
    AgentTurn,
    AgentUse,
    agent_use,
)
from daimon.core.connections.decide import (
    Reason,
    Rule,
    Via,
    decide_call,
    decide_read,
)
from daimon.core.connections.declared import fit, within
from daimon.core.connections.model import (
    GONE,
    Actor,
    Deps,
    Offered,
    Person,
    Reach,
    keys_missing,
    manages,
)
from daimon.core.connections.upstream import (
    Channel,
    NeedsSignIn,
    Refused,
    UpstreamDeps,
    fingerprint,
    open_channel,
    open_upstream,
    plan_upstream,
    signed_out,
)
from daimon.core.connector_relay import ToolsCache
from daimon.core.door_selection import CallWhere
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_rpc import McpStatusError
from daimon.core.mcp_skills.install import ServerSkill
from daimon.core.mcp_skills.manifest import (
    SkillEntry,
    SkillRejected,
    parse_entry,
    verify_file,
    verify_frontmatter,
)
from daimon.core.mcp_skills.protocol import (
    fetch_resource,
    fetch_resource_listing,
    fetch_serves_skills,
    fetch_skill_listing,
)
from daimon.core.mcp_tool_call import INTERACTIVE_LIMITS, Limits, McpCallError
from daimon.core.stores import connections as store
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.security_audit import append_event, list_recent
from pydantic import JsonValue
from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

Result = dict[str, JsonValue]
"""A tool's `tools/call` result, as the server sent it."""

#: The most of one piece of knowledge read at once.
KNOWLEDGE_MAX_BYTES: Final = 1024 * 1024
#: A connection's handle is at most this long; anything longer was never one.
_KEY_LIMIT: Final = 64


#: A listing is asked quickly: one dead server must not hold up every listing of a person's
#: connections. A call keeps the interactive limits.
LISTING_LIMITS: Final = Limits(INTERACTIVE_LIMITS.max_response_bytes, 10.0)
#: An agent waits as long as its provider lets a tool run: slow reports take minutes.
AGENT_LIMITS: Final = Limits(INTERACTIVE_LIMITS.max_response_bytes, 300.0)
#: How long a listing that failed is answered as failed without asking again.
LISTING_RETRY_S: Final = 30.0


#: Whose listing failed: the connection, and the person where each signs in as themselves.
type Asker = tuple[uuid.UUID, uuid.UUID | None]


class ListingFailures:
    """The listings that just failed because the server was down or slow, for
    `LISTING_RETRY_S`. Kept here, not in the listing cache, which other users share."""

    def __init__(self, *, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._until: dict[Asker, float] = {}

    def recent(self, asker: Asker) -> bool:
        until = self._until.get(asker)
        if until is not None and self._clock() >= until:
            del self._until[asker]
            return False
        return until is not None

    def note(self, asker: Asker) -> None:
        self._until[asker] = self._clock() + LISTING_RETRY_S

    def clear(self, asker: Asker) -> None:
        self._until.pop(asker, None)


@dataclass(frozen=True, slots=True)
class CallDeps:
    """What using a connection needs. `tools` holds listings between calls (one per process);
    `app_root_url` is where sign-in links point, None where none is set up; `changes` is what
    the rules that change a connection take, for when a listing changes what agents may use;
    `settings` decide what an agent may use; `failed` remembers listings that failed.
    `connections.deps.build` makes one."""

    upstream: UpstreamDeps
    settings: Settings
    tools: ToolsCache
    app_root_url: str | None
    changes: Deps
    failed: ListingFailures = field(default_factory=ListingFailures)


type Verdict = Callable[[Reach, Offered, Mapping[str, JsonValue]], Awaitable[Rule]]
"""What tool safety says of one call an agent makes, with the operator's, the agent's and the
channel's rules, as for a server attached to the agent."""


@dataclass(frozen=True, slots=True)
class ByAgent:
    """An agent's use in its running turn, with the access of the person it runs for
    (`turn.person`), None for somebody from outside. `approved` is for a call Daimon makes for the
    agent (`via` is `run`): a person approved exactly this one."""

    turn: AgentTurn
    verdict: Verdict
    approved: bool = False


Caller = Person | ByAgent
"""Who uses a connection: a person from their coding tool or the web app, or an agent."""


def _turn(caller: Caller) -> AgentTurn | None:
    return None if isinstance(caller, Person) else caller.turn


def _where(caller: Caller) -> CallWhere:
    return "own_app" if isinstance(caller, Person) else caller.turn.where


def _check_place(deps: CallDeps, caller: Caller, conn: ConnectionRow, tool: Offered | None) -> None:
    """End a call of a tool that does not work where it is called."""
    if tool is None:
        return
    if (text := not_here(deps.upstream.identity, conn, tool.name, _where(caller))) is not None:
        raise _Stop("not_here", text)


def not_here(
    identity: McpIdentitySettings, conn: ConnectionRow, tool: str, where: CallWhere
) -> str | None:
    """Why this tool of the connection does not work where it is used, None where it does."""
    match fit(identity, conn, tool, where):
        case "runs":
            return None
        case "prepared":
            return PREPARE_FIRST
        case "in_chat":
            return ONLY_IN_CHAT
        case "no":
            private = _IN_PRIVATE.get(where)
            if private is not None and fit(identity, conn, tool, private) == "runs":
                return PRIVATE_ONLY
            return NOT_IN_THIS_PLACE.format(name=conn.name)


def _access(caller: Caller) -> Person | None:
    """Whose access the use has."""
    return caller if isinstance(caller, Person) else caller.turn.person


OPERATION: Final = "connection_call"
_PLAIN_NAME: Final = re.compile(r"[A-Za-z0-9_.-]{1,64}")
#: What the record names for a read of a skill or of knowledge, which have no tool.
READ_SKILL: Final = "read_skill"
READ_KNOWLEDGE: Final = "read_knowledge"
#: Why a sign-in was not started.
NO_OWN_SIGN_IN: Final = "People do not sign in to this connection themselves. Use it as it is."
ASK_ME: Final = (
    "{name} needs your own sign-in, which I can't get here. Ask me directly in a private chat."
)
SIGN_IN_NOT_SET_UP: Final = "Sign-in is not set up on this Daimon yet. Ask whoever runs Daimon."

#: The private chat of the same agent.
_IN_PRIVATE: Final[Mapping[CallWhere, CallWhere]] = {"room": "private", "hosted_room": "hosted"}
NOT_IN_THIS_PLACE: Final = "This tool of {name} does not work here. Ask an admin where it does."
ONLY_IN_CHAT: Final = "Nothing changed. This change can only be made in a Daimon chat."
PREPARE_FIRST: Final = (
    "Nothing changed. The person confirms this change in their own app: use "
    "prepare_company_data_change, or prepare_file_access and then edit_open_file for a file."
)

CallReason = Reason | Literal["failed"]
"""`ran`, a refusal code, or `failed`: the gate let it through and the server did not answer."""


def _plain(name: str) -> str:
    return name if _PLAIN_NAME.fullmatch(name) else "unknown"


async def record(
    sessions: async_sessionmaker[AsyncSession],
    caller: Caller,
    *,
    connection_key: str,
    tool: str,
    reason: CallReason,
    connection_id: uuid.UUID | None = None,
) -> None:
    """Append one call to the security audit, in a transaction of its own. `connection_key` is
    the name the caller used; `connection_id` the connection it reached, if any. Never takes the
    call's arguments or result. An agent's call names the agent, and the person it was made
    for where there is one. `tool` is the tool's name, or `read_skill` or `read_knowledge`
    for a read. A member chooses both names, so each is kept only as a plain name and else
    recorded as `unknown`. A database failure is raised; the uses in this module go through
    `_record`, which logs a row that cannot be written and lets the use continue. Stamped by
    the database clock, as a connection's `created_at` is, so `recent` never drops a use
    made just after the connection was added."""
    outcome = "allowed" if reason == "ran" else "error" if reason == "failed" else "denied"
    if isinstance(caller, Person):
        person, tenant_id, platform, agent_id = caller, caller.tenant_id, caller.platform, None
    else:
        turn = caller.turn
        person, tenant_id = turn.person, turn.place.tenant_id
        platform = turn.place.platform if person is None else person.platform
        agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=turn.agent_id)
    async with sessions.begin() as session:
        await append_event(
            session,
            occurred_at=await session.scalar(select(func.clock_timestamp())),
            tenant_id=tenant_id,
            account_id=None if person is None else person.account_id,
            agent_id=agent_id,
            platform=platform,
            platform_user_id=None if person is None else person.platform_user_id,
            tool_name=f"{_plain(connection_key)}/{_plain(tool)}",
            operation=OPERATION,
            outcome=outcome,
            reason=reason,
            scope=None if connection_id is None else _scope(connection_id),
        )


def _scope(connection_id: uuid.UUID) -> str:
    return f"connection:{connection_id}"


#: What a person reads for a use that did not run, one line for every `CallReason`.
_WHY: Final[Mapping[str, str | None]] = {
    "ran": None,
    "not_shared": "Not shared with them",
    "not_here": "Not for this agent and place",
    "paused": "Paused",
    "tool_waiting": "This tool waits for review",
    "tool_off": "An admin gave this tool no access",
    "no_such_tool": "No such tool or skill",
    "skill_waiting": "This skill waits for review",
    "not_set_up": "Not set up for them",
    "needs_make_change": "Needed approval first",
    "needs_own_name": "A change sent as a read",
    "nobody_here": "Nobody was there to approve it",
    "rule_denied": "A rule stops this tool for the agent",
    "sign_in_needed": "Sign-in needed",
    "failed": "The server did not answer",
}


#: What a record names an agent that is no longer there.
DELETED_AGENT: Final = "Deleted agent"


def agent_label(agent_id: uuid.UUID | None, names: Mapping[uuid.UUID, str]) -> str | None:
    """The name of the agent that made a use, by its derived id in `names`: none for a person's
    own use, `DELETED_AGENT` for an agent that is gone."""
    return None if agent_id is None else names.get(agent_id, DELETED_AGENT)


@dataclass(frozen=True, slots=True)
class Call:
    """One recorded use: when, who, which connection and tool, and whether it ran. `agent_id`
    is the agent that made it (its derived id), None for a person's own; `why` is plain words
    for a use that did not run."""

    id: uuid.UUID
    at: datetime
    account_id: uuid.UUID | None
    agent_id: uuid.UUID | None
    platform_user_id: str | None
    connection_key: str
    tool: str
    ran: bool
    why: str | None


async def recent(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    *,
    connection: ConnectionRow | None = None,
    account_id: uuid.UUID | None = None,
    limit: int = 100,
) -> list[Call]:
    """The latest recorded uses in a workspace, newest first, of one connection, by whatever name
    it was used, and one person where given. A use that reached none counts by its key,
    only since the connection was added, as one removed before may have had the key."""
    async with sessions() as session:
        rows = await list_recent(
            session,
            tenant_id=tenant_id,
            limit=limit,
            operation=OPERATION,
            subject=None if connection is None else (_scope(connection.id), f"{connection.key}/"),
            since=None if connection is None else connection.created_at,
            account_id=account_id,
        )
    found: list[Call] = []
    for row in rows:
        key, _, tool = row.tool_name.partition("/")
        ran = row.outcome == "allowed"
        why = None if ran else _WHY.get(row.reason, "It did not run")
        found.append(
            Call(
                row.id,
                row.occurred_at,
                row.account_id,
                row.agent_id,
                row.platform_user_id,
                key,
                tool,
                ran,
                why,
            )
        )
    return found


class _Stop(Exception):
    """A use that ends here, with the record's `code` and the person's `text`. `sign_in` is
    the connection whose sign-in is missing: its text, with a link, is made when it is told.
    `again` and `sent` are what `Refused` says."""

    def __init__(
        self,
        code: CallReason,
        text: str,
        *,
        sign_in: ConnectionRow | None = None,
        again: bool = False,
        sent: bool = False,
    ) -> None:
        super().__init__(text)
        self.code: CallReason = code
        self.text = text
        self.sign_in = sign_in
        self.again = again
        self.sent = sent


def _unreached(outcome: NeedsSignIn | Refused) -> _Stop:
    """Why the server was not reached: no sign-in yet, or not set up for this person."""
    if isinstance(outcome, NeedsSignIn):
        return _Stop(
            "sign_in_needed",
            f"Sign in to {outcome.connection.name} first.",
            sign_in=outcome.connection,
        )
    return _Stop("not_set_up", outcome.text, again=outcome.again)


def _no_answer(conn: ConnectionRow) -> _Stop:
    return _Stop("failed", f"{conn.name} did not answer. Try again in a moment.", again=True)


def _maybe_done(conn: ConnectionRow) -> _Stop:
    """A change that was sent and got no usable answer."""
    return _Stop(
        "failed",
        f"{conn.name} did not confirm this. It may have happened. Check before you try again.",
        sent=True,
    )


def _too_large(conn: ConnectionRow) -> _Stop:
    return _Stop("failed", f"{conn.name} sent more than can be read here.")


def _unreadable(conn: ConnectionRow) -> _Stop:
    return _Stop("failed", f"{conn.name} sent an answer Daimon cannot read. Ask an admin.")


def _http_stop(conn: ConnectionRow, status: int | None) -> _Stop:
    """A server that answered with `status` (or not at all, None), as an end."""
    refusal = signed_out(conn, status)
    return _no_answer(conn) if refusal is None else _unreached(refusal)


def _failure(conn: ConnectionRow, err: McpCallError) -> _Stop:
    """A failed dial or call, as the end that says what happened and what helps."""
    match err.kind:
        case "refused":
            return _http_stop(conn, err.status)
        case "too_large":
            return _too_large(conn)
        case "protocol":
            return _unreadable(conn)
        case _:
            return _no_answer(conn)


def _is_down(err: McpCallError) -> bool:
    """A server that is down or slow, as against one that answered and refused or sent
    something unusable."""
    return err.kind in ("timeout", "transport") or (
        err.kind == "refused" and err.status not in (401, 403)
    )


async def sign_in_link(deps: CallDeps, person: Person, conn: ConnectionRow) -> str | None:
    """A sign-in link for this person, good for ten minutes, to show only to them; None where
    no sign-in address is set up."""
    if deps.app_root_url is None:
        return None
    async with deps.upstream.sessions.begin() as session:
        return await sign_in.begin(session, person, conn, deps.app_root_url, deps.upstream.clock())


async def signs_in_to(
    deps: CallDeps, actor: Actor, connection_id: uuid.UUID
) -> ConnectionRow | Refused:
    """The connection, where the asker may sign in to it, by the one rule every place that
    offers a sign-in follows: they reach or manage it, each person signs in to it, and this
    Daimon has keys and an address for it."""
    person = actor.person
    async with deps.upstream.sessions() as session:
        conn = await store.get_connection(
            session, tenant_id=person.tenant_id, connection_id=connection_id
        )
    if conn is None or not (
        manages(actor, conn)
        or any(
            reach.connection.id == conn.id
            for reach in await reachable(deps.upstream.sessions, person, now=deps.upstream.clock())
        )
    ):
        return Refused(GONE)
    if conn.sign_in != "person":
        return Refused(NO_OWN_SIGN_IN)
    if (missing := keys_missing(deps.upstream.fernet, conn.sign_in)) is not None:
        return Refused(missing)
    return Refused(SIGN_IN_NOT_SET_UP) if deps.app_root_url is None else conn


async def sign_in_refusal(deps: CallDeps, actor: Actor, connection_id: uuid.UUID) -> Refused | None:
    """Why the asker cannot sign in to this connection, asked before a link is made; None
    where they can."""
    found = await signs_in_to(deps, actor, connection_id)
    return found if isinstance(found, Refused) else None


async def start_sign_in(deps: CallDeps, actor: Actor, connection_id: uuid.UUID) -> str | Refused:
    """A sign-in link for the asker alone, good for ten minutes."""
    found = await signs_in_to(deps, actor, connection_id)
    if isinstance(found, Refused):
        return found
    link = await sign_in_link(deps, actor.person, found)
    return Refused(SIGN_IN_NOT_SET_UP) if link is None else link


async def end_sign_in(
    sessions: async_sessionmaker[AsyncSession], person: Person, connection_id: uuid.UUID
) -> bool:
    """Sign this person out of a connection of their workspace, whether or not they still
    reach it: only their own sign-in is deleted. False when they were not signed in."""
    async with sessions.begin() as session:
        conn = await store.get_connection(
            session, tenant_id=person.tenant_id, connection_id=connection_id
        )
        return conn is not None and await sign_in.end(session, person, conn)


async def how_to_sign_in(deps: CallDeps, caller: Caller, reach: Reach) -> str:
    """What the caller reads where the sign-in is missing. A link signs in whoever opens it as
    the person it was made for, so an agent never gets one: it asks for the button instead, or,
    where nobody is there to press, for a chat with itself."""
    conn = reach.connection
    if isinstance(caller, ByAgent):
        if not caller.turn.asks:
            return ASK_ME.format(name=conn.name)
        return f"Sign in to {conn.name} first: call sign_in_to_connection. Then call again."
    link = await sign_in_link(deps, caller, conn)
    if link is None:
        return f"{conn.name} needs your sign-in. {SIGN_IN_NOT_SET_UP}"
    return f"Sign in to {conn.name} first: {link}. Then call again."


async def _record(
    deps: CallDeps,
    caller: Caller,
    key: str,
    tool: str,
    reason: CallReason,
    reach: Reach | None,
) -> None:
    """`record`, except that a row which cannot be written is logged and the use continues."""
    try:
        await record(
            deps.upstream.sessions,
            caller,
            connection_key=key,
            tool=tool,
            reason=reason,
            connection_id=None if reach is None else reach.connection.id,
        )
    except SQLAlchemyError as err:  # boundary: a lost audit row must not undo or hide the use
        log.warning(
            "security_audit.write_failed", tool_name=OPERATION, error_type=type(err).__name__
        )


async def _reach(deps: CallDeps, caller: Caller, key: str) -> Reach | None:
    """The connection as the caller reaches it here and now. An agent's refusal says why none
    is, in the same words for one that is hidden here and one that does not exist."""
    sessions, now = deps.upstream.sessions, deps.upstream.clock()
    if isinstance(caller, Person):
        have = await reached(sessions, caller, now=now)
        mine = next((r for r in have.reaches if r.connection.key == key), None)
        if mine is None and have.spaces_unread:
            raise _Stop("not_shared", SPACES_UNREAD)
        return mine
    use = await agent_use(sessions, deps.settings, caller.turn, now=now)
    found = use.find(key) if isinstance(use, AgentUse) else use
    if isinstance(found, Reach):
        return found
    await _note_run(sessions, caller.turn, use.lacking if isinstance(use, AgentUse) else (), key)
    raise _Stop("not_here", found.text)


async def search_words(deps: CallDeps, reach: Reach) -> str:
    """What a search may match of a connection a run lacks the yes for: its name, its key and its
    tools as Daimon already knows them. The server is not asked, so nothing is used."""
    rows = await _tool_rows(deps, reach.connection)
    tools = (
        f"{row.name} {row.snapshot.get('description', '')}" for row in rows if row.level != "none"
    )
    return " ".join((*reach.names, *tools))


async def note_search(deps: CallDeps, caller: ByAgent, reach: Reach) -> None:
    """A search of a run matched a connection it lacks the yes for: the same note a call leaves."""
    await _note_run(deps.upstream.sessions, caller.turn, (reach,), reach.handle)


async def _note_run(
    sessions: Sessions, turn: AgentTurn, lacking: tuple[Reach, ...], key: str
) -> None:
    """A run that lacks its owner's yes for the connection it named leaves a note, so the owner
    is asked once; a run with nobody to run for tells the admins what it lost. The agent reads
    the same refusal either way."""
    if turn.task is None:
        return
    if turn.person is None:
        await standing.owner_gone(
            sessions, tenant_id=turn.place.tenant_id, agent_id=turn.agent_id, task=turn.task
        )
    elif lacked := next((reach for reach in lacking if reach.handle == key), None):
        await standing.ask(
            sessions,
            person=turn.person,
            agent_id=turn.agent_id,
            task=turn.task,
            connection_id=lacked.connection.id,
        )


async def _used[T](
    deps: CallDeps,
    caller: Caller,
    key: str,
    tool: str,
    work: Callable[[Reach], Awaitable[T]],
) -> T | Refused:
    """Decide the reach, run `work`, record how it ended. `work` raises `_Stop` to end early."""
    key = key[:_KEY_LIMIT]
    reach: Reach | None = None
    try:
        reach = await _reach(deps, caller, key)
        if (gate := decide_read(reach)).verdict == "refuse":
            raise _Stop(gate.code, gate.text)
        assert reach is not None, "a missing reach was refused above"
        done = await work(reach)
    except _Stop as stop:
        await _record(deps, caller, key, tool, stop.code, reach)
        if stop.sign_in is None or reach is None:
            return Refused(stop.text, stop.again, stop.sent)
        return Refused(await how_to_sign_in(deps, caller, reach))
    await _record(deps, caller, key, tool, "ran", reach)
    return done


# --- tools ------------------------------------------------------------------------


async def _listed(
    deps: CallDeps, caller: Caller, reach: Reach, *, patient: bool = False
) -> tuple[review.Listed, ...]:
    """The server's tools as listed for the caller, with its instructions
    (`review.with_instructions`): from the cache, else asked and noted for review. Raises
    `_Stop` where the server cannot be reached. A call is `patient`: it waits as long as the
    call itself may, whatever a listing just found."""
    conn, user = reach.connection, _access(caller)
    plan = await plan_upstream(deps.upstream, user, conn, turn=_turn(caller))
    if isinstance(plan, NeedsSignIn | Refused):
        raise _unreached(plan)
    requester: uuid.UUID | None = None
    if user is not None and reach.own_account:
        requester = user.account_id
    stamp = fingerprint(plan)
    # Its own entry for each connection: two may have one address, each with its own review.
    where = f"{conn.id} {conn.url}"
    cached = deps.tools.get(conn.tenant_id, requester, where, stamp)
    if cached is not None:
        return cached
    asker = (conn.id, requester)
    if not patient and deps.failed.recent(asker):
        raise _no_answer(conn)
    limits = INTERACTIVE_LIMITS if patient else LISTING_LIMITS
    try:
        async with AsyncExitStack() as stack:
            opened = await open_upstream(
                deps.upstream, user, conn, stack=stack, plan=plan, limits=limits
            )
            if isinstance(opened, NeedsSignIn | Refused):
                raise _unreached(opened)
            listed = review.with_instructions(
                review.one_per_name(await opened.list_tools()), opened.instructions
            )
    except McpCallError as err:
        if not patient and _is_down(err):
            deps.failed.note(asker)
        raise _failure(conn, err) from err
    deps.failed.clear(asker)
    deps.tools.put(conn.tenant_id, requester, where, stamp, listed)
    async with deps.upstream.sessions.begin() as session:
        await review.note_listing(session, conn, listed, now=deps.upstream.clock())
    return listed


async def _tool_rows(deps: CallDeps, conn: ConnectionRow) -> list[store.ConnectionToolRow]:
    async with deps.upstream.sessions() as session:
        rows = await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    return within(deps.upstream.identity, conn, rows)


async def list_tools(
    deps: CallDeps, caller: Caller, reach: Reach
) -> list[Offered] | NeedsSignIn | Refused:
    """The tools of one connection the caller may call now: what the server lists, less what
    an admin has not approved. Nothing is recorded; the server is asked only on a cache miss."""
    try:
        if (gate := decide_read(reach)).verdict == "refuse":
            raise _Stop(gate.code, gate.text)
        listed = await _listed(deps, caller, reach)
    except _Stop as stop:
        if stop.sign_in is not None:
            return NeedsSignIn(stop.sign_in)
        return Refused(stop.text)
    rows, where = await _tool_rows(deps, reach.connection), _where(caller)
    offered = review.offered(reach, listed, rows, app=isinstance(caller, Person))
    return [
        t
        for t in offered
        if fit(deps.upstream.identity, reach.connection, t.name, where) in ("runs", "prepared")
    ]


async def only_in_chat(deps: CallDeps, caller: Caller, reach: Reach) -> list[str]:
    """The changes of the connection that work in a chat but not where the caller is."""
    rows, where = await _tool_rows(deps, reach.connection), _where(caller)
    return [
        row.name
        for row in rows
        if row.level not in (None, "none")
        and fit(deps.upstream.identity, reach.connection, row.name, where) == "in_chat"
    ]


async def instructions(deps: CallDeps, caller: Caller, reach: Reach) -> str | None:
    """The server's instructions the caller may read: approved as they are now worded, None
    otherwise or where the server cannot be asked. Nothing is recorded."""
    if decide_read(reach).verdict == "refuse":
        return None
    try:
        listed = await _listed(deps, caller, reach)
    except _Stop:
        return None
    return review.instructions(reach, listed, await _tool_rows(deps, reach.connection))


async def readable(
    deps: CallDeps,
    caller: ByAgent,
    connection_key: str,
    tool: str,
    *,
    listed: Sequence[review.Listed] | None = None,
) -> review.Listed | Refused:
    """The tool as its server lists it now, where the agent may call it and it only reads: for
    a use that checks its arguments or wording first. `listed` is what the server lists for a
    watch that reads with its owner's own key. Nothing is recorded."""
    try:
        reach = await _reach(deps, caller, connection_key[:_KEY_LIMIT])
        if (gate := decide_read(reach)).verdict == "refuse":
            raise _Stop(gate.code, gate.text)
        assert reach is not None, "a missing reach was refused above"
        if listed is None:
            listed = await _listed(deps, caller, reach, patient=True)
        rows = await _tool_rows(deps, reach.connection)
        standing = review.tool_standing(reach, listed, rows, tool)
        _check_place(deps, caller, reach.connection, standing)
        if (decision := decide_call(reach, standing, "read", app=False)).verdict == "refuse":
            raise _Stop(decision.code, decision.text)
    except _Stop as stop:
        return Refused(stop.text, stop.again)
    return next(entry for entry in listed if entry.get("name") == tool)


async def refusal(
    deps: CallDeps, person: Person, connection_key: str, tool: str, *, attached: bool = False
) -> str | None:
    """Why this person may not use this tool from an app now, None where they may: for a change
    or a file that Daimon sends by another way than `call`, checked again right before it does.
    `attached`: an agent asks for them in a session that has the server from before, which has
    a card for a change and none for a read. The caller knows whether the tool works from there.
    Nothing is recorded."""
    try:
        reach = await _reach(deps, person, connection_key)
        if (gate := decide_read(reach)).verdict == "refuse":
            raise _Stop(gate.code, gate.text)
        assert reach is not None, "a missing reach was refused above"
        listed = await _listed(deps, person, reach, patient=True)
        rows = await _tool_rows(deps, reach.connection)
        standing = review.tool_standing(reach, listed, rows, tool)
        reads = attached and standing is not None and standing.reads
        via = "use_tool" if reads else "make_change"
        decision = decide_call(reach, standing, via, app=not attached)
    except _Stop as stop:
        return stop.text
    return None if decision.verdict == "run" else decision.text


async def call(
    deps: CallDeps,
    caller: Caller,
    connection_key: str,
    tool: str,
    arguments: Mapping[str, JsonValue],
    *,
    via: Via,
    timeout_s: float | None = None,
    sending: Callable[[], Awaitable[None]] | None = None,
) -> Result | Refused:
    """Call `tool` of the connection `connection_key` for `caller`, as `via` was called. The
    caller has already had an agent's `make_change` approved by the person. A refusal, a missing
    sign-in and a server that does not answer all come back as `Refused` with the text for
    the person; a tool's own error is a result. `timeout_s` ends the call sooner than its limits;
    `sending` runs once the server is reached, right before the call goes out, and what it raises
    ends the use with nothing sent or recorded."""

    if (via == "direct") is isinstance(caller, ByAgent) and via not in ("use_tool", "make_change"):
        raise ValueError("an agent calls with use_tool or make_change, a coding tool by name")

    async def work(reach: Reach) -> Result:
        conn = reach.connection
        listed = await _listed(deps, caller, reach, patient=True)
        standing = review.tool_standing(reach, listed, await _tool_rows(deps, conn), tool)
        _check_place(deps, caller, conn, standing)
        rule: Rule = "allow"
        attended = True
        if isinstance(caller, ByAgent):
            attended = caller.turn.asks or caller.approved
            if standing is not None:
                rule = await caller.verdict(reach, standing, arguments)
        app = isinstance(caller, Person)
        decision = decide_call(reach, standing, via, app=app, rule=rule, attended=attended)
        if decision.verdict == "refuse":
            raise _Stop(decision.code, decision.text)
        assert standing is not None, "a missing tool was refused above"
        sent = False
        limits = AGENT_LIMITS if isinstance(caller, ByAgent) else INTERACTIVE_LIMITS
        try:
            async with asyncio.timeout(timeout_s), AsyncExitStack() as stack:
                opened = await open_upstream(
                    deps.upstream,
                    _access(caller),
                    conn,
                    stack=stack,
                    turn=_turn(caller),
                    limits=limits,
                    by_rule=via == "use_tool" and not standing.reads,
                )
                if isinstance(opened, NeedsSignIn | Refused):
                    raise _unreached(opened)
                if sending is not None:
                    await sending()
                sent = True
                return await opened.call_tool_result(tool, arguments)
        except TimeoutError as err:
            raise (_maybe_done if sent and not standing.reads else _no_answer)(conn) from err
        except McpCallError as err:
            if (
                sent
                and not standing.reads
                and (err.kind != "refused" or (err.status or 500) >= 500)
            ):
                raise _maybe_done(conn) from err
            raise _failure(conn, err) from err

    return await _used(deps, caller, connection_key, tool, work)


# --- skills and knowledge ---------------------------------------------------------


async def _shown[T](
    reach: Reach, work: Callable[[], Awaitable[list[T]]]
) -> list[T] | NeedsSignIn | Refused:
    """What a listing gives for `reach` when the gate lets it: `work`'s result, none where the
    server has only tools, or why not. Nothing is recorded."""
    try:
        if (gate := decide_read(reach)).verdict == "refuse":
            raise _Stop(gate.code, gate.text)
        return await work()
    except _Stop as stop:
        if stop.code == "no_such_tool":
            return []
        return NeedsSignIn(stop.sign_in) if stop.sign_in is not None else Refused(stop.text)


async def _channel(deps: CallDeps, caller: Caller, reach: Reach, stack: AsyncExitStack) -> Channel:
    conn = reach.connection
    opened = await open_channel(deps.upstream, _access(caller), conn, stack=stack)
    if opened is None:
        raise _Stop("no_such_tool", f"{conn.name} has only tools.")
    if isinstance(opened, Channel):
        return opened
    raise _unreached(opened)


async def _reading[T](conn: ConnectionRow, work: Awaitable[T]) -> T:
    """Await a read over http; what goes wrong ends the use as `_Stop`."""
    try:
        return await work
    except McpStatusError as err:
        if err.status_code == 200:  # an answer past the size the read allows
            raise _too_large(conn) from err
        raise _http_stop(conn, err.status_code) from err
    except ValueError as err:  # an answer that is not a result Daimon can read
        raise _unreadable(conn) from err
    except httpx.HTTPError as err:
        raise _no_answer(conn) from err


async def _skills_raw(channel: Channel, conn: ConnectionRow) -> tuple[JsonValue, ...]:
    """Every skill the server lists, as sent; none where it serves no skills."""
    if not await _reading(conn, fetch_serves_skills(channel.http, channel.endpoint)):
        return ()
    return await _reading(
        conn, fetch_skill_listing(channel.http, channel.endpoint, keep=lambda _: True)
    )


def _entries(raw: Sequence[JsonValue]) -> list[SkillEntry]:
    """The listing's checked, static entries, the first of each address; one that fails a
    check is not offered."""
    found: dict[str, SkillEntry] = {}
    for item in raw:
        try:
            entry = parse_entry(item)
        except SkillRejected:
            continue
        if entry is not None:
            found.setdefault(entry.uri, entry)
    return list(found.values())


def _skill_directories(raw: Sequence[JsonValue]) -> tuple[str, ...]:
    """Where each listed skill's files are, so knowledge never reads a skill that review holds
    back: a skill's files lie under the address of its `SKILL.md`."""
    uris = (item.get("uri") for item in raw if isinstance(item, dict))
    return tuple(uri.removesuffix("SKILL.md") for uri in uris if isinstance(uri, str))


async def _visible(deps: CallDeps, reach: Reach, entries: Sequence[SkillEntry]) -> list[SkillEntry]:
    """Note the listing for review, then the skills the caller may read."""
    conn = reach.connection
    async with deps.upstream.sessions.begin() as session:
        await review.note_skills(session, conn, entries)
    async with deps.upstream.sessions() as session:
        rows = await store.list_skills(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    return review.skills_visible(reach, entries, rows)


async def list_skills(
    deps: CallDeps, caller: Caller, reach: Reach
) -> list[SkillEntry] | NeedsSignIn | Refused:
    """The skills of one connection the caller may read now."""

    async def work() -> list[SkillEntry]:
        async with AsyncExitStack() as stack:
            channel = await _channel(deps, caller, reach, stack)
            raw = await _skills_raw(channel, reach.connection)
        return await _visible(deps, reach, _entries(raw))

    return await _shown(reach, work)


async def _skill_of(deps: CallDeps, channel: Channel, reach: Reach, skill: str) -> SkillEntry:
    """The one approved skill `skill` names, by its name or address."""
    conn = reach.connection
    entries = _entries(await _skills_raw(channel, conn))
    found = [e for e in entries if skill in (e.uri, e.name)]
    if len(found) != 1:
        raise _Stop(
            "no_such_tool",
            f"{conn.name} has no skill by that name."
            if not found
            else f"{conn.name} has more than one skill by that name. Use its address.",
        )
    visible = await _visible(deps, reach, entries)
    if (gate := decide_read(reach, skill_approved=found[0] in visible)).verdict == "refuse":
        raise _Stop(gate.code, gate.text)
    return found[0]


async def _skill_file(channel: Channel, conn: ConnectionRow, entry: SkillEntry, path: str) -> bytes:
    file = next((f for f in entry.files if f.path == path), None)
    if file is None:
        files = ", ".join(f.path for f in entry.files)
        raise _Stop("no_such_tool", f"That skill has no such file. Its files: {files}.")
    content = await _reading(
        conn, fetch_resource(channel.http, channel.endpoint, file.uri, size=file.size)
    )
    try:
        verify_file(file, content)
        if path == "SKILL.md":
            await asyncio.to_thread(verify_frontmatter, entry, content)
    except SkillRejected as err:
        # The skill changed between the listing and the read: it waits for review again.
        raise _Stop("skill_waiting", f"This skill on {conn.name} just changed. Try again.") from err
    return content


async def read_skill(
    deps: CallDeps, caller: Caller, connection_key: str, skill: str, path: str | None = None
) -> str | Refused:
    """One file of a skill (`SKILL.md` unless `path`), by the skill's name or address."""

    async def work(reach: Reach) -> str:
        async with AsyncExitStack() as stack:
            channel = await _channel(deps, caller, reach, stack)
            entry = await _skill_of(deps, channel, reach, skill)
            return _as_text(await _skill_file(channel, reach.connection, entry, path or "SKILL.md"))

    return await _used(deps, caller, connection_key, READ_SKILL, work)


async def copy_skill(
    deps: CallDeps, caller: Caller, connection_key: str, skill: str
) -> ServerSkill | Refused:
    """A whole skill, every file as reviewed, for an agent to keep as its own."""

    async def work(reach: Reach) -> ServerSkill:
        async with AsyncExitStack() as stack:
            channel = await _channel(deps, caller, reach, stack)
            entry = await _skill_of(deps, channel, reach, skill)
            files = {
                file.path: await _skill_file(channel, reach.connection, entry, file.path)
                for file in entry.files
            }
        return ServerSkill(entry, files)

    return await _used(deps, caller, connection_key, READ_SKILL, work)


def _as_text(content: bytes) -> str:
    try:
        return content.decode()
    except UnicodeDecodeError:
        return "This is not text, so it cannot be shown here."


async def list_knowledge(
    deps: CallDeps, caller: Caller, reach: Reach
) -> list[tuple[str, str]] | NeedsSignIn | Refused:
    """The knowledge of one connection, as (name, address) pairs, less its skills' files."""

    async def work() -> list[tuple[str, str]]:
        conn = reach.connection
        async with AsyncExitStack() as stack:
            channel = await _channel(deps, caller, reach, stack)
            skills = _skill_directories(await _skills_raw(channel, conn))
            listed = await _reading(conn, fetch_resource_listing(channel.http, channel.endpoint))
        return [(name, uri) for name, uri in listed if not uri.startswith(skills)]

    return await _shown(reach, work)


async def read_knowledge(
    deps: CallDeps, caller: Caller, connection_key: str, uri: str
) -> str | Refused:
    """The text of one piece of a connection's knowledge, by its address."""

    async def work(reach: Reach) -> str:
        conn = reach.connection
        async with AsyncExitStack() as stack:
            channel = await _channel(deps, caller, reach, stack)
            skills = _skill_directories(await _skills_raw(channel, conn))
            if uri.startswith(skills):
                raise _Stop("skill_waiting", "That is a skill. Read it with read_skill.")
            content = await _reading(
                conn,
                fetch_resource(channel.http, channel.endpoint, uri, size=KNOWLEDGE_MAX_BYTES),
            )
        return _as_text(content)

    return await _used(deps, caller, connection_key, READ_KNOWLEDGE, work)


__all__ = [
    "copy_skill",
    "AGENT_LIMITS",
    "KNOWLEDGE_MAX_BYTES",
    "LISTING_LIMITS",
    "LISTING_RETRY_S",
    "NO_OWN_SIGN_IN",
    "OPERATION",
    "READ_KNOWLEDGE",
    "READ_SKILL",
    "SIGN_IN_NOT_SET_UP",
    "Call",
    "CallDeps",
    "ByAgent",
    "CallReason",
    "Caller",
    "ListingFailures",
    "Result",
    "Verdict",
    "call",
    "end_sign_in",
    "how_to_sign_in",
    "instructions",
    "list_knowledge",
    "list_skills",
    "list_tools",
    "read_knowledge",
    "read_skill",
    "readable",
    "recent",
    "record",
    "sign_in_link",
    "sign_in_refusal",
    "start_sign_in",
]
