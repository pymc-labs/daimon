"""Using a connection, for a person or for an agent in its turn: its tools through the one
gate, and the gate and the plain-http channel that `skills_knowledge` reads through. A sign-in
link is `sign_in`'s.

Every path runs in the same order. The reach is decided before anything leaves Daimon
(`decide_read`), then the server's listing is read (the tools through a cache, noted on a
miss), the tool or skill is looked up as `review` finds it for the caller and decided
(`decide_call`, `decide_read`), and only then is the server dialled for the call or the read.
An agent's reach is `agent_use`, read afresh for each use, with the access of the person its turn
runs for. Each use ends in one record (`record`) with its outcome and the agent that made it,
never its arguments or its result.
A record that cannot be written is logged and does not fail the call, as the
security audit is kept everywhere else (`security_audit.write_failed`): the work was
already done or already refused.
"""

from __future__ import annotations

import asyncio
import re
import time
import uuid
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from datetime import datetime
from typing import Final, Literal

import httpx
import structlog
from daimon.core.caller_proof import REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE
from daimon.core.config import McpIdentitySettings, Settings
from daimon.core.connections import review
from daimon.core.connections.access import Sessions, reached
from daimon.core.connections.agent_use import (
    LIVE_STEP,
    PRIVATE_ONLY,
    SPACES_UNREAD,
    UNCHECKED,
    AgentTurn,
    AgentUse,
    agent_use,
    pick,
)
from daimon.core.connections.decide import (
    Reason,
    Rule,
    Via,
    decide_call,
    decide_read,
)
from daimon.core.connections.declared import (
    fit,
    hosted_personal_google_refusal,
    step_listing,
    step_may_use,
    within,
)
from daimon.core.connections.model import (
    Deps,
    Offered,
    Person,
    Reach,
    Refused,
    lists_per_person,
)
from daimon.core.connections.sign_in import how_to_sign_in
from daimon.core.connections.upstream import (
    Channel,
    NeedsSignIn,
    Plan,
    UpstreamDeps,
    fingerprint,
    open_channel,
    open_upstream,
    plan_upstream,
    signed_out,
    unsettled,
)
from daimon.core.connector_relay import ToolsCache, token_fingerprint
from daimon.core.door_selection import CallWhere
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_identity import RELAY_PATH
from daimon.core.mcp_rpc import McpStatusError
from daimon.core.mcp_server_url import canonical_mcp_url
from daimon.core.mcp_tool_call import INTERACTIVE_LIMITS, Limits, McpCallError
from daimon.core.private_job import attached_reads, private_use
from daimon.core.stores import connection_run_asks
from daimon.core.stores import connections as store
from daimon.core.stores.connection_moves import MoveRow
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.security_audit import append_event, list_recent
from pydantic import JsonValue
from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

Result = dict[str, JsonValue]
"""A tool's `tools/call` result, as the server sent it."""

#: A connection's handle is at most this long; anything longer was never one.
_KEY_LIMIT: Final = 64


#: A listing is asked quickly: one dead server must not hold up every listing of a person's
#: connections. A call keeps the interactive limits.
LISTING_LIMITS: Final = Limits(INTERACTIVE_LIMITS.max_response_bytes, 10.0)
#: An agent waits as long as its provider lets a tool run: slow reports take minutes.
AGENT_LIMITS: Final = Limits(INTERACTIVE_LIMITS.max_response_bytes, 300.0)
#: How long a listing that failed is answered as failed without asking again.
LISTING_RETRY_S: Final = 30.0


#: What a server lists. It may answer for one and not for another.
type Listing = Literal["tools", "skills", "knowledge"]
type Asker = tuple[uuid.UUID, str, Listing]


def _asker(conn: ConnectionRow, plan: Plan, what: Listing) -> Asker:
    """Which listing fails or answers: of which connection, with which credential, as another
    person or a new key may well be answered."""
    return conn.id, token_fingerprint(fingerprint(plan)), what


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
        now = self._clock()
        self._until = {key: until for key, until in self._until.items() if until > now}
        self._until[asker] = now + LISTING_RETRY_S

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
channel's rules, as for an external server the agent's definition lists."""


@dataclass(frozen=True, slots=True)
class ByAgent:
    """An agent's use in its running turn, with the access of the person it runs for
    (`turn.person`), None for somebody from outside. `approved` is for a call Daimon makes for the
    agent (`via` is `run`): a person approved exactly this one. `private` keeps the job's
    attached reads on the second lookup before a connection is called."""

    turn: AgentTurn
    verdict: Verdict
    approved: bool = False
    private: bool = False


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
    if hosted_personal_google_refusal(
        deps.upstream.identity,
        conn,
        tool.name,
        hosted_dm_run=isinstance(caller, ByAgent) and caller.turn.dm_fire is True,
    ):
        raise Stop("not_here", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE)
    if (text := not_here(deps.upstream.identity, conn, tool.name, _where(caller))) is not None:
        raise Stop("not_here", text)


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
    "needs_yes": "They had not said yes to it yet",
    "tool_off": "An admin gave this tool no access",
    "no_such_tool": "No such tool or skill",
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


#: What a record says for a tool that its reader is not shown.
UNNAMED: Final = "tool not shown"
#: What a record says for a read that is of no tool (`skills_knowledge`).
_NO_TOOL: Final = frozenset({"read_skill", "read_knowledge"})


@dataclass(frozen=True, slots=True)
class ToolNames:
    """How a reader is shown the tools that records and rules name. `seen` holds, for each
    connection that lists tools per person, the names this reader may read, by its scope, its
    address and each name it has or had. `alike` are the keys of the other connections."""

    seen: Mapping[str, Collection[str]]
    alike: Collection[str]

    def used(self, name: str, scope: str | None) -> str:
        """A recorded use's `connection/tool`, with `UNNAMED` for a tool the reader is not shown.
        A use that reached no connection has the name its caller typed, however spelled: its tool
        is named only where that is the key of a connection that lists the same for everyone."""
        key, _, tool = name.partition("/")
        named = key in self.alike if scope is None else self._reads(tool, scope)
        return name if named or tool in _NO_TOOL else f"{key}/{UNNAMED}"

    def ruled(self, name: str, address: str = "") -> str:
        """The same for a tool rule's `server/tool`, about the server at `address`; `*` is every
        tool."""
        key, _, tool = name.partition("/")
        return name if tool == "*" or self._reads(tool, key, _at(address)) else f"{key}/{UNNAMED}"

    def _reads(self, tool: str, *places: str) -> bool:
        return all(tool in self.seen[place] for place in places if place in self.seen)


def _at(address: str) -> str:
    """An address as `ToolNames` compares it: of one Daimon relays a signed server at, the path."""
    return "".join(canonical_mcp_url(address).rpartition(f"{RELAY_PATH}/")[1:])


async def tool_names(
    conns: Sequence[ConnectionRow],
    *,
    moves: Sequence[MoveRow] = (),
    reader: tuple[CallDeps, Caller] | None = None,
) -> ToolNames:
    """`ToolNames` for a `reader`, who reads the names their own listing has, or for a record that
    is read without one, which then names none of them. `moves` give the names agents had for a
    connection, which a rule may still use."""
    theirs = [conn for conn in conns if lists_per_person(conn)]
    listed: Sequence[Sequence[review.Listed]] = [()] * len(theirs)
    if reader is not None:
        listed = await asyncio.gather(*(own_listing(*reader, conn) for conn in theirs))
    seen: dict[str, Collection[str]] = {}
    for conn, tools in zip(theirs, listed, strict=True):
        words = {m.name for m in moves if conn.id in (m.connection_id, m.own_connection_id)}
        names = {note.name for note in review.tool_notes(tools)}
        at = (_at(conn.url), f"{RELAY_PATH}/{conn.signed_server}")
        seen |= dict.fromkeys((_scope(conn.id), *at, conn.key, *words), names)
    return ToolNames(seen, {conn.key for conn in conns if not lists_per_person(conn)})


async def recent(
    sessions: Sessions,
    reader: Caller,
    *,
    deps: CallDeps | None,
    connection: ConnectionRow | None = None,
    account_id: uuid.UUID | None = None,
    limit: int = 100,
) -> list[Call]:
    """The latest recorded uses in a workspace, newest first, of one connection, by whatever name
    it was used, and one person where given. A use that reached none counts by its key,
    only since the connection was added, as one removed before may have had the key. A tool is
    named as the `reader` may read it (`tool_names`), which only `deps` can ask."""
    tenant_id = reader.tenant_id if isinstance(reader, Person) else reader.turn.place.tenant_id
    async with sessions() as session:
        conns = (
            await store.list_connections(session, tenant_id=tenant_id)
            if connection is None
            else [connection]
        )
        rows = await list_recent(
            session,
            tenant_id=tenant_id,
            limit=limit,
            operation=OPERATION,
            subject=None if connection is None else (_scope(connection.id), f"{connection.key}/"),
            since=None if connection is None else connection.created_at,
            account_id=account_id,
        )
    names = await tool_names(conns, reader=None if deps is None else (deps, reader))
    found: list[Call] = []
    for row in rows:
        key, _, tool = names.used(row.tool_name, row.scope).partition("/")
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


class Stop(Exception):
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


def unreached(outcome: NeedsSignIn | Refused) -> Stop:
    """Why the server was not reached: no sign-in yet, or not set up for this person."""
    if isinstance(outcome, NeedsSignIn):
        return Stop(
            "sign_in_needed",
            f"Sign in to {outcome.connection.name} first.",
            sign_in=outcome.connection,
        )
    return Stop("not_set_up", outcome.text, again=outcome.again)


def no_answer(conn: ConnectionRow) -> Stop:
    return Stop("failed", f"{conn.name} did not answer. Try again in a moment.", again=True)


def _maybe_done(conn: ConnectionRow) -> Stop:
    """A change that was sent and got no usable answer."""
    return Stop(
        "failed",
        f"{conn.name} did not confirm this. It may have happened. Check before you try again.",
        sent=True,
    )


def too_large(conn: ConnectionRow) -> Stop:
    return Stop("failed", f"{conn.name} sent more than can be read here.")


def unreadable(conn: ConnectionRow) -> Stop:
    return Stop("failed", f"{conn.name} sent an answer Daimon cannot read. Ask an admin.")


def http_stop(conn: ConnectionRow, status: int | None) -> Stop:
    """A server that answered with `status` (or not at all, None), as an end."""
    refusal = signed_out(conn, status)
    return no_answer(conn) if refusal is None else unreached(refusal)


def _failure(conn: ConnectionRow, err: McpCallError) -> Stop:
    """A failed dial or call, as the end that says what happened and what helps."""
    match err.kind:
        case "refused":
            return http_stop(conn, err.status)
        case "too_large":
            return too_large(conn)
        case "protocol":
            return unreadable(conn)
        case _:
            return no_answer(conn)


def _is_down(err: McpCallError) -> bool:
    """A server that is down or slow, as against one that answered and refused or sent
    something unusable."""
    return err.kind in ("timeout", "transport") or (
        err.kind == "refused" and err.status not in (401, 403)
    )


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
            raise Stop("not_shared", SPACES_UNREAD)
        return mine
    use = await agent_use(sessions, deps.settings, caller.turn, now=now)
    if isinstance(use, Refused):
        raise Stop("not_here", use.text, again=use.again)
    if caller.private:
        use = private_use(
            use, attached_reads(deps.settings, proven_private_run=caller.turn.place.private_run)
        )
        found = use.find(key)
    else:
        found = await find_here(sessions, caller.turn, use, key)
    if isinstance(found, Refused):
        waits = isinstance(use.named(key), Reach)
        again = use.unread and not waits
        raise Stop("needs_yes" if waits else "not_here", found.text, again=again)
    return found


async def find_here(
    sessions: Sessions, turn: AgentTurn, use: AgentUse, wanted: str
) -> Reach | Refused:
    """The connection a call of the agent names, or why it can't be used. A run that lacks its
    owner's yes leaves a note (`_note_run`)."""
    found = use.find(wanted)
    if isinstance(found, Refused):
        waits = use.named(wanted)
        await _note_run(sessions, turn, waits if isinstance(waits, Reach) else None, wanted)
    return found


async def _same_target(deps: CallDeps, caller: Caller, target: Reach) -> Reach:
    """Recheck a resolved target without looking up its name or switching destinations."""
    row = target.connection
    sessions, now, unread = deps.upstream.sessions, deps.upstream.clock(), False
    if isinstance(caller, Person):
        candidates = (await reached(sessions, caller, now=now)).reaches
    else:
        use = await agent_use(sessions, deps.settings, caller.turn, now=now)
        if isinstance(use, Refused):
            raise Stop("not_here", use.text, again=use.again)
        if caller.private:
            use = private_use(
                use, attached_reads(deps.settings, proven_private_run=caller.turn.place.private_run)
            )
        candidates, unread = (*use.usable, *use.by_name), use.unread
    found = next(
        (
            reach
            for reach in candidates
            if (reach.connection.id, reach.connection.url, reach.connection.signed_server)
            == (row.id, row.url, row.signed_server)
            and not reach.needs_yes
        ),
        None,
    )
    if found is None and unread:
        raise Stop("not_here", UNCHECKED, again=True)
    return let_in(found)


async def _note_run(sessions: Sessions, turn: AgentTurn, waits: Reach | None, wanted: str) -> None:
    """A run that lacks its owner's yes for the connection a call named leaves a note, so the
    owner is asked once; with nobody to run for, the admins picked for it are told. The agent
    reads the same refusal either way."""
    if turn.task is None or (waits is None and turn.person is not None):
        return
    kind, place_id = turn.task
    tenant_id = turn.place.tenant_id
    try:
        async with sessions.begin() as session:
            conn = None if waits is None else waits.connection
            if conn is None:
                rows = await store.list_connections(session, tenant_id=tenant_id)
                there = [Reach(row) for row in rows if not row.withdrawn]
                named = pick(there, wanted, missing="")
                conn = named.connection if isinstance(named, Reach) else None
            if conn is None:
                return
            await connection_run_asks.open_ask(
                session,
                tenant_id=tenant_id,
                account_id=None if turn.person is None else turn.person.account_id,
                agent_id=turn.agent_id,
                kind=kind,
                place_id=place_id,
                connection_id=conn.id,
            )
    except SQLAlchemyError as err:  # boundary: the refusal stands without the note
        log.warning("connection.run_ask_failed", error_type=type(err).__name__)


def let_in(reach: Reach | None) -> Reach:
    """The connection where the gate lets this caller read it at all, else the end that says
    why not."""
    if (gate := decide_read(reach)).verdict == "refuse":
        raise Stop(gate.code, gate.text)
    assert reach is not None, "a missing reach was refused above"
    return reach


async def used[T](
    deps: CallDeps,
    caller: Caller,
    destination: str | Reach,
    tool: str,
    work: Callable[[Reach], Awaitable[T]],
) -> T | Refused:
    """Decide the reach, run `work`, record how it ended. `work` raises `Stop` to end early."""
    key = (destination if isinstance(destination, str) else destination.handle)[:_KEY_LIMIT]
    reach: Reach | None = None
    try:
        reach = (
            await _reach(deps, caller, key)
            if isinstance(destination, str)
            else await _same_target(deps, caller, destination)
        )
        done = await work(let_in(reach))
    except Stop as stop:
        await _record(deps, caller, key, tool, stop.code, reach)
        if stop.sign_in is None or reach is None:
            return Refused(stop.text, stop.again, stop.sent)
        return Refused(await how_to_sign_in(deps, caller, reach))
    await _record(deps, caller, key, tool, "ran", reach)
    return done


# --- tools ------------------------------------------------------------------------


async def _planned(deps: CallDeps, caller: Caller, conn: ConnectionRow) -> Plan:
    """How this process reaches the server for the caller; `Stop` where it can't."""
    plan = await plan_upstream(deps.upstream, _access(caller), conn, turn=_turn(caller))
    if isinstance(plan, NeedsSignIn | Refused):
        raise unreached(plan)
    return plan


def _steps_own(deps: CallDeps, caller: Caller, reach: Reach) -> tuple[review.Listed, ...] | None:
    """The only list that a contained step which runs now has of a connection: the tools it lists
    (`AgentTurn.step_tools`) as the connection's server declares them for such a step, so none of
    an ordinary one, whose server is never asked. None for any other caller."""
    if not isinstance(caller, ByAgent) or caller.turn.step != "closed":
        return None
    if (person := caller.turn.person) is None:
        return ()
    tools = (tool.partition("/") for tool in caller.turn.step_tools)
    names = {name for handle, _, name in tools if handle == reach.handle}
    workspace = f"{person.platform}:{person.workspace_id}"
    return step_listing(deps.upstream.identity, reach.connection, workspace, names)


async def _listed(
    deps: CallDeps, caller: Caller, reach: Reach, *, patient: bool = False
) -> tuple[review.Listed, ...]:
    """The server's tools as listed for the caller, with its instructions
    (`review.with_instructions`): from the cache, else asked and noted. Raises
    `Stop` where the server cannot be reached. A call is `patient`: it waits as long as the
    call itself may, whatever a listing just found. A closed step has its own list
    (`_steps_own`)."""
    if (own := _steps_own(deps, caller, reach)) is not None:
        return own
    conn, user = reach.connection, _access(caller)
    plan = await _planned(deps, caller, conn)
    requester: uuid.UUID | None = None
    if user is not None and reach.own_account:
        requester = user.account_id
    stamp = fingerprint(plan)
    # Its own entry for each connection: two may have one address, each with its own tools.
    where = f"{conn.id} {conn.url}"
    cached = deps.tools.get(conn.tenant_id, requester, where, stamp)
    if cached is not None:
        return cached
    asker = _asker(conn, plan, "tools")
    if not patient and deps.failed.recent(asker):
        raise no_answer(conn)
    limits = INTERACTIVE_LIMITS if patient else LISTING_LIMITS
    try:
        async with AsyncExitStack() as stack:
            opened = await open_upstream(
                deps.upstream, user, conn, stack=stack, plan=plan, limits=limits
            )
            if isinstance(opened, NeedsSignIn | Refused):
                raise unreached(opened)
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


async def _tool_rows(
    deps: CallDeps,
    conn: ConnectionRow,
    listed: Sequence[review.Listed] = (),
    *,
    asked: bool = True,
    closed: bool = False,
) -> list[store.ConnectionToolRow]:
    """The connection's tools for the caller the server `listed` them for, each with its level
    (`review.as_listed`). `asked` is False where the server was not: what is `listed` and not
    stored yet then counts as listed for the first time (`review.first_listed`). For a `closed`
    step a level only refuses (`declared.step_may_use`): what its publisher did not approve asks
    first, whatever a row from before gives."""
    async with deps.upstream.sessions() as session:
        rows = await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    if not asked:
        rows += review.first_listed(conn, rows, listed)
    if closed:
        rows = [
            r.model_copy(update={"level": None if step_may_use(r.level) else "none"}) for r in rows
        ]
    return within(deps.upstream.identity, conn, review.as_listed(conn, rows, listed))


async def own_listing(
    deps: CallDeps, caller: Caller, of: Reach | ConnectionRow, *, patient: bool = False
) -> tuple[review.Listed, ...]:
    """What a server that lists tools per person (`lists_per_person`) lists for the caller here
    and now, its instructions too. Nothing where they may not have it asked or it does not answer:
    then nobody can say which tools are theirs. Nothing for any other server either, whose tools
    are the same for everyone and stored. `of` is how the caller reaches it, else it is looked up;
    `patient` is `_listed`'s. Nothing is recorded."""
    if not lists_per_person(of.connection if isinstance(of, Reach) else of):
        return ()
    try:
        reach = of if isinstance(of, Reach) else await _reach(deps, caller, of.key)
        return await _listed(deps, caller, let_in(reach), patient=patient)
    except Stop:
        return ()


async def own_tools(
    deps: CallDeps, caller: Caller, of: Reach | ConnectionRow, *, patient: bool = False
) -> list[store.ConnectionToolRow]:
    """`own_listing` as tools with their levels, those an admin turned off included."""
    conn = of.connection if isinstance(of, Reach) else of
    return await _tool_rows(deps, conn, await own_listing(deps, caller, of, patient=patient))


async def list_tools(
    deps: CallDeps, caller: Caller, reach: Reach
) -> list[Offered] | NeedsSignIn | Refused:
    """The tools of one connection the caller may call now: what the server lists, less what
    an admin turned off. Nothing is recorded; the server is asked only on a cache miss."""
    try:
        listed = await _listed(deps, caller, let_in(reach))
    except Stop as stop:
        if stop.sign_in is not None:
            return NeedsSignIn(stop.sign_in)
        return Refused(stop.text)
    where, closed = _where(caller), _steps_own(deps, caller, reach) is not None
    rows = await _tool_rows(deps, reach.connection, listed, asked=not closed, closed=closed)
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
        if row.level != "none"
        and fit(deps.upstream.identity, reach.connection, row.name, where) == "in_chat"
    ]


async def instructions(deps: CallDeps, caller: Caller, reach: Reach) -> str | None:
    """The server's instructions the caller may read: None where an admin turned them
    off or the server cannot be asked. Nothing is recorded."""
    try:
        listed = await _listed(deps, caller, let_in(reach))
    except Stop:
        return None
    rows = await _tool_rows(deps, reach.connection, listed)
    return review.instructions(reach, listed, rows)


async def _ready(
    deps: CallDeps,
    caller: Caller,
    reach: Reach,
    tool: str,
    via: Via | Literal["attached"],
    *,
    arguments: Mapping[str, JsonValue] | None = None,
    listed: Sequence[review.Listed] | None = None,
    asked: bool = True,
    placed: bool = True,
) -> Offered:
    """The steps before a tool runs, in the one order every use has: the server lists it, its
    level says what it may do, it works in this place, and the gate lets the call through; else
    `Stop`. `arguments` are a call's own, and only then has tool safety a say; `listed` is what
    the server lists, where the caller has it, and `asked` is `_tool_rows`'. `attached` is a use
    from a session that has the server from before: a card for a change, none for a read. `placed`
    is False where the caller knows itself whether the tool works from there. Whatever `listed` is,
    a closed step has only its own list."""
    if closed := (own := _steps_own(deps, caller, reach)) is not None:
        if (why := unsettled(deps.upstream, _access(caller), reach.connection)) is not None:
            raise unreached(why)
        listed, asked = own, False
    elif listed is None:
        listed = await _listed(deps, caller, reach, patient=True)
    rows = await _tool_rows(deps, reach.connection, listed, asked=asked, closed=closed)
    offered = review.tool_standing(listed, rows, tool)
    rule: Rule = "allow"
    attended, step, app = True, False, isinstance(caller, Person)
    if via == "attached":
        reads = offered is not None and offered.reads
        via, app = ("use_tool" if reads else "make_change"), False
    if placed:
        _check_place(deps, caller, reach.connection, offered)
    if isinstance(caller, ByAgent) and arguments is not None:
        attended, step = caller.turn.asks or caller.approved, caller.turn.where in LIVE_STEP
        if offered is not None:
            rule = await caller.verdict(reach, offered, arguments)
    decision = decide_call(reach, offered, via, app=app, rule=rule, attended=attended, step=step)
    if decision.verdict == "refuse":
        raise Stop(decision.code, decision.text)
    assert offered is not None, "a missing tool was refused above"
    return offered


async def reads_let_through(
    deps: CallDeps,
    caller: ByAgent,
    reach: Reach,
    tools: Collection[str],
    *,
    ask: bool,
) -> frozenset[str]:
    """Those of `tools` that a call which only reads would run now: `_ready` decides each, as it
    does for the call itself. A call's arguments change no rule of a connection's tool. With `ask`
    each is checked now against the ordinary listing, which asks the server on a cache miss
    (`_listed`). Without, each is taken for a read that the server lists, and the call makes that
    check. Nothing is recorded."""
    listed: Sequence[review.Listed]
    try:
        let_in(reach)
        if ask:
            listed = await _listed(deps, caller, reach)
        else:
            await _planned(deps, caller, reach.connection)
            listed = [{"name": tool, "annotations": {"readOnlyHint": True}} for tool in tools]
    except Stop:
        return frozenset()
    let = set[str]()
    for tool in tools:
        try:
            await _ready(deps, caller, reach, tool, "read", arguments={}, listed=listed, asked=ask)
        except Stop:
            continue
        let.add(tool)
    return frozenset(let)


async def step_let_through(
    deps: CallDeps, caller: ByAgent, reach: Reach
) -> tuple[list[review.Listed], Refused | None]:
    """Those of a contained step's tools that `call` would run now, by `_ready` too, so a rule that
    stops a call also hides its tool, and why it would not run the rest: what may pass by itself
    (`Refused.again`) before what does not. The server is not asked. Nothing is recorded."""
    found, stops = list[review.Listed](), list[Stop]()
    try:
        now = await _same_target(deps, caller, reach)
        listed = {str(tool["name"]): tool for tool in _steps_own(deps, caller, now) or ()}
        for name in dict.fromkeys(
            (*listed, *sorted(tool.partition("/")[2] for tool in caller.turn.step_tools))
        ):
            try:
                await _ready(deps, caller, now, name, "use_tool", arguments={})
            except Stop as stop:
                stops.append(stop)
            else:
                found.append(listed[name])
    except Stop as stop:
        stops = [stop]
    first = min(stops, key=lambda stop: not stop.again, default=None)
    return found, None if first is None else Refused(first.text, first.again)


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
        reach = let_in(await _reach(deps, caller, connection_key[:_KEY_LIMIT]))
        if listed is None:
            listed = await _listed(deps, caller, reach, patient=True)
        await _ready(deps, caller, reach, tool, "read", listed=listed)
    except Stop as stop:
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
        reach = let_in(await _reach(deps, person, connection_key))
        via = "attached" if attached else "make_change"
        await _ready(deps, person, reach, tool, via, placed=False)
    except Stop as stop:
        return stop.text
    return None


async def call(
    deps: CallDeps,
    caller: Caller,
    connection_key: str | Reach,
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
    ends the use with nothing sent or recorded.

    An exact `Reach` only reads, for every caller but one: a contained step that runs, which may
    end with a tool of its own list (`_steps_own`). Its call, by name too, is decided again after
    the last wait, as an exact one is."""

    if (via == "direct") is isinstance(caller, ByAgent) and via not in ("use_tool", "make_change"):
        raise ValueError("an agent calls with use_tool or make_change, a coding tool by name")

    async def work(reach: Reach) -> Result:
        target, closed = connection_key, _steps_own(deps, caller, reach) is not None
        if closed and not isinstance(target, Reach):
            target = reach
        listed, as_called = None, via
        if isinstance(target, Reach) and not closed:
            listed, as_called = await _listed(deps, caller, reach, patient=True), "read"
        standing = await _ready(
            deps, caller, reach, tool, as_called, arguments=arguments, listed=listed
        )
        if isinstance(target, Reach):
            reach = await _same_target(deps, caller, target)
        conn = reach.connection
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
                    raise unreached(opened)
                if sending is not None:
                    await sending()
                if isinstance(target, Reach):
                    current = await _same_target(deps, caller, target)
                    await _ready(
                        deps, caller, current, tool, as_called, arguments=arguments, listed=listed
                    )
                sent = True
                return await opened.call_tool_result(tool, arguments)
        except TimeoutError as err:
            raise (_maybe_done if sent and not standing.reads else no_answer)(conn) from err
        except McpCallError as err:
            if (
                sent
                and not standing.reads
                and (err.kind != "refused" or (err.status or 500) >= 500)
            ):
                raise _maybe_done(conn) from err
            raise _failure(conn, err) from err

    return await used(deps, caller, connection_key, tool, work)


__all__ = [
    "AGENT_LIMITS",
    "LISTING_LIMITS",
    "LISTING_RETRY_S",
    "OPERATION",
    "Call",
    "CallDeps",
    "ByAgent",
    "CallReason",
    "Caller",
    "ListingFailures",
    "UNNAMED",
    "ToolNames",
    "Result",
    "Verdict",
    "call",
    "find_here",
    "instructions",
    "list_tools",
    "own_listing",
    "own_tools",
    "readable",
    "reads_let_through",
    "recent",
    "record",
    "tool_names",
    "step_let_through",
]


# --- plain http reads ---------------------------------------------------------------


async def reading_channel(
    deps: CallDeps,
    caller: Caller,
    reach: Reach,
    stack: AsyncExitStack,
    *,
    plan: Plan | None = None,
    limits: Limits = INTERACTIVE_LIMITS,
) -> Channel:
    """Open the plain-http channel of a connection, once the gate lets the caller read it."""
    conn = let_in(reach).connection
    if _steps_own(deps, caller, reach) is not None:
        raise Stop("no_such_tool", f"{conn.name} has only tools.")
    opened = await open_channel(
        deps.upstream,
        _access(caller),
        conn,
        stack=stack,
        plan=plan,
        turn=_turn(caller),
        limits=limits,
    )
    if opened is None:
        raise Stop("no_such_tool", f"{conn.name} has only tools.")
    if isinstance(opened, Channel):
        return opened
    raise unreached(opened)


async def listing[T](
    deps: CallDeps,
    caller: Caller,
    reach: Reach,
    what: Listing,
    work: Callable[[Channel], Awaitable[T]],
) -> T:
    """`work` over the channel of a connection, asked as quickly as its tools are listed, and not
    again for a while after its server was down. Ends as `Stop`."""
    conn = reach.connection
    plan = await plan_upstream(deps.upstream, _access(caller), conn, turn=_turn(caller))
    if isinstance(plan, NeedsSignIn | Refused):
        raise unreached(plan)
    asker = _asker(conn, plan, what)
    if deps.failed.recent(asker):
        raise no_answer(reach.connection)
    try:
        async with AsyncExitStack() as stack:
            channel = await reading_channel(
                deps, caller, reach, stack, plan=plan, limits=LISTING_LIMITS
            )
            done = await work(channel)
    except Stop as stop:
        if stop.code == "failed" and stop.again:
            deps.failed.note(asker)
        raise
    deps.failed.clear(asker)
    return done


async def reading[T](conn: ConnectionRow, work: Awaitable[T]) -> T:
    """Await a read over http; what goes wrong ends the use as `Stop`."""
    try:
        return await work
    except McpStatusError as err:
        if err.status_code == 200:  # an answer past the size the read allows
            raise too_large(conn) from err
        raise http_stop(conn, err.status_code) from err
    except ValueError as err:  # an answer that is not a result Daimon can read
        raise unreadable(conn) from err
    except httpx.HTTPError as err:
        raise no_answer(conn) from err
