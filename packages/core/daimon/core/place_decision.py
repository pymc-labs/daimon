"""The one Spaces decision for one operation: `Off`, `Placed`, `Unplaced` or `Unreadable`.

`decide_operation` reads the workspace's `spaces` switch and, only where it is On, every fact
the decision needs:

- `Off`: the switch is Off or Report only (`shadow`), or was never set. The caller keeps
  today's behaviour. It costs one read of the switch, waited for no longer than
  `SWITCH_READ_LIMIT`, and nothing else.
- `Placed`: Daimon knows where the answer goes and who reads it there: a private place, a
  place in a Space, or a place outside every Space.
- `Unplaced`: no destination Daimon can stand behind. Either that is established (a held call
  shown where people who cannot read its room see it), or the evidence is missing for now
  (the room's facts are missing or stale), which is never a refusal that stays. Only rules
  that narrow hold there.
- `Unreadable`: a read failed. It says which and whether trying again can help. It is never
  taken for Off, and it is not a revocation.

On, every fact is read in one read-only REPEATABLE READ transaction: the switch again, the
Discord server's raw facts, the access policy with its revision, the hold mode with its room
facts, the Space ids, the tool rules and, for a caller off Discord, their linked Discord
account; on Discord the person's Discord id is the one the entry point verified. The clock
is read once, after the switch. The caller is the evidence its entry point verified
(`CallPlace`); the decision does not read who is calling a second time.

Each state is an ordinary frozen record of tuples, strings, numbers and enums: none holds a
mapping, a `space_access.Place` or anything else a key or sign-in could be resolved from. A
record made by hand is only a value: nothing accepts one as permission.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import datetime
from enum import StrEnum
from typing import Any, Final, Literal, Protocol

import structlog
from daimon.core import spaces
from daimon.core.call_place import CallPlace
from daimon.core.space_access import (
    NoRoom,
    Place,
    Room,
    Spaces,
    Standing,
    current_tool_key,
    rule_sources,
    server_rules,
    spaces_from,
)
from daimon.core.spaces import Audience, SignedRoomClaim
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    audience_mode,
    load_access_policy_and_revision,
    spaces_on,
)
from daimon.core.stores.audience_facts import list_channel_facts, read_status
from daimon.core.stores.discord_raw_facts import raw_facts_in
from daimon.core.stores.identity import list_platform_principals_for_account
from daimon.core.stores.spaces import RuleScope, RuleValue, rule_rows, space_ids
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

SWITCH_READ_LIMIT: Final = 0.25
"""Seconds a caller waits for one read of the switch, from asking the pool for a connection
to the last row. An engineering limit to be measured in production, not a setting: past it
the decision is `Unreadable`."""

SWITCH_READ_GRACE: Final = 1.0
"""Seconds past `SWITCH_READ_LIMIT` a switch read may keep its connection. The database ends
the read's statements by the limit, so a read still out after this has not heard from it: its
connection is terminated at once and the read ends. An engineering limit to be measured in
production, not a setting."""


class Unknown(StrEnum):
    """Evidence a decision does not hold. A reader treats it as absent, never as a grant."""

    NOT_COLLECTED = "not_collected"
    """Nothing collects this fact yet."""


@dataclass(frozen=True, slots=True)
class Operation:
    """What the caller asks: for the agent `agent` (the provider's id, as tool rules name
    it), a request to the tool server it mounts as `server` at `server_url` (a relayed
    server's relay URL, as the agent mounts it). `tool` names the tool of a call, whose rule
    key is `server/tool`; a listing names none, and neither does a handshake."""

    agent: str
    server: str
    server_url: str
    tool: str | None = None
    listing: bool = False

    def __post_init__(self) -> None:
        if self.tool is not None and self.listing:
            raise ValueError("a listing names no tool")


# ---- What a decision holds ------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Destination:
    """Where the answer shows and whose things apply there. `kind` is the place kind as
    `spaces.PATHS` names it; `room` is the effective room whose Spaces and rules apply: a
    thread's parent, or the room a held call is held to (so a DM held to a room has one).
    `thread` is the thread the answer is posted in, when it is not the room itself."""

    platform: str
    kind: str | None
    room: str | None
    thread: str | None
    public_thread: bool


@dataclass(frozen=True, slots=True)
class Person:
    """Whom the decision is for: their account, and the Discord id it was decided on."""

    account: uuid.UUID
    discord: str | None
    email: Unknown = Unknown.NOT_COLLECTED
    """A verified email: no link that qualifies is collected yet."""


@dataclass(frozen=True, slots=True)
class OpenSpace:
    """A Space open here, by name (`spaces.WORKSPACE` in a workspace that names none)."""

    name: str
    servers: tuple[str, ...]
    """The tool servers the Space attaches."""
    settings: Unknown = Unknown.NOT_COLLECTED
    """Each server's own settings in this Space: no policy stores them yet."""


@dataclass(frozen=True, slots=True)
class History:
    """Whose chat may show here: history keys (`discord:<guild>:<channel>`) of whole rooms,
    the threads under them that stay shut, and with an allow-list the only threads read."""

    rooms: tuple[str, ...]
    closed_threads: tuple[str, ...]
    open_threads: tuple[str, ...] | None


@dataclass(frozen=True, slots=True)
class Complete:
    """Every current reader of the answer: here only a person's own place, read by them."""

    accounts: tuple[uuid.UUID, ...]


@dataclass(frozen=True, slots=True)
class Incomplete:
    """The facts cannot name every current reader. Never a partial list."""

    why: str


Readers = Complete | Incomplete

#: Why a room's readers are never complete: the facts know the parent room's viewers only.
ROOM_READERS_UNKNOWN: Final = (
    "the room facts leave out bots and do not record who was added to a private thread"
)
NO_ROOM_FACTS: Final = "no room facts on this chat app"


@dataclass(frozen=True, slots=True)
class OwnPlace:
    """The person's own Discord DM, decided on the same facts as a real DM turn (with its
    own-DM reach): what a private answer would open, to tell what this place leaves out."""

    spaces: tuple[str, ...]
    history: History


@dataclass(frozen=True, slots=True)
class Release:
    """What a check before release compares, beside the fields of `Placed`."""

    policy_rev: int
    facts_generation: int | None
    erasure: Unknown = Unknown.NOT_COLLECTED
    """Whether the person's erasure is pending: not read yet."""


@dataclass(frozen=True, slots=True)
class Restriction:
    """The one rule that holds here for a tool of the operation's server, under the
    operation's own key, from every row that may speak for it resolved together
    (`space_access.server_rules`)."""

    tool_key: str
    rule: RuleValue
    scope: RuleScope


# ---- The four states ------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Off:
    """Spaces is not On here: the operation keeps today's behaviour."""

    caller: CallPlace
    operation: Operation


@dataclass(frozen=True, slots=True)
class Placed:
    """A known place and who reads it, with what it opens."""

    caller: CallPlace
    operation: Operation
    classification: Literal["private", "space", "outside"]
    destination: Destination
    person: Person | None
    spaces: tuple[OpenSpace, ...]
    history: History
    room_claim: SignedRoomClaim
    readers: Readers
    own: OwnPlace | None
    restrictions: tuple[Restriction, ...]
    """The rule of each tool of the operation's server that has one here (`rule_for`)."""
    release: Release
    reason: str
    private_coverage: Unknown = Unknown.NOT_COLLECTED
    """Why a private answer would cover more (its history, what is elsewhere): not built yet."""


@dataclass(frozen=True, slots=True)
class Unplaced:
    """No destination Daimon can stand behind."""

    caller: CallPlace
    operation: Operation
    reason: str
    established: bool
    """False: the evidence is missing for now (the room's facts are missing or stale), so
    trying again later may place the call. Never a refusal that stays."""
    restrictions: tuple[Restriction, ...]
    """Deny and ask only: the rules that narrow where nothing is open."""


@dataclass(frozen=True, slots=True)
class Unreadable:
    """A read failed: `what` says which, `retryable` whether trying again can help."""

    caller: CallPlace
    operation: Operation
    what: Literal["switch", "policy", "snapshot"]
    retryable: bool


PlaceDecision = Off | Placed | Unplaced | Unreadable

#: Why a place is not known for now, rather than established as nowhere.
_FOR_NOW: Final = frozenset({spaces.STALE, spaces.UNKNOWN_ROOM})


def rule_for(decision: Placed | Unplaced, tool_key: str) -> Restriction | None:
    """The rule the decision resolved for `tool_key` (`server/tool`) on the operation's
    server; None for the tool's default."""
    key = current_tool_key(tool_key)
    return next((r for r in decision.restrictions if r.tool_key == key), None)


# ---- Making one -----------------------------------------------------------------------------


async def decide_operation(
    sessions: async_sessionmaker[AsyncSession],
    caller: CallPlace,
    operation: Operation,
    *,
    clock: Callable[[], datetime],
) -> PlaceDecision:
    """The one decision for `operation` by `caller`. The switch is read once, within
    `SWITCH_READ_LIMIT`; only On reads more, in a snapshot of its own. Both read on
    connections of their own (`_own_factory`). Any failure of a read is `Unreadable`, never Off;
    a cancelled caller is cancelled."""
    own = _own_factory(sessions)
    try:
        on = await _switch_on(own, caller.tenant_id)
    except Exception as err:  # boundary: any failure of the switch read is Unreadable, never Off
        log.warning("place_decision.switch_unreadable", error_type=type(err).__name__)
        return Unreadable(caller, operation, "switch", retryable=True)
    if not on:
        return Off(caller, operation)
    try:
        async with _snapshot(own) as session:
            return await _decide_on(session, caller, operation, clock)
    except AccessPolicyUnreadable:
        return Unreadable(caller, operation, "policy", retryable=False)
    except Exception as err:  # boundary: any failure of the snapshot is Unreadable, never a place
        log.warning("place_decision.snapshot_unreadable", error_type=type(err).__name__)
        return Unreadable(caller, operation, "snapshot", retryable=True)


def _own_factory(sessions: async_sessionmaker[AsyncSession]) -> async_sessionmaker[AsyncSession]:
    """`sessions`, or for a factory bound to one connection (a caller's, as tests bind
    theirs) the same factory on that connection's engine: a decision reads on connections of
    its own, so it never touches a caller's transaction."""
    bind = sessions.kw.get("bind")
    if not isinstance(bind, AsyncConnection):
        return sessions
    kw: dict[str, Any] = {**sessions.kw, "bind": bind.engine}
    return async_sessionmaker(class_=sessions.class_, **kw)


async def _switch_on(sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> bool:
    """Whether the switch is On. The caller waits for the read until `SWITCH_READ_LIMIT` has
    passed, whatever the checkout, a statement or the connection's cleanup takes, and is
    never held by the read's end. Cancelling the caller does not cancel the read."""
    read = _SwitchRead(sessions, tenant_id)
    async with asyncio.timeout_at(read.deadline):
        return await asyncio.shield(read.answer)


class _Wire(Protocol):
    def terminate(self) -> None:
        """Close the connection now, without waiting for the database."""


class _SwitchRead:
    """One read of the switch, on a connection of its own, that ends by itself. Nothing
    cancels a statement of it from this side, which would leave the driver waiting on the
    database to acknowledge that: the database is told to end each statement by the limit.
    A read still out `SWITCH_READ_GRACE` later has not heard from the database, and `end`
    terminates its connection. `_READS` holds every read until it ends."""

    __slots__ = ("_timer", "answer", "deadline", "task", "wire")

    def __init__(self, sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> None:
        loop = asyncio.get_running_loop()
        self.deadline = loop.time() + SWITCH_READ_LIMIT
        self.answer: asyncio.Future[bool] = loop.create_future()
        self.wire: _Wire | None = None
        self.task = loop.create_task(self._run(sessions, tenant_id))
        self._timer = loop.call_at(self.deadline + SWITCH_READ_GRACE, self.end)
        _READS.add(self)
        self.task.add_done_callback(self._ended)

    async def _run(self, sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> None:
        """Once the connection is in hand, the database is told to give up on each of the two
        statements after a third of the time left. The answer is handed over before the
        session is closed."""
        session = sessions()
        try:
            connection = await session.connection()
            self.wire = (await connection.get_raw_connection()).driver_connection
            third = int((self.deadline - asyncio.get_running_loop().time()) * 1000 / 3)
            await session.execute(text(f"SET LOCAL statement_timeout = {max(1, third)}"))
            self.answer.set_result(await spaces_on(session, tenant_id))
        except Exception as err:  # boundary: the caller reports it, while it still waits
            self.answer.set_exception(err)
        finally:
            try:
                await session.close()
            except Exception as err:  # boundary: the end of a read is reported, never raised
                log.warning("place_decision.switch_cleanup_failed", error_type=type(err).__name__)

    def end(self) -> None:
        """End the read now, without waiting on the database. With its connection in hand,
        the connection is terminated: whatever the read waits on fails at once, and the read
        ends as on any failure, handing the connection back. Before that, the checkout is
        cancelled, which ends a wait for the pool or a connection being opened at once. The
        pool's own check of a pooled connection (`pool_pre_ping`) the read cannot reach: a
        checkout cancelled there ends when the driver hears back about the cancel."""
        if self.wire is not None:
            self.wire.terminate()
        else:
            self.task.cancel()

    def _ended(self, _task: asyncio.Task[None]) -> None:
        self._timer.cancel()
        _READS.discard(self)
        if not self.answer.done():
            self.answer.set_exception(ConnectionAbortedError("the switch read was ended"))
        if not self.answer.cancelled():
            self.answer.exception()  # the caller's to report; it may have stopped waiting


_READS: Final[set[_SwitchRead]] = set()


async def end_switch_reads() -> None:
    """End every switch read still out, as the process shuts down, and wait for them for up
    to `SWITCH_READ_GRACE`. A read still out after that is logged."""
    reads = tuple(_READS)
    for read in reads:
        read.end()
    if reads:
        await asyncio.wait([r.task for r in reads], timeout=SWITCH_READ_GRACE)
    if _READS:
        log.warning("place_decision.switch_reads_left", count=len(_READS))


@asynccontextmanager
async def _snapshot(sessions: async_sessionmaker[AsyncSession]) -> AsyncIterator[AsyncSession]:
    """A read-only REPEATABLE READ transaction of the decision's own."""
    async with sessions() as session:
        await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
        yield session


async def _decide_on(
    session: AsyncSession,
    caller: CallPlace,
    operation: Operation,
    clock: Callable[[], datetime],
) -> PlaceDecision:
    tenant_id = caller.tenant_id
    if not await spaces_on(session, tenant_id):  # turned Off since the first read
        return Off(caller, operation)
    now = clock()
    # An unknown place reads no room: `decide` finds it nowhere, whatever the facts say.
    raw = await raw_facts_in(session, tenant_id) if caller.known else None
    policy, base = await load_access_policy_and_revision(session, tenant_id=tenant_id)
    mode = await audience_mode(session, tenant_id)
    room_facts, public_threads = await room_facts_for(session, tenant_id, mode, now)
    discord = await _asker_discord(session, caller)
    facts: dict[str, Any] = {
        "now": now.isoformat(),
        "state": {"complete": False, "fresh_until": None},
        "rooms": [],
        "members": [],
        "roles": {},
        **(raw.snapshot(now) if raw is not None else {}),
        "policy": policy.model_dump(mode="json"),
        "audience_hold": mode,
        "room_facts": room_facts,
        "public_threads": public_threads,
        "asker": {
            "account": None if caller.person is None else str(caller.person),
            "discord": discord,
        },
    }
    call = caller.spaces_call(discord)
    found = spaces.decide(facts, call)
    if found.reason == spaces.UNREADABLE:
        raise AccessPolicyUnreadable(tenant_id=tenant_id)
    workspace = spaces_from(await space_ids(session, tenant_id=tenant_id), policy, on=True)
    room = _effective_room(caller)
    place = Place(
        tenant_id,
        caller.platform,
        Room.of(room, caller.platform) if room else NoRoom(caller.kind or "no place"),
        caller.person,
        known=caller.known,
    )
    kind = found.place
    if kind == "unknown":
        nowhere = replace(place, standing=Standing((), found.reason), outside_room=True)
        return Unplaced(
            caller,
            operation,
            found.reason,
            established=found.reason not in _FOR_NOW,
            restrictions=await _restrictions(session, nowhere, workspace, operation),
        )
    return Placed(
        caller,
        operation,
        kind,
        Destination(caller.platform, caller.kind, room, caller.thread_id, caller.public_thread),
        None if caller.person is None else Person(caller.person, discord),
        _open_spaces(facts, found),
        _history(found),
        spaces.signed_room_of(found),
        _readers(caller, found),
        _own(facts, caller, discord, found),
        await _restrictions(session, place.decided(found), workspace, operation),
        Release(base.rev, None if raw is None else raw.generation),
        found.reason,
    )


def _effective_room(caller: CallPlace) -> str | None:
    """The room whose things apply: the room the call is held to when that is not its own
    room or thread (a DM held to a room has none of its own), else its own room."""
    if caller.held is not None and caller.held not in (caller.room_id, caller.thread_id):
        return caller.held
    return caller.room_id


async def _restrictions(
    session: AsyncSession, place: Place, spaces_now: Spaces, operation: Operation
) -> tuple[Restriction, ...]:
    """The rule of each tool of the operation's server at `place`, under the operation's own
    key, from every row that may speak for it there (`space_access.rule_sources`, and the
    operation's agent's own rows that no Space holds yet), resolved by the server's address
    (`space_access.server_rules`)."""
    rows = await rule_rows(
        session,
        tenant_id=place.tenant_id,
        spaces=rule_sources(place, spaces_now),
        agent=operation.agent,
    )
    found = server_rules(place, spaces_now, rules=rows, server_url=operation.server_url)
    return tuple(
        Restriction(f"{operation.server}/{tool}", rule.rule, rule.scope)
        for tool, rule in sorted(found.items())
    )


def _open_spaces(facts: dict[str, Any], found: Audience) -> tuple[OpenSpace, ...]:
    named = spaces.spaces_of(facts["policy"])
    return tuple(
        OpenSpace(name, tuple(named[name].mcp_servers) if name in named else ())
        for name in found.spaces
    )


def _history(found: Audience) -> History:
    return History(found.chat_rooms, found.closed_threads, found.open_threads)


def _readers(caller: CallPlace, found: Audience) -> Readers:
    if found.place == "private":
        return Complete((caller.person,)) if caller.person is not None else Incomplete("nobody")
    return Incomplete(ROOM_READERS_UNKNOWN if caller.platform == "discord" else NO_ROOM_FACTS)


def _own(
    facts: dict[str, Any], caller: CallPlace, discord: str | None, found: Audience
) -> OwnPlace | None:
    """The person's own Discord DM decided on the same facts, for a place that is not their
    own: a DM turn there holds own-DM reach, so the comparison does too."""
    if found.place == "private" or caller.platform != "discord" or discord is None:
        return None
    own = spaces.decide(facts, spaces.Call(("turn", "discord", "dm"), discord, reach=True))
    return OwnPlace(own.spaces, _history(own))


async def room_facts_for(
    session: AsyncSession, tenant_id: uuid.UUID, mode: str, now: datetime
) -> tuple[dict[str, bool], dict[str, str]]:
    """The automatic room rule's input while the hold is on: room to narrow, and each
    public thread's parent. Nothing when the hold is not on or the facts are not usable."""
    if mode != "on":
        return {}, {}
    status = await read_status(session, tenant_id=tenant_id, now=now)
    if status is None or not status.usable:
        return {}, {}
    rooms = await list_channel_facts(session, tenant_id=tenant_id)
    return (
        {room.channel_id: room.narrow for room in rooms},
        {
            room.channel_id: room.parent_id
            for room in rooms
            if room.public_thread and room.parent_id is not None
        },
    )


async def _asker_discord(session: AsyncSession, caller: CallPlace) -> str | None:
    """The person's Discord id in this workspace: on Discord the asker's own as the entry
    point verified it (none stays none), elsewhere their linked Discord account here."""
    if caller.platform == "discord":
        return caller.asker_user_id
    if caller.person is None:
        return None
    principals = await list_platform_principals_for_account(session, account_id=caller.person)
    return next(
        (
            p.external_id
            for p in principals
            if p.tenant_id == caller.tenant_id and p.platform == "discord"
        ),
        None,
    )


__all__ = [
    "NO_ROOM_FACTS",
    "ROOM_READERS_UNKNOWN",
    "SWITCH_READ_GRACE",
    "SWITCH_READ_LIMIT",
    "Complete",
    "Destination",
    "History",
    "Incomplete",
    "Off",
    "OpenSpace",
    "Operation",
    "OwnPlace",
    "Person",
    "PlaceDecision",
    "Placed",
    "Readers",
    "Release",
    "Restriction",
    "Unknown",
    "Unplaced",
    "Unreadable",
    "decide_operation",
    "end_switch_reads",
    "room_facts_for",
    "rule_for",
]
