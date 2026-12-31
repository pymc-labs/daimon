"""The one Spaces decision for one operation: `Off`, `Placed`, `Unplaced` or `Unreadable`.

`decide_operation` reads the workspace's `spaces` switch and, only where it is On, every fact
the decision needs:

- `Off`: the switch is Off or Report only (`shadow`), or was never set. The caller keeps
  today's behaviour. It costs one read of the switch, whose statements the database ends
  after `SWITCH_STATEMENT_TIMEOUT_MS` each, and nothing else.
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

import json
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from enum import StrEnum
from typing import Any, Final, Literal

import structlog
from daimon.core import spaces
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.call_place import CallPlace
from daimon.core.db import read_only_snapshot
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
from daimon.core.stores.audience_facts import StoredChannelFact, list_channel_facts, read_status
from daimon.core.stores.discord_raw_facts import StoredRawFacts, raw_facts_in
from daimon.core.stores.identity import list_platform_principals_for_account
from daimon.core.stores.spaces import RuleScope, RuleValue, SpaceIds, rule_rows, space_ids
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

#: Each switch statement's limit, lock waits included. An engineering limit to measure.
SWITCH_STATEMENT_TIMEOUT_MS: Final = 250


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
    settings: str | None = field(default=None, repr=False)
    """The operation server's settings as JSON. `None` means unattached and `"{}"` means
    attached with no settings."""


@dataclass(frozen=True, slots=True)
class History:
    """Whose chat may show here: history keys (`discord:<guild>:<channel>`) of whole rooms,
    the threads that stay shut, and the only threads read (an allow-list, empty for none)."""

    rooms: tuple[str, ...]
    closed_threads: tuple[str, ...]
    open_threads: tuple[str, ...]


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
    standing: Literal["member", "guest"] | None = None
    all_readers_internal: bool = False
    fits: bool = False
    thread_confirmed: bool = False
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
    return restriction_for(decision.restrictions, tool_key)


def restriction_for(restrictions: tuple[Restriction, ...], tool_key: str) -> Restriction | None:
    key = current_tool_key(tool_key)
    return next((r for r in restrictions if r.tool_key == key), None)


def _one_space(decision: PlaceDecision) -> OpenSpace | None:
    """The one named Space of the room, for a member of it."""
    if (
        isinstance(decision, Placed)
        and decision.classification == "space"
        and decision.standing == "member"
        and len(decision.spaces) == 1
        and decision.spaces[0].name != spaces.WORKSPACE
    ):
        return decision.spaces[0]
    return None


def one_internal_space(decision: PlaceDecision) -> OpenSpace | None:
    """The one named Space of a room that only its members read, for a member of it; None
    anywhere else."""
    space = _one_space(decision)
    return space if isinstance(decision, Placed) and decision.all_readers_internal else None


def one_reading_space(decision: PlaceDecision) -> OpenSpace | None:
    """The one named Space that only reads in this room, for a member of it: its guests read
    the room too, or a routine posts there, which records nothing about a thread. None where
    the room does not fit the Space, a turn's thread is not confirmed, or it is contained."""
    space = _one_space(decision)
    reading = (
        isinstance(decision, Placed)
        and not decision.all_readers_internal
        and decision.fits
        and (decision.thread_confirmed or decision.caller.entry == "routine")
        and decision.room_claim != "contained"
    )
    return space if reading else None


def receiver_restriction(
    restrictions: tuple[Restriction, ...], *, server: str, tool: str
) -> Literal["ask", "deny"] | None:
    """The stricter of the tool's own rule and its server's, `deny` above `ask`."""
    rules = {
        restriction.rule
        for key in (f"{server}/{tool}", f"{server}/*")
        if (restriction := restriction_for(restrictions, key)) is not None
    }
    if "deny" in rules:
        return "deny"
    return "ask" if "ask" in rules else None


def is_receiver_tool_restricted(
    restrictions: tuple[Restriction, ...], *, server: str, tool: str
) -> bool:
    return receiver_restriction(restrictions, server=server, tool=tool) is not None


# ---- Making one -----------------------------------------------------------------------------


async def decide_operation(
    sessions: async_sessionmaker[AsyncSession],
    caller: CallPlace,
    operation: Operation,
    *,
    clock: Callable[[], datetime],
) -> PlaceDecision:
    """The one decision for `operation` by `caller`. The switch is read once; only On reads
    more, in a snapshot of its own. Both read on connections of their own (`own_factory`).
    Any failure of a read, its checkout and cleanup included, is `Unreadable`, never Off; a
    cancelled caller is cancelled."""
    own = own_factory(sessions)
    try:
        on = await _switch_on(own, caller.tenant_id)
    except Exception as err:  # boundary: any failure of the switch read is Unreadable, never Off
        log.warning("place_decision.switch_unreadable", error_type=type(err).__name__)
        return Unreadable(caller, operation, "switch", retryable=True)
    if not on:
        return Off(caller, operation)
    try:
        async with read_only_snapshot(own) as session:
            return await _decide_on(session, caller, operation, clock)
    except AccessPolicyUnreadable:
        return Unreadable(caller, operation, "policy", retryable=False)
    except Exception as err:  # boundary: any failure of the snapshot is Unreadable, never a place
        log.warning("place_decision.snapshot_unreadable", error_type=type(err).__name__)
        return Unreadable(caller, operation, "snapshot", retryable=True)


async def room_space_binding(
    sessions: async_sessionmaker[AsyncSession],
    caller: CallPlace,
    *,
    clock: Callable[[], datetime],
) -> str | None:
    """The Space of the caller's room (`spaces.room_space_name`), whoever asks: `""` when it
    fits none, None when its facts are unknown or unreadable or Spaces is not On.

    It runs before each post and edit, so it is not a whole place decision: it reads the
    switch, the server's facts, the policy and the pins, on connections of its own as
    `decide_operation` does. The hold mode narrows what is read in a room, never its Space."""
    if not await room_space_wanted(sessions, caller):
        return None
    try:
        async with read_only_snapshot(own_factory(sessions)) as session:
            return await room_space_in(session, caller, clock=clock)
    except Exception as err:  # boundary: any failure leaves the Space unknown, never ""
        log.warning("place_decision.room_space_unreadable", error_type=type(err).__name__)
        return None


async def room_space_wanted(sessions: async_sessionmaker[AsyncSession], caller: CallPlace) -> bool:
    """Whether a Space can be read for `caller` at all: its place is known and the switch is
    On. Read on a connection of its own, before the snapshot `room_space_in` reads."""
    if not caller.known:
        return False
    try:
        return await _switch_on(own_factory(sessions), caller.tenant_id)
    except Exception as err:  # boundary: an unread switch leaves the Space unknown
        log.warning("place_decision.room_space_unreadable", error_type=type(err).__name__)
        return False


async def room_space_in(
    session: AsyncSession,
    caller: CallPlace,
    *,
    clock: Callable[[], datetime],
    policy: TenantAccessPolicy | None = None,
) -> str | None:
    """`room_space_binding` inside the caller's snapshot, on the `policy` it already loaded
    there. Make it the snapshot's last read: a failed one leaves the Space unknown (None) and
    the transaction unusable."""
    try:
        if not await spaces_on(session, caller.tenant_id):
            return None
        now = clock()
        raw = await raw_facts_in(session, caller.tenant_id)
        if policy is None:
            policy, _ = await load_access_policy_and_revision(session, tenant_id=caller.tenant_id)
        ids = await space_ids(session, tenant_id=caller.tenant_id)
        facts = {**_server_facts(raw, policy, now), "audience_hold": "off"}
        return spaces.room_space_name(
            facts, caller.spaces_call(None), stored_named_pins=_named_pins(ids)
        )
    except Exception as err:  # boundary: any failure leaves the Space unknown, never ""
        log.warning("place_decision.room_space_unreadable", error_type=type(err).__name__)
        return None


def own_factory(sessions: async_sessionmaker[AsyncSession]) -> async_sessionmaker[AsyncSession]:
    """`sessions`, or for a factory bound to one connection (a caller's, as tests bind
    theirs) the same factory on that connection's engine: a decision reads on connections of
    its own, so it never touches a caller's transaction."""
    bind = sessions.kw.get("bind")
    if not isinstance(bind, AsyncConnection):
        return sessions
    options: dict[str, Any] = {**sessions.kw, "bind": bind.engine}
    return async_sessionmaker(class_=sessions.class_, **options)


async def _switch_on(sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> bool:
    """Whether the switch is On, read in a transaction of its own that ends before the answer
    is returned. The database ends each statement after `SWITCH_STATEMENT_TIMEOUT_MS`; `SET
    LOCAL` ends with the transaction, so the connection goes back to the pool as it came."""
    async with sessions() as session, session.begin():
        await session.execute(text(f"SET LOCAL statement_timeout = {SWITCH_STATEMENT_TIMEOUT_MS}"))
        return await spaces_on(session, tenant_id)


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
    calculation = await calculate_place_in(
        session,
        caller,
        now=now,
        raw=raw,
        policy=policy,
        mode=mode,
        room_facts=room_facts,
        public_threads=public_threads,
    )
    facts, found = calculation.facts, calculation.found
    room, discord = calculation.room, calculation.discord
    kind = found.place
    if kind == "unknown":
        return Unplaced(
            caller,
            operation,
            found.reason,
            established=found.reason not in _FOR_NOW,
            restrictions=await calculation.restrictions_in(session, operation),
        )
    return Placed(
        caller,
        operation,
        kind,
        Destination(caller.platform, caller.kind, room, caller.thread_id, caller.public_thread),
        None if caller.person is None else Person(caller.person, discord),
        _open_spaces(facts, found, operation.server),
        calculation.history(),
        spaces.signed_room_of(found),
        _readers(caller, found),
        _own(facts, caller, discord, found),
        await calculation.restrictions_in(session, operation),
        Release(base.rev, None if raw is None else raw.generation),
        found.reason,
        standing=found.standing,
        all_readers_internal=found.all_readers_internal,
        fits=found.fits,
        thread_confirmed=found.thread_confirmed,
    )


@dataclass(frozen=True, slots=True)
class PlaceCalculation:
    facts: dict[str, Any]
    found: Audience
    rules: TenantAccessPolicy
    workspace: Spaces
    place: Place
    room: str | None
    discord: str | None

    async def restrictions_in(
        self, session: AsyncSession, operation: Operation
    ) -> tuple[Restriction, ...]:
        return await _restrictions(session, self.place, self.workspace, operation)

    def history(self) -> History:
        return _history(self.found)

    def open_spaces(self, server: str) -> tuple[OpenSpace, ...]:
        return _open_spaces(self.facts, self.found, server)


async def calculate_place_in(
    session: AsyncSession,
    caller: CallPlace,
    *,
    now: datetime,
    raw: StoredRawFacts | None,
    policy: TenantAccessPolicy,
    mode: str,
    room_facts: dict[str, bool],
    public_threads: dict[str, str],
) -> PlaceCalculation:
    tenant_id = caller.tenant_id
    discord = await _asker_discord(session, caller)
    facts: dict[str, Any] = {
        **_server_facts(raw, policy, now),
        "audience_hold": mode,
        "room_facts": room_facts,
        "public_threads": public_threads,
        "asker": {
            "account": None if caller.person is None else str(caller.person),
            "discord": discord,
        },
    }
    call = caller.spaces_call(discord)
    ids = await space_ids(session, tenant_id=tenant_id)
    found, rules = spaces.decide_with_rules(facts, call, stored_named_pins=_named_pins(ids))
    if rules is None or found.reason == spaces.UNREADABLE:
        raise AccessPolicyUnreadable(tenant_id=tenant_id)
    workspace = spaces_from(ids, policy, on=True)
    room = _effective_room(caller)
    place = Place(
        tenant_id,
        caller.platform,
        Room.of(room, caller.platform) if room else NoRoom(caller.kind or "no place"),
        caller.person,
        known=caller.known,
    )
    if found.place == "unknown":
        place = replace(place, standing=Standing((), found.reason), outside_room=True)
    else:
        place = place.decided(found)
    return PlaceCalculation(facts, found, rules, workspace, place, room, discord)


def _server_facts(
    raw: StoredRawFacts | None, policy: TenantAccessPolicy, now: datetime
) -> dict[str, Any]:
    return {
        "now": now.isoformat(),
        "state": {"complete": False, "fresh_until": None},
        "rooms": [],
        "members": [],
        "roles": {},
        **(raw.snapshot(now) if raw is not None else {}),
        "policy": policy.model_dump(mode="json"),
    }


def _named_pins(ids: SpaceIds) -> dict[str, str]:
    """Each pinned room's Space, by the name its row holds."""
    names = {space_id: name for name, space_id in ids.named.items()}
    return {room: names[space_id] for room, space_id in ids.pinned.items() if space_id in names}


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


def _open_spaces(facts: dict[str, Any], found: Audience, server: str) -> tuple[OpenSpace, ...]:
    named = spaces.spaces_of(facts["policy"])
    opened: list[OpenSpace] = []
    for name in found.spaces:
        spec = named.get(name)
        if spec is None:
            opened.append(OpenSpace(name, ()))
            continue
        block = spec.server_settings.get(server)
        opened.append(
            OpenSpace(
                name,
                spec.mcp_servers,
                None
                if block is None
                else json.dumps(block, sort_keys=True, separators=(",", ":"), allow_nan=False),
            )
        )
    return tuple(opened)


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
    return room_maps(await list_channel_facts(session, tenant_id=tenant_id))


def room_maps(rooms: Sequence[StoredChannelFact]) -> tuple[dict[str, bool], dict[str, str]]:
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
    "SWITCH_STATEMENT_TIMEOUT_MS",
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
    "own_factory",
    "room_facts_for",
    "room_space_binding",
    "room_space_in",
    "room_space_wanted",
    "rule_for",
]
