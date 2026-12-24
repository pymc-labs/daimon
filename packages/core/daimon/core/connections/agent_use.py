"""Which connections an agent may use in one turn: the one rule for its lists, searches,
reads and calls.

`agent_use` reads the agent's setting, the person's consent, what the person reaches, what
was given to the agent and who reads the room, once per call. `AgentUse` then answers for
each connection by `ROOM_RULE`. A connection that may not be used is never named: in a
room it gets the same answer as a name that does not exist.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Final, Literal, Protocol

import structlog
from daimon.core.call_place import CallPlace, of_turn
from daimon.core.caller import is_live_person_turn
from daimon.core.channel_audience import ChannelAudience, settled_audience
from daimon.core.config import Settings
from daimon.core.connections.access import Sessions, reachable
from daimon.core.connections.model import Person, Reach, Refused
from daimon.core.continuity.timers import set_by_person
from daimon.core.features.snapshot import FeaturePlace, resolve_features
from daimon.core.features.tool_gate import CONNECTION_KEYS, connections_open
from daimon.core.host_calls import OWN_TURN, card_behind
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.place_decision import (
    Operation,
    PlaceDecision,
    Unreadable,
    decide_operation,
    one_internal_space,
)
from daimon.core.stores import agent_owners, connection_consents
from daimon.core.stores import connection_agent_people as agent_people
from daimon.core.stores import connections as store
from daimon.core.stores.accounts import get_account_with_tenant
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.connections import ConnectionRow, SignIn
from daimon.core.stores.credential_requests import get_credential_request_by_idempotency_key
from daimon.core.stores.domain import FeatureTarget, TurnOriginRow
from daimon.core.stores.feature_values import clear_feature_value, list_agent_rows_with_value
from daimon.core.stores.spaces import space_ids
from daimon.core.stores.task_continuations import get_running_wake_row
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.turn_origins import get_live_origin
from daimon.core.web_roles_rules import is_admin, role_of_account
from sqlalchemy.ext.asyncio import AsyncSession

log = structlog.get_logger(__name__)

RoomKind = Literal["private", "space", "open", "outsiders", "unreadable"]
"""Who reads the answer: the person alone, one Space's members, the workspace, also people
from outside, or nobody can say."""
Why = Literal[
    "mine",
    "named",
    "this_space",
    "other_space",
    "everyone",
    "own_sign_in",
    "given",
    "given_outside",
    "given_own",
    "given_own_outside",
]
"""Why a connection is in reach: added and not shared, shared with the person, with the
Space of this room, with another Space or with everyone; or used as the person's own
account, whatever its share; or given to the agent, perhaps also for rooms people from
outside read (`_outside`), and used with a key, no sign-in or the person's own (`_own`)."""
Answer = Literal["run", "private", "refuse", "try_again"]

_COLUMNS: Final[tuple[RoomKind, ...]] = ("private", "space", "open", "outsiders", "unreadable")


def _row(*answers: Answer) -> dict[RoomKind, Answer]:
    return dict(zip(_COLUMNS, answers, strict=True))


ROOM_RULE: Final[Mapping[Why, Mapping[RoomKind, Answer]]] = {
    "mine": _row("run", "private", "private", "refuse", "try_again"),
    "named": _row("run", "private", "private", "refuse", "try_again"),
    "this_space": _row("run", "run", "private", "refuse", "try_again"),
    "other_space": _row("run", "private", "private", "refuse", "try_again"),
    "everyone": _row("run", "run", "run", "refuse", "try_again"),
    "own_sign_in": _row("run", "private", "private", "refuse", "try_again"),
    "given": _row("run", "run", "run", "refuse", "run"),
    "given_outside": _row("run", "run", "run", "run", "run"),
    "given_own": _row("run", "run", "run", "refuse", "try_again"),
    "given_own_outside": _row("run", "run", "run", "run", "try_again"),
}

ASK_FIRST: Final = "Ask first: call use_my_connections."
PRIVATE_ONLY: Final = "I can only do that in a private chat with you."
TRY_AGAIN: Final = "I can't check who reads this room. Try again in a moment."
ROOM_NOTE: Final = "Connections for you alone work in a private chat with me."
YOUR_OWN: Final = "Ask for this in your own conversation with me."
ROOM_LIST: Final = (
    "This lists only connections everyone here has. Ask me in a private chat for the rest."
)
OUTSIDERS: Final = (
    "People from outside read this room, so no connection works here. Ask me in a private chat."
)
OUTSIDE_ONLY: Final = (
    "People from outside read this room, so only what an admin allowed here works. "
    "Ask me in a private chat for the rest."
)
NOBODY: Final = "Nobody is here to use their own connections. Ask an admin to give me one."
OFF: Final = "Connections are off for this agent. Ask an admin."
UNCHECKED: Final = "I couldn't check your connections. Nothing was done. Try again in a moment."
UNKNOWN: Final = "You have no connection by that name. Check the list of connections."

_OWN_SIGN_IN: Final[frozenset[SignIn]] = frozenset({"person", "signed"})
#: Ends the handle of a person's own connection whose key the agent uses for another.
_YOURS: Final = "-yours"
#: Asks only who reads the room: no server's settings or rules are involved.
_ROOM: Final = Operation(agent="", server="connections", server_url="", listing=True)


@dataclass(frozen=True, slots=True)
class AgentTurn:
    """The running turn, from what Daimon recorded for it and never from a tool's input.
    `agent_id` is the Managed Agents id and `conversation` the turn's session thread.
    `person` is who asks now; None in a routine or any run nobody attends. `own` is `own_turn`:
    only then does On count, so text another agent wrote never uses it. `signer` is the one
    person whose own sign-in a given connection may use, if they let this agent: who asks, also
    where people from outside read, a routine's or timer's owner, or whose coding tool began the
    agent chat. `by_key`: an agent key did, which proves no one person to a signed server."""

    place: CallPlace
    agent_id: str
    person: Person | None = None
    conversation: str = ""
    own: bool = False
    signer: Person | None = None
    by_key: bool = False

    def __post_init__(self) -> None:
        place, signer = self.place, self.signer
        if signer is not None and (
            not place.known
            or (place.tenant_id, place.person) != (signer.tenant_id, signer.account_id)
        ):
            raise ValueError("only whom the turn runs for signs in")
        if self.person is None:
            return
        asks = place.entry == "turn" and place.attended and bool(self.conversation)
        if not asks or (place.tenant_id, place.person) != (
            self.person.tenant_id,
            self.person.account_id,
        ):
            raise ValueError("only the person who asks in a running turn can be named")

    def signs_in(self, conn: ConnectionRow) -> Person | None:
        """Whose own sign-in to `conn` the agent may use, if they let it."""
        if conn.sign_in not in _OWN_SIGN_IN or (self.by_key and conn.sign_in == "signed"):
            return None
        return self.signer

    @property
    def consent(self) -> ConsentKey | None:
        """What the person's yes is kept under; None when nobody asks."""
        if self.person is None:
            return None
        return ConsentKey(
            self.place.tenant_id,
            self.person.account_id,
            self.agent_id,
            self.place.platform,
            self.conversation,
        )


async def own_turn(session: AsyncSession, origin: TurnOriginRow, *, now: datetime) -> bool:
    """Whether the person's own message began the turn, or their press on a card that such a
    turn showed. A task another agent hands over is not their message."""
    if is_live_person_turn(origin, now=now) or await _form_behind(session, origin, now=now):
        return True
    card = await card_behind(session, origin, now=now)
    return card is not None and card.reference.get(OWN_TURN) is True


async def _form_behind(session: AsyncSession, origin: TurnOriginRow, *, now: datetime) -> bool:
    """Whether the turn goes on from the person's own request card (`own_turn` on its row: only
    a connection's card has it) that a turn of theirs with this agent showed."""
    wake = await get_running_wake_row(
        session,
        tenant_id=origin.tenant_id,
        platform=origin.platform,
        thread_id=origin.thread_id,
        owner=origin.id.hex,
        now=now,
    )
    if wake is None or wake.reason != "private_input_applied":
        return False
    form = await get_credential_request_by_idempotency_key(
        session, idempotency_key=wake.idempotency_key
    )
    return (
        form is not None
        and form.own_turn
        and form.account_id == origin.account_id
        and form.target_ma_agent_id == origin.responder_ma_agent_id
    )


async def _member(session: AsyncSession, place: CallPlace) -> Person | None:
    """The person the place is for, None unless they are the workspace's own."""
    found = (
        None
        if place.person is None
        else await get_account_with_tenant(session, account_id=place.person)
    )
    if (
        found is None
        or found.tenant_id != place.tenant_id
        or found.platform_user_id is None
        or found.foreign_home_id is not None
    ):
        return None
    return Person(
        found.tenant_id,
        found.account_id,
        found.platform,
        found.platform_user_id,
        found.external_id,
    )


async def routine_turn(session: AsyncSession, place: CallPlace, agent_id: str) -> AgentTurn:
    """A routine's run: nobody asks, and it may use its owner's own sign-in."""
    signer = await _member(session, place) if place.entry == "routine" else None
    return AgentTurn(place, agent_id, signer=signer)


async def agent_chat_turn(
    session: AsyncSession, place: CallPlace, agent_id: str, *, by_key: bool
) -> AgentTurn:
    """A turn a person's own coding tool began: no card can reach them there, and it may use
    their own sign-in. The caller has proven that the chat is theirs."""
    return AgentTurn(place, agent_id, signer=await _member(session, place), by_key=by_key)


async def _timer_s_owner(
    session: AsyncSession, origin: TurnOriginRow, place: CallPlace, *, now: datetime
) -> Person | None:
    """Who set the timer whose turn this is, in a turn of their own; None for any other turn
    nobody attends."""
    row = await get_running_wake_row(
        session,
        tenant_id=origin.tenant_id,
        platform=origin.platform,
        thread_id=None,  # a timer of a private chat or a channel runs in a new thread
        owner=origin.id.hex,
        now=now,
    )
    if (
        row is None
        or not set_by_person(row)
        or not row.own_turn
        or row.requester_account_id != place.person
        or row.target_ma_agent_id != origin.responder_ma_agent_id
    ):
        return None
    return await _member(session, place)


async def turn_of(
    session: AsyncSession,
    origin: TurnOriginRow,
    place: CallPlace,
    *,
    now: datetime,
    shared: bool = False,
) -> AgentTurn:
    """The turn a record is of, with the person who asks now: `place.person`, never the
    session's or the credential's owner. Nobody asks in a turn that no person's message or
    press on this conversation's card started (a page's question is none), in a helper's turn
    (its person asked another agent), in one held for outsiders or when the sender is one.
    In a held one a member's own sign-in may still be used, and in a timer that of who set it; in
    a task another agent handed over, or a hosted thread people share (`shared`), nobody's."""
    member = owner = None
    if place.entry != "turn" or origin.helper_of is not None or origin.sender_foreign:
        pass
    elif not place.attended:
        owner = await _timer_s_owner(session, origin, place, now=now)
    elif (
        origin.human_invocation is True
        or await card_behind(session, origin, now=now) is not None
        or await _form_behind(session, origin, now=now)
    ):
        member = await _member(session, place)
    person = member if place.held is None else None
    own = member is not None and await own_turn(session, origin, now=now)
    return AgentTurn(
        place,
        origin.responder_ma_agent_id,
        person,
        origin.session_thread_id,
        own=own and person is not None,
        signer=None if shared else member if own else owner,
    )


async def turn_on_record(
    session: AsyncSession,
    *,
    origin_id: uuid.UUID,
    tenant_id: uuid.UUID,
    platform: str,
    held: str | None,
    now: datetime,
    shared: bool = False,
    starts: tuple[bool, bool] | None = None,
) -> tuple[TurnOriginRow, AgentTurn] | None:
    """The live turn recorded as `origin_id`, for the host that runs it; None once it is over.
    Before its message is sent the record does not say yet whether a person's message began it
    and whether somebody is there: the host says so in `starts`, as the send will record it."""
    origin = await get_live_origin(
        session, origin_id=origin_id, tenant_id=tenant_id, platform=platform, now=now
    )
    if origin is None:
        return None
    if starts is not None:
        human, attended = starts
        origin = origin.model_copy(
            update={"human_invocation": human, "attended": origin.attended and attended}
        )
    place = of_turn(origin, person=origin.account_id, asker_user_id=None, held=held)
    return origin, await turn_of(session, origin, place, now=now, shared=shared)


@dataclass(frozen=True, slots=True)
class Room:
    """Who reads the answer; `space_id` names the Space of a `space` room."""

    kind: RoomKind
    space_id: uuid.UUID | None = None


def room_of(
    place: CallPlace,
    audience: ChannelAudience | None,
    decision: PlaceDecision | None,
    named: Mapping[str, uuid.UUID],
) -> Room:
    """The room from its facts; None for one that could not be read, which is never open.
    `named` maps the workspace's Space names to their ids."""
    if place.held is not None:
        return Room("outsiders")
    if not place.hide_personal:
        return Room("private")
    if audience is None or decision is None or isinstance(decision, Unreadable):
        return Room("unreadable")
    if audience.contained:
        return Room("outsiders" if audience.known else "unreadable")
    space = one_internal_space(decision)
    space_id = None if space is None else named.get(space.name)
    return Room("open") if space_id is None else Room("space", space_id)


def reasons(reach: Reach, room: Room) -> frozenset[Why]:
    """Every way the connection is in reach, as `ROOM_RULE` names them. A given one runs in front
    of people from outside only where an admin allowed it, and as a person only for a member
    who let the agent."""
    own = reach.connection.sign_in in _OWN_SIGN_IN
    if reach.given:
        if own:
            outside = reach.outside and reach.signer is not None
            return frozenset({"given_own_outside" if outside else "given_own"})
        return frozenset({"given_outside" if reach.outside else "given"})
    if own:
        return frozenset({"own_sign_in"})
    whys: set[Why] = set()
    for share in reach.shares:
        if share.audience == "everyone":
            whys.add("everyone")
        elif share.audience == "person":
            whys.add("named")
        else:
            here = share.space_id is not None and share.space_id == room.space_id
            whys.add("this_space" if here else "other_space")
    return frozenset(whys or {"mine"})


def room_answer(reach: Reach, room: Room) -> Answer:
    """What the room allows for one connection. The widest share decides."""
    answers: set[Answer] = {ROOM_RULE[why][room.kind] for why in reasons(reach, room)}
    if "run" in answers:
        return "run"
    return answers.pop()


@dataclass(frozen=True, slots=True)
class AgentUse:
    """What the agent may use now. `allowed` is the person's yes, or On."""

    room: Room
    person: Person | None
    allowed: bool
    _reaches: tuple[Reach, ...] = field(repr=False)

    def _runs(self, reach: Reach) -> bool:
        return room_answer(reach, self.room) == "run" and (reach.given or self.allowed)

    @property
    def usable(self) -> tuple[Reach, ...]:
        """All that a list or a search may show."""
        return tuple(reach for reach in self._reaches if self._runs(reach))

    @property
    def closed(self) -> str | None:
        """Why no connection of the person's own can be used now, whatever they have."""
        if self.room.kind == "outsiders":
            return OUTSIDE_ONLY if self.usable else OUTSIDERS
        if self.room.kind == "unreadable":
            return TRY_AGAIN
        if self.person is None:
            return NOBODY
        return None if self.allowed else ASK_FIRST

    @property
    def note(self) -> str | None:
        """The line a list always ends with; it never depends on what the person has."""
        return self.closed or (None if self.room.kind == "private" else ROOM_NOTE)

    def find(self, key: str) -> Reach | Refused:
        """The connection to read or call by its handle, or why not."""
        for reach in self.usable:
            if reach.handle == key:
                return reach
        return Refused(self.missing)

    def of(self, connection_id: uuid.UUID) -> Reach | Refused:
        """The same, by the connection itself."""
        return next(
            (reach for reach in self.usable if reach.connection.id == connection_id),
            Refused(self.missing),
        )

    @property
    def missing(self) -> str:
        """The answer to a name that is not among `usable`: the same for a connection hidden
        here and for one that does not exist."""
        return self.closed or (UNKNOWN if self.room.kind == "private" else PRIVATE_ONLY)


class Named(Protocol):
    """Something a caller picks by name in a list of connections."""

    @property
    def handle(self) -> str:
        """The one name that is only its own in this list."""
        ...

    @property
    def names(self) -> tuple[str, ...]:
        """What the caller may call it, besides `handle`."""
        ...


def pick[T: Named](items: Sequence[T], wanted: str, *, missing: str) -> T | Refused:
    """The one `wanted` names. A handle is its own; a name or key that is not only one's is
    refused, never guessed. A card and the call it approves both pick with this."""
    if own := next((item for item in items if item.handle == wanted), None):
        return own
    word = wanted.strip().casefold()
    match [item for item in items if word in (name.casefold() for name in item.names)]:
        case []:
            return Refused(missing)
        case [one]:
            return one
        case many:
            handles = ", ".join(item.handle for item in many)
            return Refused(f"More than one connection has that name. Use one of: {handles}.")


async def agent_use(
    sessions: Sessions, settings: Settings, turn: AgentTurn, *, now: datetime
) -> AgentUse | Refused:
    """What the agent may use in this turn, read afresh for every call."""
    try:
        return await _read(sessions, settings, turn, now)
    except Exception:  # named boundary: what can't be read is never used
        log.warning("connections.agent_use_unreadable", exc_info=True)
        return Refused(UNCHECKED)


async def _read(
    sessions: Sessions, settings: Settings, turn: AgentTurn, now: datetime
) -> AgentUse | Refused:
    tenant_id, person = turn.place.tenant_id, turn.person
    async with sessions() as session:
        tenant = await get_tenant(session, tenant_id)
    # The workspace's own chat app, also in the web app, which shows that workspace.
    platform = turn.place.platform if tenant is None else tenant.platform
    where = FeaturePlace(tenant_id, platform, agent_id=turn.agent_id)
    features = await resolve_features(sessions, settings, where, keys=CONNECTION_KEYS)
    if not connections_open(features.features):
        return Refused(OFF)
    allowed = False
    if (consent := turn.consent) is not None:
        allowed = (
            turn.own
            and features.get("agent_connections").value == "on"
            and await owners_are_admins(sessions, tenant_id=tenant_id, agent_id=turn.agent_id)
        )
        if not allowed:
            async with sessions() as session:
                allowed = await connection_consents.is_allowed(session, consent, now=now)
    async with sessions() as session:
        held = await store.agent_connections(session, tenant_id=tenant_id, agent_id=turn.agent_id)
        signs_in = (
            frozenset[uuid.UUID]()
            if turn.signer is None
            else await agent_people.allowed(
                session,
                tenant_id=tenant_id,
                agent_id=turn.agent_id,
                account_id=turn.signer.account_id,
            )
        )
    given = {
        conn.id: Reach(
            conn,
            tester=turn.own
            and person is not None
            and held_as.given_by == person.account_id
            and not conn.reviewed,
            given=True,
            called=held_as.name,
            outside=held_as.outside,
            signer=turn.signs_in(conn) if conn.id in signs_in else None,
        )
        for conn, held_as in held
    }
    taken = {reach.handle for reach in given.values()}
    own = () if person is None else await reachable(sessions, person, now=now)
    # The agent's own name for a server comes first: a person's connection with that key has
    # another handle here.
    reaches = (
        *given.values(),
        *(
            replace(r, called=f"{r.handle}{_YOURS}") if r.handle in taken else r
            for r in own
            if r.connection.id not in given
        ),
    )
    return AgentUse(await _room(sessions, turn.place, now), person, allowed, reaches)


async def shown_in(
    sessions: Sessions, person: Person, place: CallPlace, *, now: datetime
) -> tuple[frozenset[uuid.UUID] | None, str | None]:
    """Which of a person's connections may be named where they ask: None for all of them, in a
    private chat; in a room, the ones everyone there has, with the line that says so."""
    room = await _room(sessions, place, now)
    if room.kind == "private":
        return None, None
    here = frozenset(
        reach.connection.id
        for reach in await reachable(sessions, person, now=now)
        if room_answer(reach, room) == "run"
    )
    if room.kind == "outsiders":
        return here, OUTSIDERS
    return here, TRY_AGAIN if room.kind == "unreadable" else ROOM_LIST


async def _room(sessions: Sessions, place: CallPlace, now: datetime) -> Room:
    if place.held is not None or not place.hide_personal:
        return room_of(place, None, None, {})
    try:
        audience = None
        async with sessions() as session:
            if place.known and place.room_id is not None:
                audience = await settled_audience(
                    session,
                    tenant_id=place.tenant_id,
                    platform=place.platform,
                    channel_id=place.room_id,
                    wait=True,
                    thread_id=place.thread_id,
                    public_thread=place.public_thread,
                )
            ids = await space_ids(session, tenant_id=place.tenant_id)
        decision = await decide_operation(sessions, place, _ROOM, clock=lambda: now)
    except Exception:  # named boundary: a room that can't be read is never open
        log.warning("connections.room_unreadable", exc_info=True)
        return Room("unreadable")
    return room_of(place, audience, decision, ids.named)


async def owners_are_admins(sessions: Sessions, *, tenant_id: uuid.UUID, agent_id: str) -> bool:
    """Whether On counts: the agent's owner and co-owners, if any, are all admins now, in the
    chat workspace or the web app. An owner or role that can't be read counts as no admin, and
    an owner whose account is gone counts as a member until an admin names a new one. It does
    not look at Daimon admins, who can change any agent."""
    ours = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
    try:
        async with sessions() as session:
            owners = set(await agent_owners.co_owners_of(session, tenant_id, ours))
            if await agent_owners.ownerless(session, tenant_id, ours):
                return False
            if (owner := await agent_owners.owner_of(session, tenant_id, ours)) is not None:
                owners.add(owner)
            for account_id in owners:
                role = await role_of_account(
                    session, tenant_id=tenant_id, account_id=account_id, chat_admin=False
                )
                if role is None or not is_admin(role):
                    return False
            return True
    except Exception:  # named boundary: an unreadable owner or role means asking first
        log.warning("connections.owners_unreadable", exc_info=True)
        return False


async def end_on_for_owner(session: AsyncSession, *, account_id: uuid.UUID) -> None:
    """Before an owner's account goes: an agent they own asks first again. A co-owner's going
    could leave only admins, and a primary owner's leaves the agent with no owner yet, which
    `owners_are_admins` refuses; this makes either wait for a new decision."""
    account = await get_account_with_tenant(session, account_id=account_id)
    if account is None:
        return
    tenant_id = account.tenant_id
    owned = await agent_owners.owned_by(session, tenant_id, account_id)
    for row in await list_agent_rows_with_value(
        session, key="agent_connections", value="on", tenant_ids=[tenant_id]
    ):
        if derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=row.agent_id) in owned:
            target = FeatureTarget("agent", agent_id=row.agent_id)
            await clear_feature_value(
                session, tenant_id=tenant_id, target=target, key="agent_connections"
            )


__all__ = [
    "ASK_FIRST",
    "ROOM_RULE",
    "YOUR_OWN",
    "AgentTurn",
    "AgentUse",
    "Room",
    "Named",
    "agent_chat_turn",
    "agent_use",
    "end_on_for_owner",
    "own_turn",
    "owners_are_admins",
    "pick",
    "reasons",
    "room_answer",
    "room_of",
    "routine_turn",
    "shown_in",
    "turn_of",
    "turn_on_record",
]
