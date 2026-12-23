"""Which connections an agent may use in one turn: the one rule for its lists, searches,
reads and calls.

`agent_use` reads the agent's setting, the person's consent, what the person reaches, what
was given to the agent and who reads the room, once per call. `AgentUse` then answers for
each connection by `ROOM_RULE`. A connection that may not be used is never named: in a
room it gets the same answer as a name that does not exist.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Final, Literal

import structlog
from daimon.core.call_place import CallPlace
from daimon.core.channel_audience import ChannelAudience, settled_audience
from daimon.core.config import Settings
from daimon.core.connections.access import Sessions, reachable
from daimon.core.connections.model import Person, Reach, Refused
from daimon.core.features.snapshot import FeaturePlace, resolve_features
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.native_admins import read_stored_admin
from daimon.core.place_decision import (
    Operation,
    PlaceDecision,
    Unreadable,
    decide_operation,
    one_internal_space,
)
from daimon.core.stores import agent_owners, connection_consents
from daimon.core.stores import connections as store
from daimon.core.stores.accounts import get_account_with_tenant
from daimon.core.stores.agent_files import list_key_setters
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.connections import SignIn
from daimon.core.stores.daimon_admins import list_admins
from daimon.core.stores.github_access import list_agent_grants
from daimon.core.stores.identity import list_principals_by_external_ids
from daimon.core.stores.spaces import space_ids
from daimon.core.stores.web_roles import list_workspace_roles
from sqlalchemy.ext.asyncio import AsyncSession

log = structlog.get_logger(__name__)

RoomKind = Literal["private", "space", "open", "outsiders", "unreadable"]
"""Who reads the answer: the person alone, one Space's members, the workspace, also people
from outside, or nobody can say."""
Why = Literal["mine", "named", "this_space", "other_space", "everyone", "own_sign_in", "given"]
"""Why a connection is in reach: added and not shared, shared with the person, with the
Space of this room, with another Space or with everyone; or used as the person's own
account, whatever its share; or given to the agent."""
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
}

ASK_FIRST: Final = "Ask first: call use_my_connections."
PRIVATE_ONLY: Final = "I can only do that in a private chat with you."
TRY_AGAIN: Final = "I can't check who reads this room. Try again in a moment."
ROOM_NOTE: Final = "Connections for you alone work in a private chat with me."
OUTSIDERS: Final = (
    "People from outside read this room, so no connection works here. Ask me in a private chat."
)
NOBODY: Final = "Nobody is here to use their own connections. Ask an admin to give me one."
OFF: Final = "Connections are off for this agent. Ask an admin."
UNCHECKED: Final = "I couldn't check your connections. Nothing was done. Try again in a moment."
UNKNOWN: Final = "You have no connection by that name. Check the list of connections."

_OWN_SIGN_IN: Final[frozenset[SignIn]] = frozenset({"person", "signed"})
_KEYS: Final = ("connections", "agent_connections")
#: Asks only who reads the room: no server's settings or rules are involved.
_ROOM: Final = Operation(agent="", server="connections", server_url="", listing=True)


@dataclass(frozen=True, slots=True)
class AgentTurn:
    """The running turn, from what Daimon recorded for it and never from a tool's input.
    `agent_id` is the Managed Agents id and `conversation` the turn's session thread.
    `person` is who asks now; None in a routine or any run nobody attends."""

    place: CallPlace
    agent_id: str
    person: Person | None = None
    conversation: str = ""

    def __post_init__(self) -> None:
        if self.person is None:
            return
        place = self.place
        asks = place.entry == "turn" and place.attended and bool(self.conversation)
        if not asks or (place.tenant_id, place.person) != (
            self.person.tenant_id,
            self.person.account_id,
        ):
            raise ValueError("only the person who asks in a running turn can be named")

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
    """Every way the connection is in reach, as `ROOM_RULE` names them."""
    if reach.connection.sign_in in _OWN_SIGN_IN:
        return frozenset({"own_sign_in"})
    if reach.given:
        return frozenset({"given"})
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
            return OUTSIDERS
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
        """The connection to read or call by its key, or why not."""
        for reach in self.usable:
            if reach.connection.key == key:
                return reach
        return Refused(self.closed or (UNKNOWN if self.room.kind == "private" else PRIVATE_ONLY))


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
    # The person's own chat app: the web app shows that app's workspace.
    platform = turn.place.platform if person is None else person.platform
    where = FeaturePlace(tenant_id, platform, agent_id=turn.agent_id)
    features = await resolve_features(sessions, settings, where, keys=_KEYS)
    if not all(features.on(key) for key in _KEYS):
        return Refused(OFF)
    allowed = False
    if (consent := turn.consent) is not None:
        allowed = features.get("agent_connections").value == "on" and await only_admins_change(
            sessions, tenant_id=tenant_id, agent_id=turn.agent_id
        )
        if not allowed:
            async with sessions() as session:
                allowed = await connection_consents.is_allowed(session, consent, now=now)
    async with sessions() as session:
        held = await store.agent_connections(session, tenant_id=tenant_id, agent_id=turn.agent_id)
    given = {conn.id: Reach(conn, tester=False, given=True) for conn in held}
    own = () if person is None else await reachable(sessions, person, now=now)
    reaches = (*given.values(), *(r for r in own if r.connection.id not in given))
    return AgentUse(await _room(sessions, turn.place, now), person, allowed, reaches)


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


async def only_admins_change(sessions: Sessions, *, tenant_id: uuid.UUID, agent_id: str) -> bool:
    """Whether server admins alone can change the agent now, so that On counts. A way that
    can't be checked counts as open to others."""
    try:
        async with sessions() as session:
            changers = await _changers(
                session, tenant_id, derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
            )
            if changers is None:
                return False
            for account_id in changers:
                if not await _server_admin(session, tenant_id, account_id):
                    return False
            return True
    except Exception:  # named boundary: an unreadable owner or admin means asking first
        log.warning("connections.changers_unreadable", exc_info=True)
        return False


async def _changers(
    session: AsyncSession, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> set[uuid.UUID] | None:
    """Everyone who can change the agent's prompt, tools or files: its owner and co-owners,
    the web app's owners and admins, Daimon admins and whoever set one of its keys. None when
    some can't be named: a role of Daimon admins, a repository it reads its skills and
    instructions from, a key whose setter is not known."""
    grants = await list_admins(session, tenant_id=tenant_id)
    if any(grant.subject_kind == "role" for grant in grants):
        return None
    if await list_agent_grants(session, tenant_id=tenant_id, agent_id=agent_id):
        return None
    setters = await list_key_setters(session, tenant_id=tenant_id, agent_id=agent_id)
    known = {setter for setter in setters if setter is not None}
    if len(known) != len(setters):
        return None
    principals = {
        (row.platform, row.external_id): row.account_id
        for row in await list_principals_by_external_ids(
            session, tenant_id=tenant_id, external_ids={grant.subject_id for grant in grants}
        )
    }
    for grant in grants:
        account_id = principals.get((grant.platform, grant.subject_id))
        if account_id is None:
            return None
        known.add(account_id)
    known |= (await list_workspace_roles(session, tenant_id=tenant_id)).keys()
    known.update(await agent_owners.co_owners_of(session, tenant_id, agent_id))
    owner = await agent_owners.owner_of(session, tenant_id, agent_id)
    return known if owner is None else known | {owner}


async def _server_admin(session: AsyncSession, tenant_id: uuid.UUID, account_id: uuid.UUID) -> bool:
    who = await get_account_with_tenant(session, account_id=account_id)
    if who is None or who.platform_user_id is None or who.foreign_home_id is not None:
        return False
    stored = await read_stored_admin(
        session,
        tenant_id=tenant_id,
        platform=who.platform,
        account_id=account_id,
        platform_user_id=who.platform_user_id,
    )
    return stored.is_admin


__all__ = [
    "ASK_FIRST",
    "ROOM_RULE",
    "AgentTurn",
    "AgentUse",
    "Room",
    "agent_use",
    "only_admins_change",
    "reasons",
    "room_answer",
    "room_of",
]
