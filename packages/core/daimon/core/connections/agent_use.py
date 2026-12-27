"""Which connections an agent may use in one turn: the one rule for its lists, searches,
reads and calls.

An agent has no connection of its own: it reaches what the person it works for reaches.
`agent_use` reads that reach, the agent's setting, who can change the agent, the person's yeses
and who reads the answer, once per call, and keeps the connections that may run here now. A
question comes first where the agent would use the person's own account, or something that a
person who can change the agent could not use themselves; `ROOM_RULE` says what who reads the
answer allows. A connection that may not be used is never named: it gets the same answer as a
name that does not exist.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Final, Literal, Protocol

import structlog
from cryptography.fernet import InvalidToken
from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES, SELF_HOSTED_ID_PREFIXES
from daimon.core.artifact_pages.model import ArtifactError
from daimon.core.call_place import CallPlace, of_turn
from daimon.core.caller import is_live_person_turn
from daimon.core.channel_audience import ChannelAudience, settled_audience, teams_audience
from daimon.core.config import Settings
from daimon.core.connections import moved
from daimon.core.connections.access import Sessions, on_the_team, reachable, reached
from daimon.core.connections.model import Person, Reach, Refused, own_account
from daimon.core.connections.own_app import hub_address
from daimon.core.connections.people import person_of
from daimon.core.continuity.continuation import WATCH_REASONS
from daimon.core.continuity.timers import set_by_person
from daimon.core.door_selection import CallWhere
from daimon.core.features.snapshot import FeaturePlace, resolve_features
from daimon.core.features.tool_gate import CONNECTION_KEYS, connections_open
from daimon.core.host_calls import OWN_TURN, card_behind
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_server_url import same_mcp_url
from daimon.core.place_decision import (
    Operation,
    PlaceDecision,
    Unreadable,
    decide_operation,
    one_internal_space,
    one_reading_space,
)
from daimon.core.platform_words import words_for
from daimon.core.stores import (
    agent_owners,
    artifact_pages,
    connection_consents,
    connection_moves,
    web_chat,
)
from daimon.core.stores import connections as store
from daimon.core.stores.accounts import get_account
from daimon.core.stores.connection_consents import ConsentKey, PlaceKind
from daimon.core.stores.connection_moves import MoveRow
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.connector_tokens import get_connector_token
from daimon.core.stores.credential_requests import get_credential_request_by_idempotency_key
from daimon.core.stores.domain import (
    CHAT_PLATFORMS,
    ConnectorTokenRow,
    FeatureTarget,
    TurnOriginRow,
)
from daimon.core.stores.feature_values import clear_feature_value, list_agent_rows_with_value
from daimon.core.stores.spaces import space_ids
from daimon.core.stores.task_continuations import get_running_wake_row
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.turn_origins import get_live_origin
from daimon.core.stores.watches import get_firing, get_watch
from daimon.core.web_roles_rules import is_admin, role_of_account
from sqlalchemy.ext.asyncio import AsyncSession

log = structlog.get_logger(__name__)

RoomKind = Literal["private", "space", "open", "outsiders", "unreadable"]
"""Who reads the answer: the person alone, one Space's members, the workspace, also people
from outside, or nobody can say."""
Who = Literal["everyone", "space", "some"]
"""Who has a connection, by its widest share: everyone here, the Space of this room, or only
some: the person alone, named people or another Space."""
Answer = Literal["run", "press", "switch", "channel", "never"]
"""What a room allows: it runs; it needs a yes for that one connection in that place; it needs
the connection's switch for rooms people from outside read, or also a yes for that channel."""

_COLUMNS: Final[tuple[RoomKind, ...]] = ("private", "space", "open", "outsiders", "unreadable")


def _row(*answers: Answer) -> dict[RoomKind, Answer]:
    return dict(zip(_COLUMNS, answers, strict=True))


ROOM_RULE: Final[Mapping[Who, Mapping[RoomKind, Answer]]] = {
    "everyone": _row("run", "run", "run", "switch", "switch"),
    "space": _row("run", "run", "press", "never", "never"),
    "some": _row("run", "press", "press", "channel", "never"),
}

ASK_FIRST: Final = (
    "To use one of their other connections, ask first: call use_my_connections with its name."
)
#: What ends the list of an agent alone with its person (`AgentUse.closing`).
WAITING: Final = "These wait for their yes: {names}."
ASK_FOR_ONE: Final = "To use one, ask first: call use_my_connections with its name."
OFFER_ONE: Final = "They have no connections. Offer to connect one."
#: What an agent alone with its person reads of company data where it has none (`AgentUse.away`).
AWAY: Final = (
    "Does not work here: {names}. They can ask you for it in {app}: in a private chat, or in a "
    "room of its Space."
)
#: What a run reads of its owner's company data where it can use none (`AgentUse.away`).
NOT_IN_A_RUN: Final = "This kind of run can't use these, even with their yes: {names}."
#: What ends the list of a run whose owner has something a yes would open.
ONE_WAITS: Final = "A connection of theirs waits for their yes."
THEY_ARE_ASKED: Final = "Call use_tool with the name of the one the task needs, and they are asked."
_NAMED_AT_MOST: Final = 5
SIGN_IN_FIRST: Final = (
    "They are not signed in to it yet. Call sign_in_to_connection: its card asks for both."
)
PRIVATE_ONLY: Final = "I can only do that in a private chat with you."
TRY_AGAIN: Final = "I can't check who would read this. Try again in a moment."
YOUR_OWN: Final = "Ask for this in your own conversation with me."
#: Instead of `YOUR_OWN` where a person's own app asks (`ask_in_person`).
NO_CARD: Final = "I can't show you a card here. Ask me in a Daimon chat."
#: The same where that app can sign in to Daimon.
IN_AN_APP: Final = (
    "I can't show you a card here. Your coding tool can add a connection, and use yours, by "
    "itself once it is signed in to Daimon. For anything else, ask me in a Daimon chat."
)
NOT_YOURS_ALONE: Final = (
    "Someone else can change this agent, so it can't read company data for you here. "
    "Ask it in a Daimon chat, or use another agent."
)
IN_A_RUN: Final = (
    "Only what the person this runs for has, and allowed for it, works here. Ask them, or an admin."
)
ROOM_LIST: Final = (
    "This lists only connections everyone here has. Ask me in a private chat for the rest."
)
OUTSIDERS: Final = (
    "People from outside may read this room, so only what an admin allowed here works. "
    "Ask me in a private chat for the rest."
)
NOBODY: Final = "I can't tell whom this is for, so no connection works here. Ask an admin."
OFF: Final = "Connections are off for this agent. Ask an admin."
UNCHECKED: Final = "I couldn't check your connections. Nothing was done. Try again in a moment."
UNKNOWN: Final = (
    "You have no connection by that name, or can't use it any more. Check the list of connections."
)
SPACES_UNREAD: Final = (
    "I couldn't check your Spaces, so what is shared with them is missing here for now. "
    "Try again in a moment."
)

#: Asks only who reads the room: no server's settings or rules are involved.
_ROOM: Final = Operation(agent="", server="connections", server_url="", listing=True)


@dataclass(frozen=True, slots=True)
class AgentTurn:
    """The running turn, from what Daimon recorded for it and never from a tool's input.
    `agent_id` is the Managed Agents id.

    `person` is for whom it runs: who asked, also through another agent or in a thread people
    share, a page's viewer, or the owner of a routine, a timer, a watch or a workflow's run; None
    where nobody is known. `conversation` is the session thread the person's yes counts in, empty
    where none does. `own` is `own_turn`: only then does On count, so text another agent wrote
    never uses it. `asked`: somebody asks now, which is all a person from outside needs where
    the switch is on. `common`: the next person goes on in the same session, so nobody's own
    account is used. `page` is who can open the page the question came from. `task` is the
    routine, watch or workflow that runs, whose standing yes counts. `step` is the kind of run a
    workflow's agent step works in. `agent_name` is what a signed call says besides the id, empty
    where the turn's record does not have it."""

    place: CallPlace
    agent_id: str
    person: Person | None = None
    conversation: str = ""
    own: bool = False
    asked: bool = False
    common: bool = False
    page: RoomKind | None = None
    task: tuple[PlaceKind, str] | None = None
    step: Literal["live", "test"] | None = None
    agent_name: str = field(default="", compare=False)

    def __post_init__(self) -> None:
        place, person = self.place, self.person
        if person is not None and (
            not place.known
            or (place.tenant_id, place.person) != (person.tenant_id, person.account_id)
        ):
            raise ValueError("a turn runs only for the person of its place")
        if self.conversation and (person is None or self.common or place.entry != "turn"):
            raise ValueError("a day's yes is one person's, in their own conversation")
        if self.own and not self.asks:
            raise ValueError("a person's own turn is one they ask in")

    @property
    def asks(self) -> bool:
        """Whether the person is there to answer a card in this conversation."""
        return self.asked and self.place.attended and bool(self.conversation)

    @property
    def in_an_app(self) -> bool:
        """Whether it was asked from a person's own app, where no card reaches them, and not on a
        page."""
        return self.place.entry == "handle" and self.page is None

    def consent(self, room: Room) -> ConsentKey | None:
        """What the person's yes here is kept under: in a private chat one for all of theirs
        with the agent, which stands until they stop it, else one for this conversation. A turn
        that is not their own, but for a timer they set in one, never finds the first."""
        if room.kind == "private" and self.conversation and (self.own or not self.asked):
            return self._key("private", "")
        return self._key("conversation", self.conversation)

    @property
    def standing(self) -> tuple[ConsentKey | None, ConsentKey | None]:
        """What the person's standing yeses are kept under: for the task, and for the channel."""
        task = None if self.task is None else self._key(*self.task)
        return task, None if self.person is None else self.channel

    @property
    def channel(self) -> ConsentKey | None:
        """A yes for this channel and its threads; one with no person where nobody is known.
        A page and a person's own client are in no channel."""
        here = self.page is None and self.place.entry in ("turn", "routine")
        room = self.place.room_id if here else None
        return None if room is None else self._key("channel", room)

    @property
    def where(self) -> CallWhere:
        """Where its tools are used, for the tools that do not work everywhere."""
        place, hosted = self.place, self.agent_id.startswith(DAIMON_ID_PREFIXES)
        # A run in a Discord room reaches it on every provider but a self-hosted one.
        in_room = place.platform == "discord" and place.kind in ("channel", "thread")
        in_room = in_room and not self.agent_id.startswith(SELF_HOSTED_ID_PREFIXES)
        match place.entry, place.kind:
            case "routine", _ if self.step is not None:
                return "nowhere" if not in_room else "step" if self.step == "live" else "run"
            case "routine", _ if place.routine_id is not None and (in_room or not hosted):
                return "run"
            case _, "personal" if not hosted:
                return "app"
            case "turn", "dm" if place.attended:
                return "hosted" if hosted else "private"
            case "turn", "channel" if place.attended:
                return "hosted_room" if hosted else "room"
            case _:
                return "nowhere"

    def _key(self, kind: PlaceKind, place_id: str) -> ConsentKey | None:
        if (not place_id and kind != "private") or (self.person is None and kind != "channel"):
            return None
        platform = self.place.platform if kind in ("conversation", "channel") else ""
        account = None if self.person is None else self.person.account_id
        return ConsentKey(self.place.tenant_id, account, self.agent_id, platform, place_id, kind)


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


async def owner_turn(
    session: AsyncSession,
    place: CallPlace,
    agent_id: str,
    *,
    task: tuple[PlaceKind, str] | None = None,
    step: Literal["live", "test"] | None = None,
) -> AgentTurn:
    """A run nobody attends, for its owner or the person it runs as, or a turn a person's own
    coding tool began, where no card can reach them. The caller has proven whose it is."""
    if task is None and place.routine_id is not None:
        task = ("routine", str(place.routine_id))
    person = await person_of(session, place.tenant_id, place.person) if place.known else None
    return AgentTurn(place, agent_id, person, task=task, step=step)


async def _set_in_own_turn(
    session: AsyncSession, origin: TurnOriginRow, place: CallPlace, *, now: datetime
) -> str:
    """The thread a timer was set in, when its person set it in a turn of their own, whose yes it
    keeps; empty for any other turn."""
    row = await get_running_wake_row(
        session,
        tenant_id=origin.tenant_id,
        platform=origin.platform,
        thread_id=None,  # a timer of a private chat or a channel runs in a new thread
        owner=origin.id.hex,
        now=now,
    )
    mine = (
        row is not None
        and set_by_person(row)
        and row.own_turn
        and row.requester_account_id == place.person
        and row.target_ma_agent_id == origin.responder_ma_agent_id
    )
    return row.thread_id if row is not None and mine else ""


async def _watch_of_turn(
    session: AsyncSession, origin: TurnOriginRow, place: CallPlace, *, now: datetime
) -> tuple[PlaceKind, str] | None:
    """The watch whose report this turn is, when it is its owner's with the agent it was made
    for: nobody's own message began it, and only the watch's own yes counts in it."""
    row = await get_running_wake_row(
        session,
        tenant_id=origin.tenant_id,
        platform=origin.platform,
        thread_id=None,  # a report runs in a new thread or a private chat
        owner=origin.id.hex,
        now=now,
    )
    if row is None or row.reason not in WATCH_REASONS:
        return None
    firing = await get_firing(session, row.idempotency_key)
    watch = None if firing is None else await get_watch(session, firing.watch_id)
    mine = (
        watch is not None
        and watch.owner_account_id == place.person
        and watch.agent_id == origin.responder_ma_agent_id
    )
    return ("watch", str(watch.id)) if watch is not None and mine else None


async def _page_room(session: AsyncSession, origin: TurnOriginRow) -> RoomKind | None:
    """Who can open the page a web thread asks about; None for any other thread. A page that
    cannot be read counts as open to people from outside."""
    if origin.platform != "web":
        return None
    page_id = await web_chat.page_of(session, thread_key=origin.thread_id)
    if page_id is None:
        return None
    try:
        page = await artifact_pages.get(session, page_id, tenant_id=origin.tenant_id)
        outside = page is None or await artifact_pages.visible_outside_workspace(session, page)
    except (ArtifactError, InvalidToken):  # a public page's link that no key opens any more
        outside = True
    return "outsiders" if outside else "open"


async def turn_of(
    session: AsyncSession,
    origin: TurnOriginRow,
    place: CallPlace,
    *,
    now: datetime,
    shared: bool = False,
) -> AgentTurn:
    """The turn a record is of, for the person it runs for: `place.person`, never the session's
    or the credential's owner. They are there to say yes only where their message, or their press
    on this conversation's card, began it: not in a task another agent handed over, a helper's
    turn, one held for people from outside, a page's question or a hosted thread people share
    (`shared`). A timer they set in a turn of their own keeps the yes they gave there."""
    agent_id = origin.responder_ma_agent_id
    if place.entry != "turn":
        return AgentTurn(place, agent_id)
    page = await _page_room(session, origin)
    person = (
        None if origin.sender_foreign else await person_of(session, place.tenant_id, place.person)
    )
    helps, common = origin.helper_of is not None, shared or page is not None
    began = (
        place.attended
        and not helps
        and (
            origin.human_invocation is True
            or await card_behind(session, origin, now=now) is not None
            or await _form_behind(session, origin, now=now)
        )
    )
    keeps = person is not None and not common and not helps and place.held is None
    timer = (
        "" if began or place.attended else await _set_in_own_turn(session, origin, place, now=now)
    )
    conversation = (origin.session_thread_id if began else timer) if keeps else ""
    task = (
        None
        if began or place.attended or helps or common or person is None
        else await _watch_of_turn(session, origin, place, now=now)
    )
    return AgentTurn(
        place,
        agent_id,
        person,
        conversation,
        own=bool(conversation) and began and await own_turn(session, origin, now=now),
        asked=began or page is not None or (helps and place.attended),
        common=common,
        page=page,
        task=task,
        agent_name=origin.responder_name or "",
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
    # Without the asker's id nobody can say who they are in this room, so no Space would open.
    asker = await person_of(session, tenant_id, origin.account_id)
    place = of_turn(
        origin,
        person=origin.account_id,
        asker_user_id=None if asker is None or platform == "web" else asker.platform_user_id,
        held=held,
    )
    return origin, await turn_of(session, origin, place, now=now, shared=shared)


@dataclass(frozen=True, slots=True)
class Room:
    """Who reads the answer; `space_id` names the Space of a `space` room. `reading_space_id`
    names the one Space of a room that its guests read too, or a routine posts in: only a
    connection kept to its Spaces asks for it, to read there."""

    kind: RoomKind
    space_id: uuid.UUID | None = None
    reading_space_id: uuid.UUID | None = None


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
    if audience.contained and not audience.known:
        return Room("unreadable")
    if audience.contained:  # nothing is signed for it, whoever of its readers are guests
        return Room("outsiders")
    if (reads := one_reading_space(decision)) is not None and reads.name in named:
        return Room("open", reading_space_id=named[reads.name])
    space = one_internal_space(decision)
    space_id = None if space is None else named.get(space.name)
    return Room("open") if space_id is None else Room("space", space_id)


def who_has(reach: Reach, room: Room) -> Who:
    """Who has the connection, as `ROOM_RULE` names them: the widest share decides."""
    if any(share.audience == "everyone" for share in reach.shares):
        return "everyone"
    here = room.space_id is not None and any(
        share.space_id == room.space_id for share in reach.shares
    )
    return "space" if here else "some"


def _runs_here(reach: Reach, room: Room, *, yes: bool = False, channel: bool = False) -> bool:
    """What the room allows for one connection: `yes` is one for it in this place, `channel` one
    for it in this channel. Nothing but the room itself opens one that is kept to its Spaces."""
    answer = ROOM_RULE[who_has(reach, room)][room.kind]
    if reach.connection.kept_to_spaces:
        return answer == "run" or _only_reads(reach, room)
    match answer:
        case "run":
            return True
        case "press":
            return yes
        case "switch":
            return reach.connection.outside
        case "channel":
            return channel and reach.connection.outside
        case "never":
            return False


def _only_reads(reach: Reach, room: Room) -> bool:
    """Whether this room lets a connection kept to its Spaces read and no more."""
    return (
        reach.connection.kept_to_spaces
        and room.reading_space_id is not None
        and any(share.space_id == room.reading_space_id for share in reach.shares)
    )


@dataclass(frozen=True, slots=True)
class AgentUse:
    """What the agent may use now. `usable` is all that a list or a search may show; `closed` is
    why nothing more of the person's can be used now, the same whatever they have. `lacking` is
    what the person's yes for one connection would open here: of a task's, only the task's
    owner is told of it. In a person's own turn it is what `named_for_yes` finds. A list shows
    it only by name, in `closing`. `spaces_unread` is `Reached`'s. `elsewhere` is what they have
    that no yes opens here, as none of its tools works here, as in the web app's chat, and `app`
    is the workspace's own chat app, where they do."""

    room: Room
    usable: tuple[Reach, ...]
    closed: str | None
    lacking: tuple[Reach, ...] = field(default=(), repr=False)
    spaces_unread: bool = False
    elsewhere: tuple[Reach, ...] = field(default=(), repr=False)
    app: str = ""

    def find(self, key: str) -> Reach | Refused:
        """The connection to read or call by its handle, or why not."""
        return next((r for r in self.usable if r.handle == key), Refused(self.missing))

    @property
    def missing(self) -> str:
        """The answer to a name that is not among `usable`: the same for a connection hidden
        here and for one that does not exist."""
        return _said(self.closed or self.unknown, self.away)

    @property
    def closing(self) -> str | None:
        """What ends a list or a search. An agent alone with its person reads the names that
        wait for a yes, or that there is nothing to use yet; a run too reads that something of
        its owner's waits, by name only where nobody else reads the answer."""
        private = self.room.kind == "private"
        if self.closed == IN_A_RUN and self._open_to_a_yes:
            return f"{IN_A_RUN} {self._waiting if private else ONE_WAITS} {THEY_ARE_ASKED}"
        if not private or self.closed not in (None, ASK_FIRST):
            return self.closed
        some = self.usable or self.lacking or self.elsewhere or self.spaces_unread
        return _said(self.waiting, self.away) or (None if some else OFFER_ONE)

    @property
    def away(self) -> str | None:
        """What does not work here: for a run, or for an agent alone with its person, who reads
        where it does."""
        open_there = _not_paused(self.elsewhere)
        if open_there and self.closed == IN_A_RUN:
            return NOT_IN_A_RUN.format(names=_named(open_there))
        if not self._alone or not open_there:
            return None
        return AWAY.format(names=_named(open_there), app=self.app)

    @property
    def waiting(self) -> str | None:
        """What waits for a yes and how to ask for it, for an agent alone with its person."""
        return f"{self._waiting} {ASK_FOR_ONE}" if self._alone and self._open_to_a_yes else None

    @property
    def _alone(self) -> bool:
        """Whether only the person reads the answer, in a turn of their own."""
        return self.room.kind == "private" and self.closed in (None, ASK_FIRST)

    @property
    def _open_to_a_yes(self) -> tuple[Reach, ...]:
        """What a yes would open now: a paused one stays shut."""
        return _not_paused(self.lacking)

    @property
    def _waiting(self) -> str:
        return WAITING.format(names=_named(self._open_to_a_yes))

    @property
    def unknown(self) -> str:
        """Why a name is nobody's here, once a yes was given or none is needed."""
        return SPACES_UNREAD if self.spaces_unread else UNKNOWN


def _not_paused(reaches: Sequence[Reach]) -> tuple[Reach, ...]:
    return tuple(reach for reach in reaches if not reach.connection.paused)


def _named(reaches: Sequence[Reach]) -> str:
    """A few by name, then how many more."""
    rest = len(reaches) - _NAMED_AT_MOST
    more = f" and {rest} more" if rest > 0 else ""
    return ", ".join(reach.handle for reach in reaches[:_NAMED_AT_MOST]) + more


def _said(*parts: str | None) -> str:
    return " ".join(part for part in parts if part)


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
        log.warning("connection.agent_use_read_failed", exc_info=True)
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
    room = await room_at(sessions, turn.place, now, page=turn.page)
    team = person is not None and (
        (turn.page is None and room.kind != "outsiders") or await on_the_team(sessions, person)
    )
    if turn.page is not None and not team:
        room = Room("outsiders")  # a visitor asks
    guests = (
        await _for_guests(sessions, turn, now)
        if room.kind == "outsiders" and turn.asked and not team
        else ()
    )
    async with sessions() as session:
        rows = await connection_moves.list_moves(
            session, tenant_id=tenant_id, agent_id=turn.agent_id
        )
        own = await moved.signed_in(session, rows, None if person is None else person.account_id)
    if person is None:
        return AgentUse(room, _called(guests, rows, own), _closed(turn, room, YOUR_OWN, on=False))
    named, channel = await _yeses(sessions, turn, room, now)
    changers = await member_owners(sessions, tenant_id=tenant_id, agent_id=turn.agent_id)
    on = turn.own and not changers and changers is not None
    theirs_alone = only_theirs(changers, person.account_id)
    on = on and features.get("agent_connections").value == "on"
    have = await reached(sessions, person, now=now)
    all_of_theirs = _called(have.reaches, rows, own)
    # None of the tools of one kept to its Spaces works there (`door_selection.tool_fit`).
    nowhere = turn.where == "nowhere"
    elsewhere = tuple(r for r in all_of_theirs if nowhere and r.connection.kept_to_spaces)
    reaches = [reach for reach in all_of_theirs if reach not in elsewhere]
    if turn.task is not None and room.kind != "private":
        # Others read a room: a run names there only what its owner allowed for it.
        elsewhere = tuple(reach for reach in elsewhere if reach.connection.id in named)
    theirs = await _reached_by_all(sessions, tenant_id, changers, reaches, now)
    usable = [
        # A live step's change is checked against its scope and the room's readers when sent.
        replace(reach, reads_only=_only_reads(reach, room) and turn.where != "step")
        for reach in reaches
        if _runs_here(
            reach,
            room,
            yes=reach.connection.id in named,
            channel=reach.connection.id in channel,
        )
        and not (turn.common and reach.own_account)
        and (
            on
            or reach.connection.id in named
            or not asks_first(reach, shared_by_changers=reach.connection.id in theirs)
            # Nobody can press a card in a person's own app. The agent reads there without one
            # unless another person who is no admin can change it, or nobody can say who can.
            or (reach.connection.kept_to_spaces and turn.where == "app" and theirs_alone)
        )
    ]
    known = {reach.connection.id for reach in usable}
    more = _called([reach for reach in guests if reach.connection.id not in known], rows, own)
    lacking = (
        ()
        if turn.task is None and not turn.own
        else tuple(
            reach
            for reach in reaches
            if reach.connection.id not in known
            and _runs_here(reach, room, yes=True)
            and not (turn.common and reach.own_account)
        )
    )
    not_own = ask_in_person(settings, turn)
    closed = _closed(turn, room, not_own, on=on)
    held = any(r.connection.kept_to_spaces and r.connection.id not in known for r in reaches)
    if closed == not_own and turn.where == "app" and held and not theirs_alone:
        closed = NOT_YOURS_ALONE
    return AgentUse(
        room, (*usable, *more), closed, lacking, have.spaces_unread, elsewhere, _app(platform)
    )


def _app(platform: str) -> str:
    return words_for(platform).label if platform in CHAT_PLATFORMS else "the chat app"


def _called(
    reaches: Sequence[Reach], rows: Sequence[MoveRow], signed_in: Collection[uuid.UUID]
) -> tuple[Reach, ...]:
    """These under the names the agent knew them by before they were connections."""
    keys = {reach.connection.id: reach.connection.key for reach in reaches}
    words = moved.handles(rows, keys, signed_in)
    return tuple(replace(reach, called=words.get(reach.connection.id)) for reach in reaches)


def asks_first(reach: Reach, *, shared_by_changers: bool) -> bool:
    """Whether the person's yes is needed before the agent uses the connection: it uses their
    own account, or it is theirs alone, or somebody who can change the agent could not use it
    themselves (`shared_by_changers` is False)."""
    if reach.own_account or not reach.shares:
        return True
    return not shared_by_changers and all(share.audience != "everyone" for share in reach.shares)


def ask_in_person(settings: Settings, turn: AgentTurn) -> str:
    """What a turn that is not the person's own says, where only their own may ask: the same
    message again changes nothing in an app, as no card reaches them there."""
    if not turn.in_an_app:
        return YOUR_OWN
    signs_in = turn.person is not None and hub_address(settings, turn.person.platform) is not None
    return IN_AN_APP if signs_in else NO_CARD


def _closed(turn: AgentTurn, room: Room, not_own: str, *, on: bool) -> str | None:
    """Why no more of the person's connections can be used, from the turn and the room alone.
    On answers the question in a private chat; in a room each connection still needs a yes."""
    if room.kind == "outsiders":
        return OUTSIDERS
    if room.kind == "unreadable":
        return TRY_AGAIN
    if turn.person is None:
        return NOBODY
    if not turn.own:
        return IN_A_RUN if turn.task is not None or turn.place.entry == "routine" else not_own
    return None if on and room.kind == "private" else ASK_FIRST


def named_for_yes(use: AgentUse, wanted: str) -> Reach | Refused:
    """The connection a person's yes is asked for in their own turn, by its name or its server's
    address: also one of `elsewhere`, which a routine may use. In a room every other name gets
    one answer, so no refusal tells what they have."""
    if use.closed not in (None, ASK_FIRST):
        return Refused(use.missing)
    mine = (*use.usable, *use.lacking, *use.elsewhere)
    if at := next((r for r in mine if same_mcp_url(r.connection.url, wanted.strip())), None):
        return at
    found = pick(mine, wanted, missing=use.unknown)
    if isinstance(found, Refused) and use.room.kind != "private":
        return Refused(PRIVATE_ONLY)
    return found


async def for_yes(
    sessions: Sessions, turn: AgentTurn, use: AgentUse, wanted: str
) -> Reach | Refused:
    """`named_for_yes` for the card that asks for the yes alone, here. Where the person signs in
    first, the sign-in card asks for both, so they answer once."""
    found = named_for_yes(use, wanted)
    if found in use.elsewhere:
        return Refused(use.away or use.unknown)
    if isinstance(found, Refused) or found in use.usable or found.connection.sign_in != "person":
        return found
    assert turn.person is not None, "a yes is a person's"
    async with sessions() as session:
        token = await _token(session, turn.person, found.connection)
    return Refused(SIGN_IN_FIRST) if token is None else found


async def _token(
    session: AsyncSession, person: Person, conn: ConnectionRow
) -> ConnectorTokenRow | None:
    return await get_connector_token(
        session,
        tenant_id=conn.tenant_id,
        account_id=person.account_id,
        agent_id=conn.id,
        server_url=conn.url,
    )


async def _yeses(
    sessions: Sessions, turn: AgentTurn, room: Room, now: datetime
) -> tuple[frozenset[uuid.UUID], frozenset[uuid.UUID]]:
    """The connections the person said yes to that count here, and those of them that they
    allowed for the whole channel."""
    task, channel = turn.standing
    async with sessions() as session:
        here, for_task, for_channel = [
            {} if key is None else await connection_consents.held(session, key, now=now)
            for key in (turn.consent(room), task, channel)
        ]
        # A channel's yes never covers an account the person signed in to after it.
        kept: set[uuid.UUID] = set()
        for connection_id, at in for_channel.items():
            conn = await store.get_connection(
                session, tenant_id=turn.place.tenant_id, connection_id=connection_id
            )
            if conn and not await _signed_in_since(session, turn, conn, at):
                kept.add(conn.id)
    return frozenset(here.keys() | for_task.keys() | kept), frozenset(kept)


async def _signed_in_since(
    session: AsyncSession, turn: AgentTurn, conn: ConnectionRow, at: datetime
) -> bool:
    if conn.sign_in != "person":
        return False
    assert turn.person is not None, "a person's yes"
    token = await _token(session, turn.person, conn)
    return token is None or token.created_at > at


async def _for_guests(sessions: Sessions, turn: AgentTurn, now: datetime) -> tuple[Reach, ...]:
    """What a person from outside may use in a room they read: only connections with the switch
    on that use nobody's own account, which everyone here has or a yes with no person covers in
    this channel. The one exception to an agent reaching only what its person does."""
    tenant_id, channel = turn.place.tenant_id, turn.channel
    async with sessions() as session:
        open_here = [
            conn
            for conn in await store.list_connections(session, tenant_id=tenant_id)
            if conn.outside
            and not own_account(conn)
            and not conn.kept_to_spaces
            and not conn.withdrawn
        ]
        if not open_here:
            return ()
        shares = await store.list_shares(session, tenant_id=tenant_id)
        nobody_s = (
            {}
            if channel is None
            else await connection_consents.held(session, replace(channel, account_id=None), now=now)
        )
    everyone = {
        share.connection_id: share
        for share in shares
        if share.state == "approved" and share.audience == "everyone"
    }
    return tuple(
        Reach(conn, tester=False, shares=(everyone[conn.id],) if conn.id in everyone else ())
        for conn in open_here
        if conn.id in everyone or conn.id in nobody_s
    )


async def shown_in(
    sessions: Sessions, person: Person, place: CallPlace, *, now: datetime
) -> tuple[frozenset[uuid.UUID] | None, str | None]:
    """Which of a person's connections may be named where they ask: None for all of them, in a
    private chat; in a room, the ones everyone there has, with the line that says so."""
    room = await room_at(sessions, place, now)
    if room.kind == "private":
        return None, None
    here = frozenset(
        reach.connection.id
        for reach in await reachable(sessions, person, now=now)
        if _runs_here(reach, replace(room, reading_space_id=None))
    )
    if room.kind == "outsiders":
        return here, OUTSIDERS
    return here, TRY_AGAIN if room.kind == "unreadable" else ROOM_LIST


async def room_at(
    sessions: Sessions, place: CallPlace, now: datetime, *, page: RoomKind | None = None
) -> Room:
    """Who reads what is answered at `place`, read now."""
    if page is not None and place.held is None:
        return Room(page)
    if place.held is not None or not place.hide_personal:
        return room_of(place, None, None, {})
    if place.entry == "routine":
        # Its thread may be archived, which the stored facts leave out. The channel's readers
        # include the thread's.
        place = replace(place, thread_id=None)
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
                if place.platform == "teams" and not audience.known:
                    audience = await teams_audience(
                        session, tenant_id=place.tenant_id, channel_id=place.room_id
                    )
            ids = await space_ids(session, tenant_id=place.tenant_id)
        decision = await decide_operation(sessions, place, _ROOM, clock=lambda: now)
    except Exception:  # named boundary: a room that can't be read is never open
        log.warning("connection.room_read_failed", exc_info=True)
        return Room("unreadable")
    return room_of(place, audience, decision, ids.named)


def only_theirs(changers: frozenset[uuid.UUID] | None, account_id: uuid.UUID) -> bool:
    """Whether nobody but the person and the admins can change the agent (`member_owners`)."""
    return changers is not None and changers <= {account_id}


async def member_owners(
    sessions: Sessions, *, tenant_id: uuid.UUID, agent_id: str
) -> frozenset[uuid.UUID] | None:
    """Who can change the agent and is no admin now, in the chat workspace or the web app: its
    owner and co-owners. None where nobody can say: an owner or role that can't be read, or an
    owner whose account is gone, who counts as a member until an admin names a new one."""
    ours = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
    try:
        async with sessions() as session:
            owners = set(await agent_owners.co_owners_of(session, tenant_id, ours))
            if await agent_owners.ownerless(session, tenant_id, ours):
                return None
            if (owner := await agent_owners.owner_of(session, tenant_id, ours)) is not None:
                owners.add(owner)
            members: set[uuid.UUID] = set()
            for account_id in owners:
                role = await role_of_account(
                    session, tenant_id=tenant_id, account_id=account_id, chat_admin=False
                )
                if role is None or not is_admin(role):
                    members.add(account_id)
            return frozenset(members)
    except Exception:  # named boundary: an unreadable owner or role means asking first
        log.warning("connection.owners_read_failed", exc_info=True)
        return None


async def _reached_by_all(
    sessions: Sessions,
    tenant_id: uuid.UUID,
    accounts: Iterable[uuid.UUID] | None,
    reaches: Sequence[Reach],
    now: datetime,
) -> frozenset[uuid.UUID]:
    """Which of these connections each account reaches: all of them where there is no account,
    none where nobody can say who they are."""
    if accounts is None:
        return frozenset()
    found = frozenset(reach.connection.id for reach in reaches)
    for account_id in accounts:
        async with sessions() as session:
            other = await person_of(session, tenant_id, account_id)
        if other is None:
            return frozenset()
        found &= {reach.connection.id for reach in await reachable(sessions, other, now=now)}
    return found


async def end_on_for_owner(session: AsyncSession, *, account_id: uuid.UUID) -> None:
    """Before an owner's account goes: an agent they own asks first again. A co-owner's going
    could leave only admins, and a primary owner's leaves the agent with no owner yet, which
    `member_owners` cannot name; this makes either wait for a new decision."""
    account = await get_account(session, account_id)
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
    "IN_AN_APP",
    "NOT_YOURS_ALONE",
    "NO_CARD",
    "ROOM_RULE",
    "YOUR_OWN",
    "ask_in_person",
    "AgentTurn",
    "AgentUse",
    "Named",
    "Room",
    "agent_use",
    "asks_first",
    "end_on_for_owner",
    "for_yes",
    "member_owners",
    "only_theirs",
    "named_for_yes",
    "own_turn",
    "owner_turn",
    "pick",
    "room_at",
    "room_of",
    "shown_in",
    "turn_of",
    "turn_on_record",
    "who_has",
]
