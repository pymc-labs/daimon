"""Which connections an agent may use in one turn: the one rule for its lists, searches,
reads and calls.

An agent has no connection of its own: it reaches what the person it works for reaches, once
they said yes to it (`Reach.needs_yes`). `agent_use` reads that reach, the agent's setting and who
reads the answer, once per call, and says what runs here now, what waits for a yes and what a list
may name; `ROOM_RULE` says what who reads the answer allows. A room only the team reads lists what
everyone there has, then what only the asker has, each marked (`AgentUse.theirs`). Where others may
read, another one of the person's works only when it is named, and a name that opens nothing gets
one answer, whether the connection is theirs or does not exist.
"""

from __future__ import annotations

import difflib
import re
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
from daimon.core.channel_audience import ChannelAudience, connection_audience
from daimon.core.config import Settings
from daimon.core.connections import moved
from daimon.core.connections.access import Sessions, on_the_team, reachable, reached
from daimon.core.connections.model import Person, Reach, Refused, own_account
from daimon.core.connections.own_app import hub_address
from daimon.core.connections.people import person_of
from daimon.core.continuity.continuation import WATCH_REASONS
from daimon.core.door_selection import CallWhere
from daimon.core.features.snapshot import FeaturePlace, resolve_features
from daimon.core.features.tool_gate import CONNECTION_KEYS, connections_open
from daimon.core.host_calls import OWN_TURN, card_behind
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
    artifact_pages,
    connection_consents,
    connection_moves,
    web_chat,
)
from daimon.core.stores import connections as store
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.connection_moves import MoveRow
from daimon.core.stores.connection_run_asks import TaskKind
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.connector_tokens import get_connector_token
from daimon.core.stores.credential_requests import get_credential_request_by_idempotency_key
from daimon.core.stores.domain import (
    CHAT_PLATFORMS,
    ConnectorTokenRow,
    TurnOriginRow,
)
from daimon.core.stores.spaces import space_ids
from daimon.core.stores.task_continuations import get_running_wake_row
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.turn_origins import get_live_origin
from daimon.core.stores.watches import get_firing, get_watch
from sqlalchemy.ext.asyncio import AsyncSession

log = structlog.get_logger(__name__)

RoomKind = Literal["private", "space", "open", "outsiders", "unreadable"]
"""Who reads the answer: the person alone, one Space's members, the workspace, also people
from outside, or nobody can say."""
Who = Literal["everyone", "space", "some"]
"""Who has a connection, by its widest share: everyone here, the Space of this room, or only
some: the person alone, named people or another Space."""
Answer = Literal["run", "named", "switch", "never"]
"""What a room allows: it runs and a list shows it; it runs once somebody names it; it needs the
connection's switch for rooms people from outside read."""

_Here = Literal["listed", "named"]
RunStep = Literal["live", "closed", "test", "action"]
_STEP_WHERE: Final[Mapping[RunStep, CallWhere]] = {"live": "step", "closed": "closed"}
#: A live run's agent step: its changes are checked against what publishing approved.
LIVE_STEP: Final[frozenset[CallWhere]] = frozenset({"step", "closed"})

_COLUMNS: Final[tuple[RoomKind, ...]] = ("private", "space", "open", "outsiders", "unreadable")


def _row(*answers: Answer) -> dict[RoomKind, Answer]:
    return dict(zip(_COLUMNS, answers, strict=True))


ROOM_RULE: Final[Mapping[Who, Mapping[RoomKind, Answer]]] = {
    "everyone": _row("run", "run", "run", "switch", "switch"),
    "space": _row("run", "run", "named", "never", "never"),
    "some": _row("run", "named", "named", "switch", "never"),
}

#: How the person's yes is asked for: in a turn of their own, and where nobody is there.
ASK_THEM: Final = "Call use_my_connections with its name, and they are asked once."
THEY_ARE_ASKED: Final = "Call use_tool with its name, and they are asked once in private."
#: What ends the list of an agent (`AgentUse.closing`).
WAITING: Final = "These wait for their yes: {names}."
OFFER_ONE: Final = "They have no connections. Offer to connect one."
BY_NAME: Final = (
    "This lists only connections everyone here has. When they name another one of theirs, use "
    "it by that name."
)
#: The mark of a connection that the asker has and not everyone in a team room does.
NOT_EVERYONE: Final = "not everyone here has it"
#: What ends the list of a team room that has such a connection.
SOME_HAVE: Final = (
    "Use a connection that not everyone here has only when the request is about it, and do not "
    "bring it up otherwise."
)
#: What waits for the asker's yes and is not everyone's here.
WAITING_THEIRS: Final = "These wait for their yes, and not everyone here has them: {names}."
LISTS_HERE: Final = "Run what_can_i_use to see the connections you have here."
#: What a team channel is told of what the person has that works only in other channels.
KEPT_TO_OTHERS: Final = "{names} works only in other channels."
#: What an agent alone with its person reads of company data where it has none (`AgentUse.away`).
AWAY: Final = (
    "Does not work here: {names}. They can ask you for it in {app}: in a private chat, or in a "
    "room of its Space."
)
#: What a run reads of its owner's company data where it can use none (`AgentUse.away`).
NOT_IN_A_RUN: Final = "This kind of run can't use these: {names}."
_NAMED_AT_MOST: Final = 5
_SLIP: Final = 0.7  # how alike two spellings are, by `difflib`
_SLIP_FROM: Final = 4  # a shorter word is matched whole or not at all
_TEAM_ROOMS: Final[tuple[RoomKind, ...]] = ("open", "space")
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
ROOM_LIST: Final = (
    "This lists only connections everyone here has. Ask me in a private chat for the rest."
)
ROOM_LIST_THEIRS: Final = (
    "This lists what everyone here has, and what only this person has, marked. Use a marked one "
    "only when the request is about it, and do not bring it up otherwise. Ask me in a private "
    "chat for the rest."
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
    where nobody is known. `asks`: they are there to answer a card in this conversation. `own` is
    `own_turn`: only then are they asked for their yes, so text another agent wrote never asks for
    it. `asked`: somebody asks now, which is all a person from outside needs where the switch is
    on. `common`: the next person goes on in the same session, so nobody's own account is used.
    `page` is who can open the page the question came from. `task` is the routine, watch or
    workflow that runs, whose owner is asked in private. `step` is the kind of run a workflow's
    agent step works in (`closed`: a contained one's live run, for its server's step tools), or
    an Action that reads company data, which only reads in any run. `step_tools` are all a contained
    step may use, each as `connection/tool`.
    `agent_name` is what a signed call says besides the id, empty where the turn's record does
    not have it."""

    place: CallPlace
    agent_id: str
    person: Person | None = None
    asks: bool = False
    own: bool = False
    asked: bool = False
    common: bool = False
    page: RoomKind | None = None
    task: tuple[TaskKind, str] | None = None
    step: RunStep | None = None
    step_tools: frozenset[str] = frozenset()
    agent_name: str = field(default="", compare=False)
    dm_fire: bool | None = None

    def __post_init__(self) -> None:
        place, person = self.place, self.person
        if person is not None and (
            not place.known
            or (place.tenant_id, place.person) != (person.tenant_id, person.account_id)
        ):
            raise ValueError("a turn runs only for the person of its place")
        if self.asks and (person is None or self.common or not place.attended):
            raise ValueError("only a person in their own conversation answers a card")
        if self.own and not self.asks:
            raise ValueError("a person's own turn is one they ask in")

    @property
    def in_an_app(self) -> bool:
        """Whether it was asked from a person's own app, where no card reaches them, and not on a
        page."""
        return self.place.entry == "handle" and self.page is None

    @property
    def channel(self) -> ConsentKey | None:
        """What the move kept this channel and its threads open under; with no person where nobody
        is known. A page and a person's own client are in no channel."""
        here = self.page is None and self.place.entry in ("turn", "routine")
        room = self.place.room_id if here else None
        if room is None:
            return None
        account = None if self.person is None else self.person.account_id
        return ConsentKey(self.place.tenant_id, account, self.agent_id, self.place.platform, room)

    @property
    def where(self) -> CallWhere:
        """Where its tools are used, for the tools that do not work everywhere."""
        place, hosted = self.place, self.agent_id.startswith(DAIMON_ID_PREFIXES)
        # A run in a Discord room reaches it on every provider but a self-hosted one, and so
        # does a workflow's step that works nowhere, for the person it runs as.
        here = place.platform == "discord" and not self.agent_id.startswith(SELF_HOSTED_ID_PREFIXES)
        in_room = here and place.kind in ("channel", "thread")
        match place.entry, place.kind:
            case "routine", kind if self.step is not None:
                if not in_room and not (here and kind == "dm"):
                    return "nowhere"
                return _STEP_WHERE.get(self.step, "run")
            case "routine", "dm" if place.routine_id is not None and self.dm_fire is not None:
                return "run" if self.dm_fire else "nowhere"
            case "routine", _ if place.routine_id is not None and (in_room or not hosted):
                return (
                    "own_run" if place.private_run and place.held is None and not hosted else "run"
                )
            case _, "personal" if not hosted:
                return "app"
            case "turn", "dm" if place.attended:
                return "hosted" if hosted else "private"
            case "turn", "channel" if place.attended:
                return "hosted_room" if hosted else "room"
            case _:
                return "nowhere"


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
    task: tuple[TaskKind, str] | None = None,
    step: RunStep | None = None,
) -> AgentTurn:
    """A run nobody attends, for its owner or the person it runs as, or a turn a person's own
    coding tool began, where no card can reach them. The caller has proven whose it is."""
    if task is None and place.routine_id is not None:
        task = ("routine", str(place.routine_id))
    person = await person_of(session, place.tenant_id, place.person) if place.known else None
    return AgentTurn(place, agent_id, person, task=task, step=step)


async def _watch_of_turn(
    session: AsyncSession, origin: TurnOriginRow, place: CallPlace, *, now: datetime
) -> tuple[TaskKind, str] | None:
    """The watch whose report this turn is, when it is its owner's with the agent it was made
    for: nobody's own message began it."""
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
    (`shared`)."""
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
    asks = began and person is not None and not common and place.held is None
    task = (
        None
        if began or place.attended or helps or common or person is None
        else await _watch_of_turn(session, origin, place, now=now)
    )
    return AgentTurn(
        place,
        agent_id,
        person,
        asks,
        own=asks and await own_turn(session, origin, now=now),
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


def _answer(reach: Reach, room: Room, *, channel: bool = False) -> _Here | None:
    """What the room allows for one connection, None for nothing; `channel` says the move kept it
    open in this channel. Nothing but the room itself opens one that is kept to its Spaces."""
    answer = ROOM_RULE[who_has(reach, room)][room.kind]
    if reach.connection.kept_to_spaces:
        return "listed" if answer == "run" or _only_reads(reach, room) else None
    match answer:
        case "run":
            return "listed"
        case "named":
            return "listed" if channel else "named"
        case "switch":
            return "listed" if reach.connection.outside else None
        case "never":
            return None


def works_in(conn: ConnectionRow, place: CallPlace, room: Room) -> bool:
    """Whether the connection's channel limit lets it work at this place: it keeps to its list of
    channels and their threads. A private chat, the web app and a person's own client are no
    channel, so it works there, as on a page only the team opens; nowhere else without a channel
    does it, and a list that is empty keeps it from every channel."""
    if conn.only_in is None:
        return True
    if place.room_id is None:
        return room.kind not in ("outsiders", "unreadable")
    return place.room_id in conn.only_in


def _only_reads(reach: Reach, room: Room) -> bool:
    """Whether this room lets a connection kept to its Spaces read and no more."""
    return (
        reach.connection.kept_to_spaces
        and room.reading_space_id is not None
        and any(share.space_id == room.reading_space_id for share in reach.shares)
    )


@dataclass(frozen=True, slots=True)
class AgentUse:
    """What the agent may use now. `usable` is all that a list or a search may show, `waiting` what
    would be there after the person's yes: only its names are shown. `by_name` is what else works
    here, or waits, because only the asker has it: a team room lists it marked (`theirs`), any
    other room never tells of it, and a call finds it by its exact name. `closed` is why nothing
    more of the person's can be used here, the same whatever they have, and `how` how their yes
    is asked for in this turn. `spaces_unread` and `spaces_failed` are `Reached`'s. `elsewhere`
    is what they have that never works here, as in the web app's chat, and `app` is the
    workspace's own chat app, where it does. `lists_theirs` is False for a workflow step and a
    private job, which list nothing more than they may use."""

    room: Room
    usable: tuple[Reach, ...]
    closed: str | None
    waiting: tuple[Reach, ...] = field(default=(), repr=False)
    by_name: tuple[Reach, ...] = field(default=(), repr=False)
    how: str = ASK_THEM
    spaces_unread: bool = False
    spaces_failed: bool = False
    elsewhere: tuple[Reach, ...] = field(default=(), repr=False)
    app: str = ""
    kept: tuple[Reach, ...] = field(default=(), repr=False)
    kept_named: tuple[Reach, ...] = field(default=(), repr=False)
    lists_theirs: bool = True

    def named(self, wanted: str, *, missing: str | None = None) -> Reach | Refused:
        """The connection `wanted` names here, also one that waits for a yes. A handle is its own,
        whichever list holds it; else one of `by_name` is found by an exact name after those, and
        is else `missing`."""
        missing = self.missing if missing is None else missing
        everything = (*self.usable, *self.waiting, *self.by_name)
        if own := next((reach for reach in everything if reach.handle == wanted), None):
            return own
        found = pick((*self.usable, *self.waiting), wanted, missing=missing)
        if found != Refused(missing):
            return found
        hidden = pick(self.by_name, wanted, missing=missing)
        if isinstance(hidden, Reach):
            return hidden
        if isinstance(away := pick((*self.kept, *self.kept_named), wanted, missing=missing), Reach):
            return Refused(KEPT_TO_OTHERS.format(names=away.handle))
        return Refused(missing)

    def find(self, wanted: str) -> Reach | Refused:
        """The connection to read or call by the name a person or a tool gave it, or why not."""
        found = self.named(wanted)
        if isinstance(found, Refused) or not found.needs_yes:
            return found
        if found in self.by_name:
            return Refused(self.missing)
        return Refused(f"{WAITING.format(names=found.handle)} {self.how}")

    @property
    def unread(self) -> bool:
        """Whether what the room or the person's Spaces open could not be read, so that a
        connection which is not here may be here later."""
        return self.room.kind == "unreadable" or self.spaces_unread

    @property
    def missing(self) -> str:
        """The answer to a name that opens nothing here: the same for a connection hidden here and
        for one that does not exist."""
        if self.closed is not None:
            return self.closed
        if self.room.kind == "private":
            return _said(self.unknown, self.away)
        look = f" {LISTS_HERE}" if self.room.kind in _TEAM_ROOMS else ""
        return f"{self.unknown}{look} If it is theirs and waits for their yes: {self.how}"

    @property
    def theirs(self) -> tuple[Reach, ...]:
        """What the asker has that not everyone in this team room does and works here now: a list
        names it marked. Nothing in any other room, a thread people share or a page."""
        return self._of_theirs(waits=False)

    @property
    def theirs_waiting(self) -> tuple[Reach, ...]:
        """What only the asker has, as `theirs`, that waits for their yes: told of by name."""
        return self._of_theirs(waits=True)

    def _of_theirs(self, *, waits: bool) -> tuple[Reach, ...]:
        if self.room.kind not in _TEAM_ROOMS or self.closed is not None or not self.lists_theirs:
            return ()
        if self.room.reading_space_id is not None or (waits and self.how == THEY_ARE_ASKED):
            return ()
        return tuple(r for r in self.by_name if r.needs_yes is waits and not r.connection.paused)

    @property
    def closing(self) -> str | None:
        """What ends a list or a search: what is not in it, and that there is nothing yet for an
        agent alone with its person."""
        if self.closed is not None or self.room.kind != "private":
            kept = KEPT_TO_OTHERS.format(names=_names(self.kept)) if _names(self.kept) else None
            held = _names(self.theirs_waiting)
            theirs = WAITING_THEIRS.format(names=held) if held else None
            some = SOME_HAVE if self.theirs or held else BY_NAME
            return _said(self.waits, theirs, kept, self.closed or some)
        some = self.usable or self.waiting or self.elsewhere or self.spaces_unread
        return _said(self.waits, self.away) or (
            OFFER_ONE if not some and self.how == ASK_THEM else None
        )

    @property
    def away(self) -> str | None:
        """What does not work here, for an agent alone with its person or in a private run of
        theirs."""
        names = _names(self.elsewhere)
        if not names or self.room.kind != "private":
            return None
        if self.how == THEY_ARE_ASKED:
            return NOT_IN_A_RUN.format(names=names)
        return AWAY.format(names=names, app=self.app)

    @property
    def waits(self) -> str | None:
        """What waits for a yes, by name, and how to ask for it."""
        names = _names(self.waiting)
        return f"{WAITING.format(names=names)} {self.how}" if names else None

    @property
    def unknown(self) -> str:
        """Why a name is nobody's here."""
        return SPACES_UNREAD if self.spaces_unread else UNKNOWN


def _names(reaches: Sequence[Reach]) -> str:
    """A few by name, then how many more. A paused one stays shut, so it is left out."""
    names = [reach.handle for reach in reaches if not reach.connection.paused]
    rest = len(names) - _NAMED_AT_MOST
    more = f" and {rest} more" if rest > 0 else ""
    return ", ".join(names[:_NAMED_AT_MOST]) + more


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


def resembles(wanted: str, words: Iterable[str]) -> bool:
    """Whether what a person said is part of one of `words`, has one of its words of four letters
    or more as a whole word, or is close to one of them, in any case, with a small slip in
    spelling. For a look at what they have, never for a call: a card
    and the call it approves mean one connection, found by `pick`."""
    said = wanted.strip().casefold()
    spoken = set(re.split(r"\W+", said))
    for text in (word.casefold() for word in words):
        parts = list(filter(None, re.split(r"\W+", text)))
        if said and said in text:
            return True
        if any(len(part) >= _SLIP_FROM and part in spoken for part in parts):
            return True
        if len(said) >= _SLIP_FROM and difflib.get_close_matches(said, [text, *parts], 1, _SLIP):
            return True
    return False


async def agent_use(
    sessions: Sessions, settings: Settings, turn: AgentTurn, *, now: datetime
) -> AgentUse | Refused:
    """What the agent may use in this turn, read afresh for every call."""
    try:
        return await _read(sessions, settings, turn, now)
    except Exception:  # named boundary: what can't be read is never used
        log.warning("connection.agent_use_read_failed", exc_info=True)
        return Refused(UNCHECKED, again=True)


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
    how = _how(settings, turn)
    if person is None:
        return AgentUse(room, _called(guests, rows, own), _closed(turn, room, how), how=how)
    kept = await _kept_open(sessions, turn)
    have = await reached(sessions, person, now=now)
    # None of the tools of one kept to its Spaces works there (`door_selection.tool_fit`).
    nowhere = turn.where == "nowhere"
    usable: list[Reach] = []
    waiting: list[Reach] = []
    by_name: list[Reach] = []
    elsewhere: list[Reach] = []
    limited: list[Reach] = []  # kept to other channels, and everyone here has it
    limited_named: list[Reach] = []  # the same, but only some here have it: never told of
    for reach in _called(have.reaches, rows, own):
        conn = reach.connection
        answer = _answer(reach, room, channel=conn.id in kept)
        if nowhere and conn.kept_to_spaces:
            elsewhere.append(reach)
        elif answer is None or (turn.common and not _in_common(reach, answer, conn.id in kept)):
            continue
        elif not works_in(conn, turn.place, room):
            if room.kind in ("open", "space"):
                everyone = ROOM_RULE[who_has(reach, room)][room.kind] == "run"
                (limited if everyone else limited_named).append(reach)
        elif answer == "named":
            by_name.append(reach)
        elif reach.needs_yes:
            waiting.append(reach)
        else:
            # A live step's change is checked against its approval when sent.
            usable.append(
                replace(reach, reads_only=_only_reads(reach, room) and turn.where not in LIVE_STEP)
            )
    known = {reach.connection.id for reach in (*usable, *waiting)}
    more = _called([reach for reach in guests if reach.connection.id not in known], rows, own)
    return AgentUse(
        room,
        (*usable, *more),
        _closed(turn, room, how),
        waiting=tuple(waiting),
        by_name=tuple(by_name),
        how=how,
        spaces_unread=have.spaces_unread,
        spaces_failed=have.spaces_failed,
        elsewhere=tuple(elsewhere),
        app=_app(platform),
        kept=tuple(limited),
        kept_named=tuple(limited_named),
        lists_theirs=turn.step is None and not turn.place.private_job,
    )


def _in_common(reach: Reach, answer: _Here, kept: bool) -> bool:
    """Whether a thread people share, or a page, may use it: never somebody's own account, nor
    what only one of them has. Nobody is asked there."""
    ready = answer == "listed" and not reach.own_account and not reach.needs_yes
    return ready and (kept or bool(reach.shares))


def _app(platform: str) -> str:
    return words_for(platform).label if platform in CHAT_PLATFORMS else "the chat app"


def _called(
    reaches: Sequence[Reach], rows: Sequence[MoveRow], signed_in: Collection[uuid.UUID]
) -> tuple[Reach, ...]:
    """These under the names the agent knew them by before they were connections."""
    keys = {reach.connection.id: reach.connection.key for reach in reaches}
    words = moved.handles(rows, keys, signed_in)
    return tuple(replace(reach, called=words.get(reach.connection.id)) for reach in reaches)


def ask_in_person(settings: Settings, turn: AgentTurn) -> str:
    """What a turn that is not the person's own says, where only their own may ask: the same
    message again changes nothing in an app, as no card reaches them there."""
    if not turn.in_an_app:
        return YOUR_OWN
    signs_in = turn.person is not None and hub_address(settings, turn.person.platform) is not None
    return IN_AN_APP if signs_in else NO_CARD


def _how(settings: Settings, turn: AgentTurn) -> str:
    """How the person's yes is asked for in this turn. Never from a turn another agent began."""
    if turn.own:
        return ASK_THEM
    return THEY_ARE_ASKED if turn.task is not None else ask_in_person(settings, turn)


def _closed(turn: AgentTurn, room: Room, how: str) -> str | None:
    """Why no more of the person's connections can be used, from the turn and the room alone."""
    if room.kind == "outsiders":
        return OUTSIDERS
    if room.kind == "unreadable":
        return TRY_AGAIN
    if turn.person is None:
        return NOBODY
    return how if turn.common else None


def named_for_yes(use: AgentUse, wanted: str) -> Reach | Refused:
    """The connection a person asks about in their own turn, by its name or its server's address:
    also one of `elsewhere`. In a room every other name gets one answer, so no refusal tells what
    they have."""
    here = (*use.usable, *use.waiting, *use.by_name)
    mine = here if use.closed else (*here, *use.elsewhere)
    if at := next((r for r in mine if same_mcp_url(r.connection.url, wanted.strip())), None):
        return at
    missing = use.closed or (use.unknown if use.room.kind == "private" else PRIVATE_ONLY)
    found = use.named(wanted, missing=missing)
    if found == Refused(missing) and use.closed is None and use.room.kind == "private":
        return pick(use.elsewhere, wanted, missing=missing)
    return found


async def for_yes(
    sessions: Sessions, turn: AgentTurn, use: AgentUse, wanted: str
) -> Reach | Refused:
    """`named_for_yes` for the card that asks for the yes alone, in a turn of the person's own.
    Where they sign in first, the sign-in card is the only one: the sign-in is the yes."""
    if not turn.own:
        return Refused(use.closed or use.how)
    found = named_for_yes(use, wanted)
    if found in use.elsewhere:
        return Refused(use.away or use.unknown)
    if isinstance(found, Refused) or not found.needs_yes or found.connection.sign_in != "person":
        return found
    return Refused(SIGN_IN_FIRST)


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


async def _kept_open(sessions: Sessions, turn: AgentTurn) -> frozenset[uuid.UUID]:
    """The connections the move kept open for the person in this channel."""
    if turn.channel is None:
        return frozenset()
    async with sessions() as session:
        kept: set[uuid.UUID] = set()
        for connection_id, at in (await connection_consents.held(session, turn.channel)).items():
            conn = await store.get_connection(
                session, tenant_id=turn.place.tenant_id, connection_id=connection_id
            )
            # Never an account the person signed in to after it.
            if conn and not await _signed_in_since(session, turn, conn, at):
                kept.add(conn.id)
    return frozenset(kept)


async def _signed_in_since(
    session: AsyncSession, turn: AgentTurn, conn: ConnectionRow, at: datetime
) -> bool:
    if conn.sign_in != "person":
        return False
    assert turn.person is not None, "an entry with a person"
    token = await _token(session, turn.person, conn)
    return token is None or token.created_at > at


async def _for_guests(sessions: Sessions, turn: AgentTurn, now: datetime) -> tuple[Reach, ...]:
    """What a person from outside may use in a room they read: only connections with the switch
    on that use nobody's own account, which everyone here has or an entry with no person keeps
    open in this channel. The one exception to an agent reaching only what its person does."""
    tenant_id, channel = turn.place.tenant_id, turn.channel
    async with sessions() as session:
        open_here = [
            conn
            for conn in await store.list_connections(session, tenant_id=tenant_id)
            if conn.outside
            and not own_account(conn)
            and not conn.kept_to_spaces
            and not conn.withdrawn
            and works_in(conn, turn.place, Room("outsiders"))
        ]
        if not open_here:
            return ()
        shares = await store.list_shares(session, tenant_id=tenant_id)
        nobody_s = (
            {}
            if channel is None
            else await connection_consents.held(session, replace(channel, account_id=None))
        )
    everyone = {share.connection_id: share for share in shares if share.audience == "everyone"}
    return tuple(
        Reach(conn, shares=(everyone[conn.id],) if conn.id in everyone else ())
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
        if _answer(reach, replace(room, reading_space_id=None)) == "listed"
        and works_in(reach.connection, place, room)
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
                audience = await connection_audience(
                    session,
                    tenant_id=place.tenant_id,
                    platform=place.platform,
                    channel_id=place.room_id,
                    thread_id=place.thread_id,
                    public_thread=place.public_thread,
                )
            ids = await space_ids(session, tenant_id=place.tenant_id)
        decision = await decide_operation(sessions, place, _ROOM, clock=lambda: now)
    except Exception:  # named boundary: a room that can't be read is never open
        log.warning("connection.room_read_failed", exc_info=True)
        return Room("unreadable")
    return room_of(place, audience, decision, ids.named)


__all__ = [
    "IN_AN_APP",
    "NO_CARD",
    "ROOM_LIST_THEIRS",
    "ROOM_RULE",
    "YOUR_OWN",
    "AgentTurn",
    "AgentUse",
    "Named",
    "Room",
    "agent_use",
    "ask_in_person",
    "for_yes",
    "named_for_yes",
    "own_turn",
    "owner_turn",
    "pick",
    "resembles",
    "room_at",
    "room_of",
    "shown_in",
    "turn_of",
    "turn_on_record",
    "who_has",
    "works_in",
]
